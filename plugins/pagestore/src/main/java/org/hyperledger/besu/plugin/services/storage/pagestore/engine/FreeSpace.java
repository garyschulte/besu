/*
 * Copyright contributors to Besu.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package org.hyperledger.besu.plugin.services.storage.pagestore.engine;

import java.util.ArrayDeque;
import java.util.BitSet;

/**
 * Tracks free pages in a bitmap. A page freed by the commit of version V after k checkpoints were
 * captured may be referenced by the images of checkpoints up to k, and by readers older than V. It
 * becomes reusable once checkpoints k+1 and k+2 are complete (so neither valid meta page refers to
 * it) and no reader is pinned below V.
 *
 * <p>Not thread safe: guarded by the store's allocation lock.
 */
final class FreeSpace {

  /** Pages freed by commits of one version within one checkpoint epoch. */
  private static final class Pending {
    final long epoch;
    final long version;
    long[] starts = new long[64];
    int[] lengths = new int[64];
    int size;
    long pages;

    Pending(final long epoch, final long version) {
      this.epoch = epoch;
      this.version = version;
    }

    void add(final long start, final int len) {
      if (size == starts.length) {
        starts = java.util.Arrays.copyOf(starts, size * 2);
        lengths = java.util.Arrays.copyOf(lengths, size * 2);
      }
      starts[size] = start;
      lengths[size] = len;
      size++;
      pages += len;
    }
  }

  private final BitSet reusable = new BitSet();
  private long reusablePages;
  private int lowWater = Integer.MAX_VALUE; // no set bit below
  private int runCursor; // where the last search for a run of free pages stopped
  private final ArrayDeque<Pending> pending = new ArrayDeque<>();
  // frees of pages that no captured checkpoint image holds: they only wait for readers
  private final ArrayDeque<Pending> uncaptured = new ArrayDeque<>();
  // pages allocated since the last checkpoint capture
  private BitSet bornSinceCapture = new BitSet();
  private long pendingPages;
  private long nextPid;
  private final PageFile file;

  FreeSpace(final PageFile file, final long nextPid) {
    this.file = file;
    this.nextPid = nextPid;
    file.ensureMapped(nextPid);
  }

  long nextPid() {
    return nextPid;
  }

  long reusablePages() {
    return reusablePages;
  }

  long pendingPages() {
    return pendingPages;
  }

  /** Allocates n contiguous pages, the lowest free ones first. */
  long allocate(final int n) {
    if (reusablePages >= n) {
      if (n == 1) {
        final int i = reusable.nextSetBit(lowWater == Integer.MAX_VALUE ? 0 : lowWater);
        if (i >= 0) {
          reusable.clear(i);
          reusablePages--;
          lowWater = i + 1;
          bornSinceCapture.set(i);
          return i;
        }
      } else {
        int i = reusable.nextSetBit(lowWater == Integer.MAX_VALUE ? 0 : lowWater);
        for (int tries = 0; i >= 0 && tries < 4096; tries++) {
          final int end = reusable.nextClearBit(i);
          if (end - i >= n) {
            reusable.clear(i, i + n);
            reusablePages -= n;
            bornSinceCapture.set(i, i + n);
            return i;
          }
          i = reusable.nextSetBit(end);
        }
      }
    }
    return allocateFresh(n);
  }

  /**
   * Allocates a run of contiguous pages for a writer to fill in order, so that its pages go out in
   * large writes: up to max pages from a free run of at least min, else max at the end of the file
   * while fewer than maxSpare free pages are left unused that way. Returns the first page, the
   * length in out[0], or -1 when the free pages are to be used one by one instead.
   */
  long allocateRun(final int min, final int max, final long maxSpare, final int[] out) {
    if (reusablePages >= min) {
      // each search goes on from where the last one stopped, so that a free space fragmented at
      // the low end is not scanned over and over
      final int low = lowWater == Integer.MAX_VALUE ? 0 : lowWater;
      int i = reusable.nextSetBit(Math.max(low, runCursor));
      if (i < 0 && runCursor > low) {
        i = reusable.nextSetBit(low);
      }
      for (int tries = 0; i >= 0 && tries < 4096; tries++) {
        final int end = reusable.nextClearBit(i);
        if (end - i >= min) {
          final int n = Math.min(max, end - i);
          reusable.clear(i, i + n);
          reusablePages -= n;
          bornSinceCapture.set(i, i + n);
          runCursor = i + n;
          out[0] = n;
          return i;
        }
        i = reusable.nextSetBit(end);
      }
      runCursor = Math.max(i, 0);
    }
    if (reusablePages > maxSpare) {
      // too many free pages are scattered: the file must not grow past them
      return -1;
    }
    out[0] = max;
    return allocateFresh(max);
  }

  /** Takes the n pages from start when all of them are reusable. */
  boolean allocateAt(final long start, final int n) {
    final int s = (int) start;
    if (n <= 0 || reusable.nextClearBit(s) < s + n) {
      return false;
    }
    reusable.clear(s, s + n);
    reusablePages -= n;
    bornSinceCapture.set(s, s + n);
    return true;
  }

  /** Gives back pages allocated and never written: reusable right away. */
  void unallocate(final long start, final int n) {
    if (n <= 0) {
      return;
    }
    final int s = (int) start;
    reusable.set(s, s + n);
    reusablePages += n;
    lowWater = Math.min(lowWater, s);
    bornSinceCapture.clear(s, s + n);
  }

  /** Allocates n pages at the end of the file, never from the free pages. */
  long allocateFresh(final int n) {
    final long start = nextPid;
    nextPid += n;
    if (nextPid > Integer.MAX_VALUE) {
      throw new IllegalStateException("page file is full");
    }
    file.ensureMapped(nextPid);
    bornSinceCapture.set((int) start, (int) nextPid);
    return start;
  }

  /** A checkpoint captured the current pages: they all belong to an image from now on. */
  void captured() {
    bornSinceCapture = new BitSet();
  }

  /** Returns pages to the free space, reusable under the rules above. */
  void free(final long start, final int n, final long epoch, final long version) {
    final int s = (int) start;
    final boolean neverCaptured = bornSinceCapture.nextClearBit(s) >= s + n;
    final ArrayDeque<Pending> queue = neverCaptured ? uncaptured : pending;
    final long e = neverCaptured ? Long.MIN_VALUE / 2 : epoch;
    Pending last = queue.peekLast();
    if (last == null || last.epoch != e || last.version != version) {
      last = new Pending(e, version);
      queue.addLast(last);
    }
    last.add(start, n);
    pendingPages += n;
    if (neverCaptured) {
      bornSinceCapture.clear(s, s + n);
    }
  }

  /** Adds pages that are reusable right away (when loading the persisted free pages). */
  void loadReusable(final long[] words) {
    final BitSet loaded = BitSet.valueOf(words);
    reusable.or(loaded);
    reusablePages = reusable.cardinality();
    final int first = reusable.nextSetBit(0);
    lowWater = first < 0 ? Integer.MAX_VALUE : first;
  }

  /**
   * Moves the pending frees that may be reused into the reusable pages.
   *
   * @param completedCheckpoints the number of checkpoints made durable
   * @param minReaderVersion the oldest version a reader is pinned at, or Long.MAX_VALUE
   */
  void promote(final long completedCheckpoints, final long minReaderVersion) {
    promote(uncaptured, completedCheckpoints, minReaderVersion);
    promote(pending, completedCheckpoints, minReaderVersion);
  }

  private void promote(
      final ArrayDeque<Pending> queue,
      final long completedCheckpoints,
      final long minReaderVersion) {
    while (!queue.isEmpty()) {
      final Pending p = queue.peekFirst();
      if (p.epoch + 2 > completedCheckpoints || p.version > minReaderVersion) {
        return;
      }
      queue.pollFirst();
      for (int i = 0; i < p.size; i++) {
        final int s = (int) p.starts[i];
        reusable.set(s, s + p.lengths[i]);
        lowWater = Math.min(lowWater, s);
      }
      pendingPages -= p.pages;
      reusablePages += p.pages;
    }
  }

  /**
   * Every page that is free with respect to the current tree, the reusable and the pending ones, as
   * bitmap words. This is what a checkpoint persists.
   */
  long[] snapshotAllFree() {
    final BitSet all = (BitSet) reusable.clone();
    for (final ArrayDeque<Pending> queue : java.util.List.of(pending, uncaptured)) {
      for (final Pending p : queue) {
        for (int i = 0; i < p.size; i++) {
          final int s = (int) p.starts[i];
          all.set(s, s + p.lengths[i]);
        }
      }
    }
    return all.toLongArray();
  }
}
