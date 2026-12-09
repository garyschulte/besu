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
    final boolean reserved;
    long[] starts = new long[64];
    int[] lengths = new int[64];
    int size;
    long pages;

    Pending(final long epoch, final long version, final boolean reserved) {
      this.epoch = epoch;
      this.version = version;
      this.reserved = reserved;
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
  // free runs kept for the free-page bitmap, {start, length}: ordinary writers would break them up
  private final ArrayDeque<long[]> reservedRuns = new ArrayDeque<>();
  private static final int MAX_RESERVED_RUNS = 4;
  // reusable pages whose disk blocks were given back (punched): cleared as pages are freed anew
  private final BitSet trimmed = new BitSet();
  private final ArrayDeque<Pending> pending = new ArrayDeque<>();
  // frees of pages that no captured checkpoint image holds: they only wait for readers
  private final ArrayDeque<Pending> uncaptured = new ArrayDeque<>();
  // frees of earlier free-page bitmaps: no reader reaches them, so they only wait for checkpoints,
  // not behind the frees a long-lived reader holds back
  private final ArrayDeque<Pending> reservedPending = new ArrayDeque<>();
  // pages allocated since the last checkpoint capture
  private BitSet bornSinceCapture = new BitSet();
  private long pendingPages;
  // pages freed by commits that have since become reusable, having waited for checkpoints and
  // readers: once there are some, frees leave the wait as they come in
  private long promotedPages;
  private long nextPid;
  private final PageFile file;

  // The shrink: no page at or past the fence is handed out while pages there are moved below it,
  // so that the file can be cut at the fence once every page past it is free. The free pages past
  // the fence are kept in fenced, apart from the reusable ones (which all lie below the fence).
  private int fence = Integer.MAX_VALUE;
  // while fenced: the pages just below the cut kept for the free-page bitmaps, which need one run
  // of pages each. The shrink moves the pages in use there away, and nothing else is put there.
  private int bitmapFrom = Integer.MAX_VALUE;
  private int bitmapTo = Integer.MAX_VALUE;
  private final BitSet fenced = new BitSet();
  private long fencedPages;
  // pages whose subtree holds no page at or past the fence: the shrink's walk does not descend
  // into them again. Pages are immutable while live, so a bit holds until the page is freed.
  private final BitSet clean = new BitSet();
  // pages handed out past the fence because nothing below it fitted
  private long spilled;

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

  /** Pages freed by commits that have become reusable since the store opened. */
  long promotedPages() {
    return promotedPages;
  }

  /** Allocates n contiguous pages, the lowest free ones first. */
  long allocate(final int n) {
    final long r = allocateReusable(n);
    if (r >= 0) {
      return r;
    }
    if (fence != Integer.MAX_VALUE) {
      final long at = allocateFenced(n);
      if (at >= 0) {
        return at;
      }
    }
    return allocateFresh(n);
  }

  /**
   * Allocates n contiguous pages that end at or below limit, from the reusable pages or the free
   * ones past the fence, or returns -1: never at the end of the file.
   */
  long allocateBelow(final int n, final long limit) {
    final long r = allocateReusable(n);
    if (r >= 0 || fence == Integer.MAX_VALUE) {
      return r;
    }
    final long at = allocateFenced(n);
    if (at >= 0 && at + n > limit) {
      fenced.set((int) at, (int) at + n);
      fencedPages += n;
      spilled -= n;
      bornSinceCapture.clear((int) at, (int) at + n);
      return -1;
    }
    return at;
  }

  /** Allocates n contiguous reusable pages, the lowest first, or returns -1. */
  private long allocateReusable(final int n) {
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
    return -1;
  }

  /**
   * Keeps pages [from, to), past the fence and up to the cut, for the free-page bitmaps (see {@link
   * #allocateBitmap}). After {@link #setFence}.
   */
  void setBitmapArea(final int from, final int to) {
    bitmapFrom = from;
    bitmapTo = to;
  }

  /**
   * Allocates the run of n pages a free-page bitmap takes. While the file shrinks: from the pages
   * kept for the bitmaps; while pages in use still break those up, from the reusable pages or from
   * the highest free run past the fence, which the next bitmaps leave again. The file grows by a
   * bitmap only if no free run anywhere fits one: a checkpoint that appended its bitmap would make
   * the next one larger, and so on.
   */
  long allocateBitmap(final int n) {
    if (fence == Integer.MAX_VALUE) {
      return allocate(n);
    }
    int i = fenced.nextSetBit(bitmapFrom);
    while (i >= 0 && i < bitmapTo) {
      final int end = Math.min(fenced.nextClearBit(i), bitmapTo);
      if (end - i >= n) {
        return takeFenced(i, n);
      }
      i = fenced.nextSetBit(end);
    }
    final long r = allocateReusable(n);
    if (r >= 0) {
      return r;
    }
    int top = fenced.length();
    while (top > fence) {
      final int hi = fenced.previousSetBit(top - 1);
      if (hi < fence) {
        break;
      }
      final int lo = Math.max(fenced.previousClearBit(hi) + 1, fence);
      if (hi + 1 - lo >= n) {
        return takeFenced(hi + 1 - n, n);
      }
      top = lo;
    }
    return allocateFresh(n);
  }

  private long takeFenced(final int at, final int n) {
    fenced.clear(at, at + n);
    fencedPages -= n;
    bornSinceCapture.set(at, at + n);
    return at;
  }

  /**
   * Takes n contiguous pages from the free pages past the fence, the lowest first, or returns -1:
   * for writes that find no room below it. The shrink moves them below the fence later.
   */
  private long allocateFenced(final int n) {
    int i = fenced.nextSetBit(fence);
    for (int tries = 0; i >= 0 && tries < 4096; tries++) {
      if (i >= bitmapFrom && i < bitmapTo) {
        // not among the pages kept for the bitmaps
        i = fenced.nextSetBit(bitmapTo);
        continue;
      }
      int end = fenced.nextClearBit(i);
      if (i < bitmapFrom && end > bitmapFrom) {
        end = bitmapFrom;
      }
      if (end - i >= n) {
        fenced.clear(i, i + n);
        fencedPages -= n;
        bornSinceCapture.set(i, i + n);
        spilled += n;
        return i;
      }
      i = fenced.nextSetBit(end);
    }
    return -1;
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
    if (reusablePages > maxSpare || fence != Integer.MAX_VALUE) {
      // too many free pages are scattered, or the file is shrinking: it must not grow
      return -1;
    }
    out[0] = max;
    return allocateFresh(max);
  }

  /**
   * Allocates a run kept by {@link #freeReserved} of at least n pages, or returns -1, with its
   * length in out[0]. The run is taken whole, so that it fits the next bitmap too, which may be a
   * little larger; only what is beyond keep pages, where it is much larger, becomes reusable.
   */
  long allocateReserved(final int n, final int keep, final int[] out) {
    for (final java.util.Iterator<long[]> it = reservedRuns.iterator(); it.hasNext(); ) {
      final long[] r = it.next();
      if (r[1] >= n) {
        it.remove();
        final int st = (int) r[0];
        int len = (int) r[1];
        if (len > 2L * keep) {
          release(st + keep, len - keep);
          len = keep;
        }
        bornSinceCapture.set(st, st + len);
        out[0] = len;
        return st;
      }
    }
    return -1;
  }

  private void release(final int s, final int n) {
    trimmed.clear(s, s + n);
    addFree(s, n);
  }

  /** Makes pages [s, s + n) free to hand out: reusable below the fence, fenced past it. */
  private void addFree(final int s, final int n) {
    clean.clear(s, s + n);
    final int e = s + n;
    final int mid = Math.max(s, Math.min(e, fence));
    if (mid > s) {
      reusable.set(s, mid);
      reusablePages += mid - s;
      lowWater = Math.min(lowWater, s);
    }
    if (e > mid) {
      fenced.set(mid, e);
      fencedPages += e - mid;
    }
  }

  // ---- shrinking ----

  /** The fence, or Integer.MAX_VALUE when the file is not shrinking. */
  int fence() {
    return fence;
  }

  long fencedPages() {
    return fencedPages;
  }

  /** Pages handed out past the fence because nothing below it fitted, since it was set. */
  long spilledPages() {
    return spilled;
  }

  /** Pages of the runs kept for the next free-page bitmaps. */
  long reservedPages() {
    long n = 0;
    for (final long[] r : reservedRuns) {
      n += r[1];
    }
    return n;
  }

  /**
   * Starts a shrink to at pages: no page at or past it is handed out from here on, while the free
   * pages below it last. Keeps runs of bitmapPages free pages below it for the free-page bitmaps
   * the checkpoints write meanwhile, as far as there are such runs: a bitmap that finds none takes
   * the lowest free pages past the fence that fit it. Returns false, and starts nothing, if the
   * fence is not below the end of the file.
   */
  boolean setFence(final int at, final int bitmapPages, final int bitmapRuns) {
    liftFence();
    if (at >= nextPid) {
      return false;
    }
    fence = at;
    spilled = 0;
    final int top = reusable.length();
    if (top > at) {
      final BitSet past = reusable.get(at, top);
      final long n = past.cardinality();
      for (int i = past.nextSetBit(0); i >= 0; i = past.nextSetBit(i + 1)) {
        final int end = past.nextClearBit(i);
        fenced.set(at + i, at + end);
        i = end;
      }
      reusable.clear(at, top);
      reusablePages -= n;
      fencedPages += n;
    }
    // runs kept for the bitmap past the fence would put the bitmap there, and runs too small for
    // it would leave it none
    for (final java.util.Iterator<long[]> it = reservedRuns.iterator(); it.hasNext(); ) {
      final long[] r = it.next();
      if (r[0] + r[1] > at || r[1] < bitmapPages) {
        it.remove();
        addFree((int) r[0], (int) r[1]);
      }
    }
    clean.clear();
    for (int k = reservedRuns.size(); k < bitmapRuns; k++) {
      final int run = freeRunBelowFence(bitmapPages);
      if (run < 0) {
        break;
      }
      reusable.clear(run, run + bitmapPages);
      reusablePages -= bitmapPages;
      reservedRuns.addLast(new long[] {run, bitmapPages});
    }
    return true;
  }

  /** The first run of n reusable pages, or -1. */
  private int freeRunBelowFence(final int n) {
    int i = reusable.nextSetBit(0);
    while (i >= 0) {
      final int end = reusable.nextClearBit(i);
      if (end - i >= n) {
        return i;
      }
      i = reusable.nextSetBit(end);
    }
    return -1;
  }

  /** Forgets which subtrees were found to lie below the fence, so that they are walked again. */
  void resetClean() {
    clean.clear();
  }

  /** Ends a shrink without cutting the file: the pages past the fence are reusable again. */
  void liftFence() {
    if (fence == Integer.MAX_VALUE) {
      return;
    }
    final int first = fenced.nextSetBit(0);
    if (first >= 0) {
      reusable.or(fenced);
      reusablePages += fencedPages;
      lowWater = Math.min(lowWater, first);
    }
    fenced.clear();
    fencedPages = 0;
    fence = Integer.MAX_VALUE;
    bitmapFrom = Integer.MAX_VALUE;
    bitmapTo = Integer.MAX_VALUE;
    clean.clear();
  }

  /** Free pages at or past the fence that wait for checkpoints or readers. */
  long pendingPastFence() {
    return pendingFrom(fence);
  }

  /** Free pages at or past page from that wait for checkpoints or readers (fenced only). */
  long pendingFrom(final long from) {
    if (fence == Integer.MAX_VALUE) {
      return 0;
    }
    final long fence = Math.max(this.fence, from);
    long n = 0;
    for (final ArrayDeque<Pending> queue :
        java.util.List.of(pending, uncaptured, reservedPending)) {
      for (final Pending p : queue) {
        for (int i = 0; i < p.size; i++) {
          final long s = p.starts[i];
          final long e = s + p.lengths[i];
          if (e > fence) {
            n += e - Math.max(s, fence);
          }
        }
      }
    }
    return n;
  }

  /** Free pages past the fence from page from on. */
  long fencedFrom(final long from) {
    final int f = (int) Math.max(from, fence == Integer.MAX_VALUE ? nextPid : fence);
    return f >= nextPid ? 0 : fenced.get(f, (int) nextPid).cardinality();
  }

  /** Whether every page from the fence to the end of the file is free to cut. */
  boolean tailFree() {
    return tailFreeFrom(fence);
  }

  /** Whether every page from cut, at or past the fence, to the end of the file is free to cut. */
  boolean tailFreeFrom(final long cut) {
    return fence != Integer.MAX_VALUE
        && cut >= fence
        && cut <= nextPid
        && fenced.nextClearBit((int) cut) >= nextPid;
  }

  /** Cuts the file at the fence (see {@link #truncateAt}). */
  long truncateAtFence() {
    return truncateAt(fence);
  }

  /**
   * Cuts the file at page cut, at or past the fence, once {@link #tailFreeFrom}: no reader or meta
   * page reaches a page past it, as each was free and done waiting. The free pages between the
   * fence and the cut become reusable. Returns the new page count.
   */
  long truncateAt(final long cut) {
    if (!tailFreeFrom(cut)) {
      throw new IllegalStateException("pages past the cut are still in use");
    }
    final int at = (int) cut;
    final int first = fenced.nextSetBit(fence);
    if (first >= 0 && first < at) {
      final BitSet keep = fenced.get(0, at);
      reusable.or(keep);
      reusablePages += keep.cardinality();
      lowWater = Math.min(lowWater, first);
    }
    fenced.clear();
    fencedPages = 0;
    trimmed.clear(at, Math.max(at, trimmed.length()));
    bornSinceCapture.clear(at, Math.max(at, bornSinceCapture.length()));
    clean.clear(at, Math.max(at, clean.length()));
    nextPid = at;
    fence = Integer.MAX_VALUE;
    bitmapFrom = Integer.MAX_VALUE;
    bitmapTo = Integer.MAX_VALUE;
    runCursor = Math.min(runCursor, at);
    return nextPid;
  }

  /** Whether the subtree at pid is known to hold no page past the fence. */
  boolean isClean(final long pid) {
    return clean.get((int) pid);
  }

  void markClean(final long pid) {
    clean.set((int) pid);
  }

  /**
   * Finds runs of reusable pages whose disk blocks were not given back yet, of at least minPages,
   * from page from[0] on: up to starts.length of them, into starts and lens. Returns how many, and
   * leaves in from[0] where to go on, or -1 past the last free page.
   */
  int untrimmedRuns(final int[] from, final int minPages, final int[] starts, final int[] lens) {
    int n = 0;
    int i = from[0];
    while (true) {
      // the reusable pages all lie below the fence, the fenced ones past it
      final int r = reusable.nextSetBit(i);
      i = r >= 0 ? r : fenced.nextSetBit(Math.max(i, fence == Integer.MAX_VALUE ? i : fence));
      if (i < 0) {
        from[0] = -1;
        return n;
      }
      final int end = (r >= 0 ? reusable : fenced).nextClearBit(i);
      int j = trimmed.nextClearBit(i);
      while (j < end) {
        if (n == starts.length) {
          from[0] = j;
          return n;
        }
        final int t = trimmed.nextSetBit(j);
        final int k = t < 0 ? end : Math.min(end, t);
        if (k - j >= minPages) {
          starts[n] = j;
          lens[n] = k - j;
          n++;
        }
        j = trimmed.nextClearBit(k);
      }
      i = end;
    }
  }

  /** The disk blocks of reusable pages [s, s + n) were given back. */
  void markTrimmed(final int s, final int n) {
    trimmed.set(s, s + n);
  }

  /** Gives back pages allocated and never written: reusable right away. */
  void unallocate(final long start, final int n) {
    if (n <= 0) {
      return;
    }
    final int s = (int) start;
    addFree(s, n);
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
    free(start, n, epoch, version, false);
  }

  /**
   * Like {@link #free}, but once the pages may be reused they are kept as one run for {@link
   * #allocateReserved}, for the next free-page bitmap, rather than handed to any writer.
   */
  void freeReserved(final long start, final int n, final long epoch) {
    free(start, n, epoch, 0, true);
  }

  private void free(
      final long start, final int n, final long epoch, final long version, final boolean reserved) {
    final int s = (int) start;
    final boolean neverCaptured = bornSinceCapture.nextClearBit(s) >= s + n;
    final ArrayDeque<Pending> queue =
        reserved ? reservedPending : neverCaptured ? uncaptured : pending;
    final long e = neverCaptured ? Long.MIN_VALUE / 2 : epoch;
    Pending last = queue.peekLast();
    if (last == null || last.epoch != e || last.version != version || last.reserved != reserved) {
      last = new Pending(e, version, reserved);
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
    promote(reservedPending, completedCheckpoints, Long.MAX_VALUE);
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
      pendingPages -= p.pages;
      if (!p.reserved) {
        promotedPages += p.pages;
      }
      for (int i = 0; i < p.size; i++) {
        final int s = (int) p.starts[i];
        if (p.reserved && s + p.lengths[i] <= fence) {
          reservedRuns.addLast(new long[] {s, p.lengths[i]});
          if (reservedRuns.size() > MAX_RESERVED_RUNS) {
            final long[] old = reservedRuns.pollFirst();
            release((int) old[0], (int) old[1]);
          }
        } else {
          release(s, p.lengths[i]);
        }
      }
    }
  }

  /**
   * Every page that is free with respect to the current tree, the reusable and the pending ones, as
   * bitmap words. This is what a checkpoint persists.
   */
  long[] snapshotAllFree() {
    final BitSet all = (BitSet) reusable.clone();
    all.or(fenced);
    for (final long[] r : reservedRuns) {
      all.set((int) r[0], (int) (r[0] + r[1]));
    }
    for (final ArrayDeque<Pending> queue :
        java.util.List.of(pending, uncaptured, reservedPending)) {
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
