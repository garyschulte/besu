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

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Copies of branch pages on the heap, for point reads: a descent through the mapping touches a
 * few cache lines on each of several pages spread over a mapping much larger than memory, and pays
 * TLB misses and minor faults for them (the kernel unmaps file pages it reclaims).
 *
 * <p>Direct mapped by page id. A page's contents never change while any reader can reach it (copy
 * on write); a page id is only rewritten after the free space hands it out again, which {@link
 * #invalidate} hears about. An entry is an immutable copy, so a reader never sees a torn page.
 *
 * <p>A reader that copies a page and then installs it may race with the invalidation of that page
 * id: each slot has a counter the invalidation bumps before clearing the slot, and an installing
 * reader removes its entry again when the counter moved meanwhile.
 */
final class BranchCache {
  private static final VarHandle ENTRIES = MethodHandles.arrayElementVarHandle(Entry[].class);
  private static final VarHandle STAMPS = MethodHandles.arrayElementVarHandle(long[].class);

  private record Entry(long pid, MemorySegment page) {}

  private final Entry[] entries;
  private final long[] stamps;
  private final int mask;
  private final int pageSize;

  /** A cache of about bytes bytes of pages, or null when bytes is 0. */
  static BranchCache create(final long bytes, final int pageSize) {
    if (bytes <= 0) {
      return null;
    }
    final long pages = Math.max(64, bytes / pageSize);
    final int slots = (int) Math.min(1 << 30, Long.highestOneBit(pages));
    return new BranchCache(slots, pageSize);
  }

  private BranchCache(final int slots, final int pageSize) {
    this.entries = new Entry[slots];
    this.stamps = new long[slots];
    this.mask = slots - 1;
    this.pageSize = pageSize;
  }

  private int slot(final long pid) {
    return (int) ((pid * 0x9E3779B97F4A7C15L) >>> 33) & mask;
  }

  /** The cached copy of page pid (offset 0), or null. */
  MemorySegment get(final long pid) {
    final Entry e = (Entry) ENTRIES.getAcquire(entries, slot(pid));
    return e != null && e.pid == pid ? e.page : null;
  }

  /** The stamp to pass to {@link #put}, read before the page is. */
  long stamp(final long pid) {
    return (long) STAMPS.getVolatile(stamps, slot(pid));
  }

  /** Caches a copy of page pid, read from s at p after {@link #stamp} returned stamp. */
  MemorySegment put(final long pid, final long stamp, final MemorySegment s, final long p) {
    final byte[] copy = new byte[pageSize];
    MemorySegment.copy(s, ValueLayout.JAVA_BYTE, p, copy, 0, pageSize);
    final MemorySegment page = MemorySegment.ofArray(copy);
    final int i = slot(pid);
    final Entry e = new Entry(pid, page);
    ENTRIES.setVolatile(entries, i, e);
    if ((long) STAMPS.getVolatile(stamps, i) != stamp) {
      // the page id was handed out again meanwhile: what was read may be stale
      ENTRIES.compareAndSet(entries, i, e, null);
    }
    return page;
  }

  /** Page ids [pid, pid + n) are about to be rewritten. */
  void invalidate(final long pid, final int n) {
    for (long q = pid; q < pid + n; q++) {
      final int i = slot(q);
      STAMPS.getAndAdd(stamps, i, 1L);
      final Entry e = (Entry) ENTRIES.getVolatile(entries, i);
      if (e != null && e.pid == q) {
        ENTRIES.compareAndSet(entries, i, e, null);
      }
    }
  }
}
