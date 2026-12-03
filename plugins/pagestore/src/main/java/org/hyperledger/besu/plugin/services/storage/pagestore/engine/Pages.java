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
import java.nio.ByteOrder;

/**
 * Page layout. Pages are immutable once written: every change writes a new, fully packed page.
 *
 * <pre>
 * header (16 bytes)
 *   0  u8   type (LEAF / BRANCH)
 *   2  u16  count
 *   4  u16  leaf: length of the key prefix all keys of the page share
 *   6  u16  leaf: offset of that prefix (stored above the cells)
 *   8  u64  leftmost child (branch only)
 * leaf keys are stored without the shared prefix: slot key length and head refer to the suffix
 * leaf slots, 8 bytes each, sorted by key:
 *   0  u16  cell offset
 *   2  u16  key length
 *   4  u32  key head: the first 4 key bytes, big endian, zero padded (compared unsigned)
 * leaf cell: key bytes, u32 value info, then the value, or the u64 first page of its overflow run
 *   value info: length, with bit 31 set when the value is in overflow pages
 * branch slots, 16 bytes each: u16 cell offset, u16 key length, u32 head, u64 child
 * branch cell: separator key bytes. Child i holds the keys k with sep[i] <= k < sep[i+1],
 *   the leftmost child the keys below sep[0].
 * </pre>
 */
public final class Pages {
  private Pages() {}

  public static final byte LEAF = 1;
  public static final byte BRANCH = 2;
  public static final int HDR = 16;
  public static final int LEAF_SLOT = 8;
  public static final int BRANCH_SLOT = 16;
  public static final int OVERFLOW_BIT = 0x8000_0000;

  /**
   * With OVERFLOW_BIT: the bytes past the last full overflow page follow the page id in the cell.
   */
  public static final int TAIL_BIT = 0x4000_0000;

  public static final int LEN_MASK = 0x3FFF_FFFF;
  public static final int MAX_KEY = 1024;

  static final ValueLayout.OfByte BYTE = ValueLayout.JAVA_BYTE;
  static final ValueLayout.OfShort SHORT = ValueLayout.JAVA_SHORT_UNALIGNED;
  static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT_UNALIGNED;
  static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED;
  static final ValueLayout.OfLong LONG_BE =
      ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
  static final VarHandle BA_LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  static byte type(final MemorySegment s, final long p) {
    return s.get(BYTE, p);
  }

  static int count(final MemorySegment s, final long p) {
    return s.get(SHORT, p + 2) & 0xFFFF;
  }

  static long leftmost(final MemorySegment s, final long p) {
    return s.get(LONG, p + 8);
  }

  static int head(final byte[] key) {
    final int n = key.length;
    int h = 0;
    for (int i = 0; i < 4; i++) {
      h = (h << 8) | (i < n ? key[i] & 0xFF : 0);
    }
    return h;
  }

  static int head(final MemorySegment s, final long off, final int len) {
    int h = 0;
    for (int i = 0; i < 4; i++) {
      h = (h << 8) | (i < len ? s.get(BYTE, off + i) & 0xFF : 0);
    }
    return h;
  }

  /** Unsigned lexicographic comparison of a key with key bytes in a page. */
  static int compare(final byte[] k, final MemorySegment s, final long off, final int len) {
    return compare(k, 0, s, off, len);
  }

  /** Unsigned lexicographic comparison of k[from..] with key bytes in a page. */
  static int compare(
      final byte[] k, final int from, final MemorySegment s, final long off, final int len) {
    final int klen = k.length - from;
    final int n = Math.min(klen, len);
    int i = 0;
    for (; i + 8 <= n; i += 8) {
      final long a = (long) BA_LONG_BE.get(k, from + i);
      final long b = s.get(LONG_BE, off + i);
      if (a != b) {
        return Long.compareUnsigned(a, b);
      }
    }
    for (; i < n; i++) {
      final int a = k[from + i] & 0xFF;
      final int b = s.get(BYTE, off + i) & 0xFF;
      if (a != b) {
        return a - b;
      }
    }
    return klen - len;
  }

  static int head(final byte[] key, final int from) {
    final int n = key.length;
    int h = 0;
    for (int i = from; i < from + 4; i++) {
      h = (h << 8) | (i < n ? key[i] & 0xFF : 0);
    }
    return h;
  }

  static int prefixLen(final MemorySegment s, final long p) {
    return s.get(SHORT, p + 4) & 0xFFFF;
  }

  static int prefixOff(final MemorySegment s, final long p) {
    return s.get(SHORT, p + 6) & 0xFFFF;
  }

  /**
   * Compares a key with the prefix of a leaf: negative when the key sorts before every key with
   * that prefix, positive when after, 0 when the key starts with it.
   */
  static int comparePrefix(final byte[] k, final MemorySegment s, final long p, final int pl) {
    final int n = Math.min(k.length, pl);
    final long off = p + prefixOff(s, p);
    int i = 0;
    for (; i + 8 <= n; i += 8) {
      final long a = (long) BA_LONG_BE.get(k, i);
      final long b = s.get(LONG_BE, off + i);
      if (a != b) {
        return Long.compareUnsigned(a, b);
      }
    }
    for (; i < n; i++) {
      final int a = k[i] & 0xFF;
      final int b = s.get(BYTE, off + i) & 0xFF;
      if (a != b) {
        return a - b;
      }
    }
    return k.length < pl ? -1 : 0;
  }

  /** Compares a key with the full key (prefix and suffix) of leaf entry i. */
  static int compareLeafKey(final byte[] k, final MemorySegment s, final long p, final int i) {
    final int pl = prefixLen(s, p);
    if (pl > 0) {
      final int c = comparePrefix(k, s, p, pl);
      if (c != 0) {
        return c;
      }
    }
    final long slot = leafSlot(p, i);
    return compare(k, pl, s, p + (s.get(SHORT, slot) & 0xFFFF), s.get(SHORT, slot + 2) & 0xFFFF);
  }

  /** Unsigned lexicographic comparison of two arrays. */
  public static int compare(final byte[] a, final byte[] b) {
    return java.util.Arrays.compareUnsigned(a, b);
  }

  // ---- leaf ----

  static long leafSlot(final long p, final int i) {
    return p + HDR + (long) i * LEAF_SLOT;
  }

  static int leafCellOff(final MemorySegment s, final long p, final int i) {
    return s.get(SHORT, leafSlot(p, i)) & 0xFFFF;
  }

  static int leafKeyLen(final MemorySegment s, final long p, final int i) {
    return s.get(SHORT, leafSlot(p, i) + 2) & 0xFFFF;
  }

  /** Binary search in a leaf. Returns the index of the key, or -(insertion point) - 1. */
  static int leafSearch(final MemorySegment s, final long p, final byte[] key) {
    return leafSearchFrom(s, p, key, 0, count(s, p));
  }

  /** Binary search in [from, to) of a leaf, same result convention as leafSearch. */
  static int leafSearchFrom(
      final MemorySegment s, final long p, final byte[] key, final int from, final int to) {
    final int pl = prefixLen(s, p);
    if (pl > 0) {
      final int c = comparePrefix(key, s, p, pl);
      if (c < 0) {
        return -(from + 1);
      }
      if (c > 0) {
        return -(to + 1);
      }
    }
    final int keyHead = head(key, pl);
    int lo = from;
    int hi = to - 1;
    while (lo <= hi) {
      final int mid = (lo + hi) >>> 1;
      final long slot = leafSlot(p, mid);
      int c = Integer.compareUnsigned(keyHead, s.get(INT, slot + 4));
      if (c == 0) {
        final int off = s.get(SHORT, slot) & 0xFFFF;
        final int len = s.get(SHORT, slot + 2) & 0xFFFF;
        c = compare(key, pl, s, p + off, len);
      }
      if (c > 0) {
        lo = mid + 1;
      } else if (c < 0) {
        hi = mid - 1;
      } else {
        return mid;
      }
    }
    return -(lo + 1);
  }

  // ---- branch ----

  static long branchSlot(final long p, final int i) {
    return p + HDR + (long) i * BRANCH_SLOT;
  }

  static long branchChild(final MemorySegment s, final long p, final int i) {
    return i < 0 ? leftmost(s, p) : s.get(LONG, branchSlot(p, i) + 8);
  }

  /** Index of the child to descend into for the key: -1 for the leftmost child. */
  static int branchSearch(
      final MemorySegment s, final long p, final byte[] key, final int keyHead) {
    int lo = 0;
    int hi = count(s, p) - 1;
    // find the last separator <= key
    while (lo <= hi) {
      final int mid = (lo + hi) >>> 1;
      final long slot = branchSlot(p, mid);
      int c = Integer.compareUnsigned(keyHead, s.get(INT, slot + 4));
      if (c == 0) {
        final int off = s.get(SHORT, slot) & 0xFFFF;
        final int len = s.get(SHORT, slot + 2) & 0xFFFF;
        c = compare(key, s, p + off, len);
      }
      if (c >= 0) {
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return lo - 1;
  }

  static byte[] copyBytes(final MemorySegment s, final long off, final int len) {
    final byte[] out = new byte[len];
    MemorySegment.copy(s, BYTE, off, out, 0, len);
    return out;
  }
}
