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
 *   4  u16  length of the key prefix all keys (leaf) or separators (branch) of the page share
 *   6  u16  offset of that prefix (stored above the cells)
 *   8  u64  leftmost child (branch only)
 * keys and separators are stored without the shared prefix: cell key length and slot head refer
 *   to the suffix (branch pages written before format 4 have no prefix)
 * leaf slots, 4 bytes each, sorted by key:
 *   0  u16  cell offset
 *   2  u16  key head: the first 2 suffix bytes, big endian, zero padded (compared unsigned)
 * leaf cell: key length (1 or 2 bytes), key bytes, value info (1, 2 or 5 bytes), then the value,
 *   or the u64 first page of its overflow run (and the tail of the value, with TAIL_BIT)
 *   lengths below 0x80 take one byte, below 0x4000 two: 0x80 | high bits, then the low byte
 *   value info: an inline value's length as above, or 0xC0 (0xE0 with TAIL_BIT) and a u32 length
 * branch slots, 16 bytes each: u16 cell offset, u16 suffix length, u32 head (first 4 suffix bytes),
 *   u64 child
 * branch cell: separator suffix bytes. Child i holds the keys k with sep[i] <= k < sep[i+1],
 *   the leftmost child the keys below sep[0].
 * </pre>
 */
public final class Pages {
  private Pages() {}

  public static final byte LEAF = 1;
  public static final byte BRANCH = 2;
  public static final int HDR = 16;
  public static final int LEAF_SLOT = 4;
  public static final int BRANCH_SLOT = 16;
  public static final int OVERFLOW_BIT = 0x8000_0000;

  /**
   * With OVERFLOW_BIT: the bytes past the last full overflow page follow the page id in the cell.
   */
  public static final int TAIL_BIT = 0x4000_0000;

  public static final int LEN_MASK = 0x3FFF_FFFF;
  public static final int MAX_KEY = 1024;

  /** Longest value a leaf cell can hold inline: its length must fit the two-byte form. */
  public static final int MAX_INLINE = 0x3FFF;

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
   * Compares a key with the prefix of a page: negative when the key sorts before every key with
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
    return compare(k, pl, s, leafKeyAt(s, p, i), leafKeyLen(s, p, i));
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

  /** Head of a leaf key suffix: its first 2 bytes, as stored in the slot. */
  static int leafHead(final byte[] key, final int from) {
    final int n = key.length;
    return (from < n ? (key[from] & 0xFF) << 8 : 0) | (from + 1 < n ? key[from + 1] & 0xFF : 0);
  }

  /** A length (key suffix or inline value) at a: 1 byte below 0x80, else 2. */
  static int readLen(final MemorySegment s, final long a) {
    final int b = s.get(BYTE, a) & 0xFF;
    return b < 0x80 ? b : (b & 0x3F) << 8 | (s.get(BYTE, a + 1) & 0xFF);
  }

  static int lenSize(final int len) {
    return len < 0x80 ? 1 : 2;
  }

  static int writeLen(final MemorySegment d, final long a, final int len) {
    if (len < 0x80) {
      d.set(BYTE, a, (byte) len);
      return 1;
    }
    d.set(BYTE, a, (byte) (0x80 | len >>> 8));
    d.set(BYTE, a + 1, (byte) len);
    return 2;
  }

  /** The value info at a, as an int: the length, with OVERFLOW_BIT and TAIL_BIT. */
  static int readInfo(final MemorySegment s, final long a) {
    final int b = s.get(BYTE, a) & 0xFF;
    if (b < 0xC0) {
      return b < 0x80 ? b : (b & 0x3F) << 8 | (s.get(BYTE, a + 1) & 0xFF);
    }
    return (s.get(INT, a + 1) & LEN_MASK) | OVERFLOW_BIT | ((b & 0x20) != 0 ? TAIL_BIT : 0);
  }

  static int infoSize(final int info) {
    return (info & OVERFLOW_BIT) != 0 ? 5 : lenSize(info);
  }

  static int writeInfo(final MemorySegment d, final long a, final int info) {
    if ((info & OVERFLOW_BIT) == 0) {
      return writeLen(d, a, info);
    }
    d.set(BYTE, a, (byte) ((info & TAIL_BIT) != 0 ? 0xE0 : 0xC0));
    d.set(INT, a + 1, info & LEN_MASK);
    return 5;
  }

  /** Absolute offset of the key suffix of leaf entry i; its length is at the cell start. */
  static long leafKeyAt(final MemorySegment s, final long p, final int i) {
    final long c = p + leafCellOff(s, p, i);
    return c + ((s.get(BYTE, c) & 0x80) == 0 ? 1 : 2);
  }

  static int leafKeyLen(final MemorySegment s, final long p, final int i) {
    return readLen(s, p + leafCellOff(s, p, i));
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
    final int keyHead = leafHead(key, pl);
    int lo = from;
    int hi = to - 1;
    while (lo <= hi) {
      final int mid = (lo + hi) >>> 1;
      final long slot = leafSlot(p, mid);
      int c = keyHead - (s.get(SHORT, slot + 2) & 0xFFFF);
      if (c == 0) {
        final long cell = p + (s.get(SHORT, slot) & 0xFFFF);
        final int b = s.get(BYTE, cell) & 0xFF;
        final int len = b < 0x80 ? b : (b & 0x3F) << 8 | (s.get(BYTE, cell + 1) & 0xFF);
        c = compare(key, pl, s, cell + (b < 0x80 ? 1 : 2), len);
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
  static int branchSearch(final MemorySegment s, final long p, final byte[] key) {
    final int cnt = count(s, p);
    final int pl = prefixLen(s, p);
    if (pl > 0) {
      final int c = comparePrefix(key, s, p, pl);
      if (c != 0) {
        return c < 0 ? -1 : cnt - 1;
      }
    }
    final int keyHead = head(key, pl);
    int lo = 0;
    int hi = cnt - 1;
    // find the last separator <= key
    while (lo <= hi) {
      final int mid = (lo + hi) >>> 1;
      final long slot = branchSlot(p, mid);
      int c = Integer.compareUnsigned(keyHead, s.get(INT, slot + 4));
      if (c == 0) {
        final int off = s.get(SHORT, slot) & 0xFFFF;
        final int len = s.get(SHORT, slot + 2) & 0xFFFF;
        c = compare(key, pl, s, p + off, len);
      }
      if (c >= 0) {
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return lo - 1;
  }

  /** Compares a key with the full separator (prefix and suffix) of branch entry i. */
  static int compareBranchKey(final byte[] k, final MemorySegment s, final long p, final int i) {
    final int pl = prefixLen(s, p);
    if (pl > 0) {
      final int c = comparePrefix(k, s, p, pl);
      if (c != 0) {
        return c;
      }
    }
    final long slot = branchSlot(p, i);
    return compare(k, pl, s, p + (s.get(SHORT, slot) & 0xFFFF), s.get(SHORT, slot + 2) & 0xFFFF);
  }

  /** The full separator (prefix and suffix) of branch entry i. */
  static byte[] branchKey(final MemorySegment s, final long p, final int i) {
    final int pl = prefixLen(s, p);
    final long slot = branchSlot(p, i);
    final int len = s.get(SHORT, slot + 2) & 0xFFFF;
    final byte[] out = new byte[pl + len];
    if (pl > 0) {
      MemorySegment.copy(s, BYTE, p + prefixOff(s, p), out, 0, pl);
    }
    MemorySegment.copy(s, BYTE, p + (s.get(SHORT, slot) & 0xFFFF), out, pl, len);
    return out;
  }

  /** Length of the common prefix of a and b. */
  static int commonPrefix(final byte[] a, final byte[] b) {
    final int m = java.util.Arrays.mismatch(a, b);
    return m < 0 ? a.length : m;
  }

  static byte[] copyBytes(final MemorySegment s, final long off, final int len) {
    final byte[] out = new byte[len];
    MemorySegment.copy(s, BYTE, off, out, 0, len);
    return out;
  }
}
