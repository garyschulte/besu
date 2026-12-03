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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * LZ4 block format, in plain Java. Unaligned loads go through VarHandle byte array views, which the
 * JIT turns into single loads; there is no Unsafe and no native code.
 *
 * <p>The block format: sequences of a token (literal length in the high nibble, match length - 4 in
 * the low one, 15 meaning more bytes follow, each 255 meaning more again), the literals, a 2-byte
 * little endian offset and the extra match length bytes. The last sequence has literals only.
 * Matches end at least 5 bytes before the end, and none starts in the last 12.
 */
public final class Lz4 {
  private Lz4() {}

  private static final VarHandle INT_LE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONG_LE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private static final int MIN_MATCH = 4;
  private static final int LAST_LITERALS = 5;
  private static final int MF_LIMIT = 12;
  private static final int HASH_LOG = 14;
  private static final int MAX_DISTANCE = 65535;
  private static final int SKIP_TRIGGER = 6;

  // per thread: compressing never allocates beyond its output
  private static final ThreadLocal<int[]> TABLES =
      ThreadLocal.withInitial(() -> new int[1 << HASH_LOG]);

  /** Worst case size of the compressed form of n bytes. */
  public static int maxCompressedLength(final int n) {
    return n + n / 255 + 16;
  }

  private static int hash(final int v) {
    return (v * -1640531535) >>> (32 - HASH_LOG);
  }

  /**
   * Compresses src[0, srcLen) into dst from dstOff. Returns the number of bytes written. dst must
   * have room for maxCompressedLength(srcLen).
   */
  public static int compress(
      final byte[] src, final int srcLen, final byte[] dst, final int dstOff) {
    int op = dstOff;
    int anchor = 0;
    if (srcLen >= MF_LIMIT + 1) {
      final int[] table = TABLES.get();
      Arrays.fill(table, -1);
      final int matchLimit = srcLen - LAST_LITERALS;
      final int inputLimit = srcLen - MF_LIMIT;
      int ip = 0;
      table[hash((int) INT_LE.get(src, ip))] = ip;
      ip++;
      outer:
      while (ip < inputLimit) {
        // find a match, skipping faster through incompressible input
        int ref;
        int searchMatchNb = 1 << SKIP_TRIGGER;
        int forward = ip;
        while (true) {
          ip = forward;
          forward += searchMatchNb++ >>> SKIP_TRIGGER;
          if (ip >= inputLimit) {
            break outer;
          }
          final int seq = (int) INT_LE.get(src, ip);
          final int h = hash(seq);
          ref = table[h];
          table[h] = ip;
          if (ref >= 0 && ip - ref <= MAX_DISTANCE && (int) INT_LE.get(src, ref) == seq) {
            break;
          }
        }
        // extend the match backwards
        while (ip > anchor && ref > 0 && src[ip - 1] == src[ref - 1]) {
          ip--;
          ref--;
        }
        // literals
        final int litLen = ip - anchor;
        final int tokenPos = op++;
        int token;
        if (litLen >= 15) {
          token = 15 << 4;
          op = writeLength(dst, op, litLen - 15);
        } else {
          token = litLen << 4;
        }
        System.arraycopy(src, anchor, dst, op, litLen);
        op += litLen;
        // offset and match length
        dst[op++] = (byte) (ip - ref);
        dst[op++] = (byte) ((ip - ref) >>> 8);
        int matchLen = MIN_MATCH + commonBytes(src, ip + MIN_MATCH, ref + MIN_MATCH, matchLimit);
        ip += matchLen;
        matchLen -= MIN_MATCH;
        if (matchLen >= 15) {
          token |= 15;
          op = writeLength(dst, op, matchLen - 15);
        } else {
          token |= matchLen;
        }
        dst[tokenPos] = (byte) token;
        anchor = ip;
        if (ip >= inputLimit) {
          break;
        }
        // index the position two back, then try for an immediate next match
        table[hash((int) INT_LE.get(src, ip - 2))] = ip - 2;
        forward = ip;
      }
    }
    // last literals
    final int litLen = srcLen - anchor;
    if (litLen >= 15) {
      dst[op++] = (byte) (15 << 4);
      op = writeLength(dst, op, litLen - 15);
    } else {
      dst[op++] = (byte) (litLen << 4);
    }
    System.arraycopy(src, anchor, dst, op, litLen);
    op += litLen;
    return op - dstOff;
  }

  private static int writeLength(final byte[] dst, final int at, final int len) {
    int op = at;
    int l = len;
    while (l >= 255) {
      dst[op++] = (byte) 255;
      l -= 255;
    }
    dst[op++] = (byte) l;
    return op;
  }

  /** Number of equal bytes at a and b, stopping at limit for a. */
  private static int commonBytes(final byte[] s, final int a, final int b, final int limit) {
    int n = 0;
    while (a + n + 8 <= limit) {
      final long x = (long) LONG_LE.get(s, a + n) ^ (long) LONG_LE.get(s, b + n);
      if (x != 0) {
        return n + (Long.numberOfTrailingZeros(x) >>> 3);
      }
      n += 8;
    }
    while (a + n < limit && s[a + n] == s[b + n]) {
      n++;
    }
    return n;
  }

  /**
   * Decompresses src[srcOff, srcOff + srcLen) into a new array of exactly originalLength bytes.
   *
   * @throws IllegalArgumentException when the input is malformed
   */
  public static byte[] decompress(
      final byte[] src, final int srcOff, final int srcLen, final int originalLength) {
    final byte[] dst = new byte[originalLength];
    int ip = srcOff;
    final int srcEnd = srcOff + srcLen;
    int op = 0;
    while (ip < srcEnd) {
      final int token = src[ip++] & 0xFF;
      int litLen = token >>> 4;
      if (litLen == 15) {
        int b;
        do {
          b = src[ip++] & 0xFF;
          litLen += b;
        } while (b == 255);
      }
      if (litLen > 0) {
        if (op + litLen > originalLength || ip + litLen > srcEnd) {
          throw new IllegalArgumentException("malformed LZ4 input: literals out of bounds");
        }
        System.arraycopy(src, ip, dst, op, litLen);
        ip += litLen;
        op += litLen;
      }
      if (ip >= srcEnd) {
        break;
      }
      final int offset = (src[ip] & 0xFF) | ((src[ip + 1] & 0xFF) << 8);
      ip += 2;
      int matchLen = token & 0x0F;
      if (matchLen == 15) {
        int b;
        do {
          b = src[ip++] & 0xFF;
          matchLen += b;
        } while (b == 255);
      }
      matchLen += MIN_MATCH;
      int ref = op - offset;
      if (offset == 0 || ref < 0 || op + matchLen > originalLength) {
        throw new IllegalArgumentException("malformed LZ4 input: bad match");
      }
      if (offset >= matchLen) {
        System.arraycopy(dst, ref, dst, op, matchLen);
        op += matchLen;
      } else {
        // overlapping copy: the match repeats bytes it is writing
        for (int i = 0; i < matchLen; i++) {
          dst[op++] = dst[ref++];
        }
      }
    }
    if (op != originalLength) {
      throw new IllegalArgumentException("malformed LZ4 input: length mismatch");
    }
    return dst;
  }
}
