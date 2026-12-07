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

import java.util.Arrays;

/**
 * Values of an encoded tree carry a one byte header: RAW followed by the value, LZ4 followed by the
 * original length (4 bytes, little endian) and the compressed block, or ZEROS | n followed by the
 * value without its first n bytes, which are zeros (n from 1 to 127). Values are compressed when
 * that saves at least an eighth; otherwise their leading zeros are dropped, so a storage slot
 * value, 32 bytes padded with zeros, keeps only its significant bytes. Data with neither costs one
 * byte.
 */
final class ValueCodec {
  private ValueCodec() {}

  static final byte RAW = 0;
  static final byte LZ4 = 1;
  static final int ZEROS = 0x80; // | the number of leading zero bytes dropped
  static final int MAX_ZEROS = 0x7F;
  static final int MIN_COMPRESS = 64;

  /**
   * | TAIL_CODE, TAIL_ROOT: an account's RLP with the empty code hash at its end, the empty storage
   * root before that, or both, each with its 0xa0 string header, dropped (66 bytes for most
   * accounts).
   */
  static final int TAIL = 0x10;

  static final int TAIL_CODE = 1;
  static final int TAIL_ROOT = 2;
  private static final int HASH_ITEM = 33; // 0xa0 || 32-byte hash
  private static final byte[] EMPTY_CODE_ITEM =
      item("c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470");
  private static final byte[] EMPTY_ROOT_ITEM =
      item("56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421");

  private static byte[] item(final String hash) {
    final byte[] h = java.util.HexFormat.of().parseHex(hash);
    final byte[] out = new byte[HASH_ITEM];
    out[0] = (byte) 0xa0;
    System.arraycopy(h, 0, out, 1, 32);
    return out;
  }

  private static boolean itemAt(final byte[] v, final int at, final byte[] item) {
    return at >= 0 && Arrays.equals(v, at, at + HASH_ITEM, item, 0, HASH_ITEM);
  }

  /** The value without its empty root and code hash items, or null if it ends in neither. */
  private static byte[] dropTail(final byte[] value) {
    final int n = value.length;
    final boolean code = itemAt(value, n - HASH_ITEM, EMPTY_CODE_ITEM);
    final boolean root = itemAt(value, n - 2 * HASH_ITEM, EMPTY_ROOT_ITEM);
    if (!code && !root) {
      return null;
    }
    final int flags = (code ? TAIL_CODE : 0) | (root ? TAIL_ROOT : 0);
    final byte[] out = new byte[1 + n - (code ? HASH_ITEM : 0) - (root ? HASH_ITEM : 0)];
    out[0] = (byte) (TAIL | flags);
    if (root) {
      System.arraycopy(value, 0, out, 1, n - 2 * HASH_ITEM);
      if (!code) {
        System.arraycopy(value, n - HASH_ITEM, out, 1 + n - 2 * HASH_ITEM, HASH_ITEM);
      }
    } else {
      System.arraycopy(value, 0, out, 1, n - HASH_ITEM);
    }
    return out;
  }

  private static byte[] restoreTail(final byte[] stored) {
    final boolean code = (stored[0] & TAIL_CODE) != 0;
    final boolean root = (stored[0] & TAIL_ROOT) != 0;
    final int body = stored.length - 1;
    final byte[] out = new byte[body + (code ? HASH_ITEM : 0) + (root ? HASH_ITEM : 0)];
    if (root) {
      // the root item goes before the last item of the body unless the code item went too
      final int before = code ? body : body - HASH_ITEM;
      System.arraycopy(stored, 1, out, 0, before);
      System.arraycopy(EMPTY_ROOT_ITEM, 0, out, before, HASH_ITEM);
      if (code) {
        System.arraycopy(EMPTY_CODE_ITEM, 0, out, before + HASH_ITEM, HASH_ITEM);
      } else {
        System.arraycopy(stored, 1 + before, out, before + HASH_ITEM, HASH_ITEM);
      }
    } else {
      System.arraycopy(stored, 1, out, 0, body);
      System.arraycopy(EMPTY_CODE_ITEM, 0, out, body, HASH_ITEM);
    }
    return out;
  }

  private static final ThreadLocal<byte[][]> SCRATCH = ThreadLocal.withInitial(() -> new byte[1][]);

  static byte[] encode(final byte[] value) {
    final int n = value.length;
    if (n >= HASH_ITEM) {
      final byte[] t = dropTail(value);
      if (t != null) {
        return t;
      }
    }
    if (n >= MIN_COMPRESS) {
      final byte[][] holder = SCRATCH.get();
      final int need = 5 + Lz4.maxCompressedLength(n);
      byte[] buf = holder[0];
      if (buf == null || buf.length < need) {
        buf = new byte[Math.max(need, 64 << 10)];
        holder[0] = buf;
      }
      final int c = Lz4.compress(value, n, buf, 5);
      if (5 + c <= n - (n >>> 3)) {
        buf[0] = LZ4;
        buf[1] = (byte) n;
        buf[2] = (byte) (n >>> 8);
        buf[3] = (byte) (n >>> 16);
        buf[4] = (byte) (n >>> 24);
        return Arrays.copyOf(buf, 5 + c);
      }
    }
    int z = 0;
    while (z < n && z < MAX_ZEROS && value[z] == 0) {
      z++;
    }
    final byte[] out = new byte[n - z + 1];
    out[0] = z == 0 ? RAW : (byte) (ZEROS | z);
    System.arraycopy(value, z, out, 1, n - z);
    return out;
  }

  static byte[] decode(final byte[] stored) {
    if (stored == null) {
      return null;
    }
    if (stored[0] == RAW) {
      return Arrays.copyOfRange(stored, 1, stored.length);
    }
    if ((stored[0] & ZEROS) != 0) {
      final int z = stored[0] & MAX_ZEROS;
      final byte[] out = new byte[z + stored.length - 1];
      System.arraycopy(stored, 1, out, z, stored.length - 1);
      return out;
    }
    if ((stored[0] & ~(TAIL_CODE | TAIL_ROOT)) == TAIL) {
      return restoreTail(stored);
    }
    if (stored[0] != LZ4) {
      throw new IllegalStateException("unknown value encoding " + stored[0]);
    }
    final int n =
        (stored[1] & 0xFF)
            | (stored[2] & 0xFF) << 8
            | (stored[3] & 0xFF) << 16
            | (stored[4] & 0xFF) << 24;
    return Lz4.decompress(stored, 5, stored.length - 5, n);
  }
}
