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

  /** Per-tree codecs, as recorded in the meta page. */
  static final byte NONE = 0;

  static final byte GENERAL = 1;
  static final byte TRIE = 2;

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

  static byte[] encode(final byte codec, final byte[] value) {
    return codec == GENERAL ? encode(value) : codec == TRIE ? encodeTrie(value) : value;
  }

  static byte[] decode(final byte codec, final byte[] stored) {
    return codec == GENERAL ? decode(stored) : codec == TRIE ? decodeTrie(stored) : stored;
  }

  // ---------------------------------------------------------------------------------------
  // Trie codec: values are RLP trie nodes, stored as they are (their first byte is a list
  // header, 0xc0 or more), except a branch node whose children are all hash references or
  // empty and whose value is empty: BRANCH, a 16-bit child bitmap, then the bare hashes, which
  // drops the 0xa0 before each hash and the 0x80 of each empty child (15 bytes on average).
  // A value that is not a list keeps its bytes behind ESCAPE.
  // ---------------------------------------------------------------------------------------

  static final byte ESCAPE = 0;
  static final byte BRANCH = 1;

  static byte[] encodeTrie(final byte[] v) {
    final int n = v.length;
    if (n == 0) {
      return v;
    }
    if ((v[0] & 0xFF) < 0xC0) {
      final byte[] out = new byte[n + 1];
      out[0] = ESCAPE;
      System.arraycopy(v, 0, out, 1, n);
      return out;
    }
    final byte[] b = encodeBranch(v);
    return b != null ? b : v;
  }

  private static byte[] encodeBranch(final byte[] v) {
    final int n = v.length;
    // the payload of such a node is 17 + 32 * children bytes, so its header is fixed by them
    int i = 0;
    int bitmap = 0;
    int kids = 0;
    final int hdr = branchHeaderSize(n);
    if (hdr < 0) {
      return null;
    }
    i = hdr;
    for (int c = 0; c < 16; c++) {
      if (i >= n) {
        return null;
      }
      final int b = v[i] & 0xFF;
      if (b == 0x80) {
        i++;
      } else if (b == 0xA0 && i + 33 <= n) {
        bitmap |= 1 << (15 - c);
        kids++;
        i += 33;
      } else {
        return null;
      }
    }
    if (i != n - 1 || (v[i] & 0xFF) != 0x80) {
      return null;
    }
    final byte[] out = new byte[3 + 32 * kids];
    out[0] = BRANCH;
    out[1] = (byte) (bitmap >>> 8);
    out[2] = (byte) bitmap;
    int o = 3;
    i = hdr;
    for (int c = 0; c < 16; c++) {
      if ((v[i] & 0xFF) == 0x80) {
        i++;
      } else {
        System.arraycopy(v, i + 1, out, o, 32);
        o += 32;
        i += 33;
      }
    }
    // only the canonical header comes back from decoding: keep anything else as it is
    return Arrays.equals(decodeTrie(out), v) ? out : null;
  }

  /** The list header length of an encoded branch node n bytes long, or -1 if none fits. */
  private static int branchHeaderSize(final int n) {
    final int payload = n <= 56 ? n - 1 : n <= 258 ? n - 2 : n - 3;
    return (payload - 17) % 32 == 0 && payload >= 17 ? n - payload : -1;
  }

  static byte[] decodeTrie(final byte[] stored) {
    if (stored == null || stored.length == 0 || (stored[0] & 0xFF) >= 0xC0) {
      return stored;
    }
    if (stored[0] == ESCAPE) {
      return Arrays.copyOfRange(stored, 1, stored.length);
    }
    if (stored[0] != BRANCH) {
      throw new IllegalStateException("unknown trie value encoding " + stored[0]);
    }
    final int bitmap = (stored[1] & 0xFF) << 8 | (stored[2] & 0xFF);
    final int kids = Integer.bitCount(bitmap);
    final int payload = 17 + 32 * kids;
    final int hdr = payload <= 55 ? 1 : payload <= 255 ? 2 : 3;
    final byte[] out = new byte[hdr + payload];
    if (hdr == 1) {
      out[0] = (byte) (0xC0 + payload);
    } else if (hdr == 2) {
      out[0] = (byte) 0xF8;
      out[1] = (byte) payload;
    } else {
      out[0] = (byte) 0xF9;
      out[1] = (byte) (payload >>> 8);
      out[2] = (byte) payload;
    }
    int o = hdr;
    int s = 3;
    for (int c = 0; c < 16; c++) {
      if ((bitmap & (1 << (15 - c))) == 0) {
        out[o++] = (byte) 0x80;
      } else {
        out[o++] = (byte) 0xA0;
        System.arraycopy(stored, s, out, o, 32);
        o += 32;
        s += 32;
      }
    }
    out[o] = (byte) 0x80;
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
