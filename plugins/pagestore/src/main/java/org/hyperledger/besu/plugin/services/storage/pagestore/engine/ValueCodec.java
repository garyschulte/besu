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
 * Values of an encoded tree carry a one byte header: RAW followed by the value, or LZ4 followed by
 * the original length (4 bytes, little endian) and the compressed block. Values are compressed when
 * that saves at least an eighth, so incompressible data costs one byte.
 */
final class ValueCodec {
  private ValueCodec() {}

  static final byte RAW = 0;
  static final byte LZ4 = 1;
  static final int MIN_COMPRESS = 64;

  private static final ThreadLocal<byte[][]> SCRATCH = ThreadLocal.withInitial(() -> new byte[1][]);

  static byte[] encode(final byte[] value) {
    final int n = value.length;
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
    final byte[] out = new byte[n + 1];
    out[0] = RAW;
    System.arraycopy(value, 0, out, 1, n);
    return out;
  }

  static byte[] decode(final byte[] stored) {
    if (stored == null) {
      return null;
    }
    if (stored[0] == RAW) {
      return Arrays.copyOfRange(stored, 1, stored.length);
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
