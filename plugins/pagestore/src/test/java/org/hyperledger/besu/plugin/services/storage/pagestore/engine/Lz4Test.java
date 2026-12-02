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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Random;

import org.junit.jupiter.api.Test;

class Lz4Test {

  private static byte[] sample(final Random r, final int len, final int kind) {
    final byte[] b = new byte[len];
    switch (kind) {
      case 0 -> r.nextBytes(b); // incompressible
      case 1 -> {} // zeros
      case 2 -> { // short repeating pattern: overlapping matches
        for (int i = 0; i < len; i++) {
          b[i] = (byte) (i % (1 + r.nextInt(7)));
        }
      }
      default -> { // RLP-like: random chunks repeated, zero padding
        int i = 0;
        while (i < len) {
          final int run = 1 + r.nextInt(40);
          if (r.nextInt(3) == 0 && i > 64) {
            final int from = r.nextInt(i - 32);
            for (int k = 0; k < run && i < len; k++) {
              b[i++] = b[from + k];
            }
          } else if (r.nextBoolean()) {
            for (int k = 0; k < run && i < len; k++) {
              b[i++] = 0;
            }
          } else {
            for (int k = 0; k < run && i < len; k++) {
              b[i++] = (byte) r.nextInt(256);
            }
          }
        }
      }
    }
    return b;
  }

  @Test
  void roundTrips() {
    final Random r = new Random(7);
    for (int n = 0; n < 4000; n++) {
      final int len = n < 300 ? n : r.nextInt(n % 5 == 0 ? 300_000 : 5000);
      final byte[] src = sample(r, len, r.nextInt(4));
      final byte[] dst = new byte[Lz4.maxCompressedLength(len) + 3];
      final int c = Lz4.compress(src, len, dst, 3);
      assertThat(c).isLessThanOrEqualTo(Lz4.maxCompressedLength(len));
      assertThat(Lz4.decompress(dst, 3, c, len)).as("len %d", len).isEqualTo(src);
      // and through the value encoding
      assertThat(ValueCodec.decode(ValueCodec.encode(src))).isEqualTo(src);
    }
  }

  @Test
  void compressesWhatIsCompressible() {
    final byte[] zeros = new byte[100_000];
    assertThat(ValueCodec.encode(zeros).length).isLessThan(1000);
    final byte[] random = sample(new Random(1), 10_000, 0);
    // incompressible data costs one byte
    assertThat(ValueCodec.encode(random).length).isEqualTo(10_001);
  }
}
