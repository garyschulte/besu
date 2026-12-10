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

import java.nio.ByteBuffer;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KeyFilterTest {
  @TempDir Path dir;

  private static byte[] key(final long i) {
    return ByteBuffer.allocate(40).putLong(i * 0x9E3779B97F4A7C15L).putLong(8, i).array();
  }

  private static double falsePositives(final KeyFilter f, final int keys) {
    int wrong = 0;
    for (int i = keys; i < 2 * keys; i++) {
      if (f.mightContain(key(i))) {
        wrong++;
      }
    }
    return (double) wrong / keys;
  }

  @Test
  void fewerBitsAKeyLetMoreAbsentKeysThroughButNeverRuleOutOneItHolds() throws Exception {
    final int keys = 400_000;
    // 2^22 bits for 10 a key, 2^21 for 5, 2^20 for 2: about 10.5, 5.2 and 2.6 bits a key
    final int[] bitsPerKey = {10, 5, 2};
    final int[] hashes = {7, 4, 2};
    final double[] atMost = {0.012, 0.11, 0.33};
    double before = 0;
    for (int c = 0; c < bitsPerKey.length; c++) {
      final KeyFilter f = new KeyFilter(keys, bitsPerKey[c]);
      assertThat(f.hashes()).isEqualTo(hashes[c]);
      assertThat(f.bitCount()).isEqualTo(1L << (22 - c));
      for (int i = 0; i < keys; i++) {
        f.add(key(i));
      }
      for (int i = 0; i < keys; i++) {
        assertThat(f.mightContain(key(i))).isTrue();
      }
      final double fp = falsePositives(f, keys);
      assertThat(fp).isGreaterThan(before).isLessThan(atMost[c]);
      before = fp;

      // a saved filter comes back with its hashes
      final Path file = dir.resolve("filter-" + c + ".bin");
      f.save(file, 42);
      assertThat(KeyFilter.load(file, 41)).isNull();
      final KeyFilter loaded = KeyFilter.load(file, 42);
      assertThat(loaded.hashes()).isEqualTo(hashes[c]);
      assertThat(loaded.bitCount()).isEqualTo(f.bitCount());
      assertThat(falsePositives(loaded, keys)).isEqualTo(fp);
      for (int i = 0; i < keys; i += 97) {
        assertThat(loaded.mightContain(key(i))).isTrue();
      }
    }
  }
}
