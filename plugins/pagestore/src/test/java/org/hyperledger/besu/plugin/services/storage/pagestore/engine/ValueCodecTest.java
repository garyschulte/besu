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

class ValueCodecTest {

  private static byte[] roundTrip(final byte[] v) {
    final byte[] e = ValueCodec.encode(v);
    assertThat(ValueCodec.decode(e)).isEqualTo(v);
    return e;
  }

  @Test
  void slotValuesKeepOnlyTheirSignificantBytes() {
    final byte[] small = new byte[32];
    small[31] = 7;
    assertThat(roundTrip(small)).hasSize(2);
    final byte[] address = new byte[32];
    new Random(1).nextBytes(address);
    System.arraycopy(new byte[12], 0, address, 0, 12);
    assertThat(roundTrip(address)).hasSize(21);
    assertThat(roundTrip(new byte[32])).hasSize(1);
  }

  @Test
  void anyValueRoundTrips() {
    final Random r = new Random(2);
    for (int i = 0; i < 20_000; i++) {
      final byte[] v = new byte[r.nextInt(i % 100 == 0 ? 5000 : 300)];
      if (r.nextBoolean()) {
        r.nextBytes(v);
      }
      // leading zeros of every length, including more than one header can count
      final int zeros = Math.min(v.length, r.nextInt(200));
      java.util.Arrays.fill(v, 0, zeros, (byte) 0);
      roundTrip(v);
    }
    assertThat(roundTrip(new byte[0])).hasSize(1);
    assertThat(roundTrip(new byte[] {1, 2, 3})).containsExactly(0, 1, 2, 3);
  }
}
