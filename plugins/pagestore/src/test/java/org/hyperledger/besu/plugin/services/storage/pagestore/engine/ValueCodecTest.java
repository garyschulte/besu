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

  private static final byte[] EMPTY_ROOT =
      java.util.HexFormat.of()
          .parseHex("56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421");
  private static final byte[] EMPTY_CODE =
      java.util.HexFormat.of()
          .parseHex("c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470");

  /** RLP [nonce, balance, root, code] as Besu stores a flat account. */
  private static byte[] account(
      final int nonce, final byte[] balance, final byte[] root, final byte[] code) {
    final java.io.ByteArrayOutputStream body = new java.io.ByteArrayOutputStream();
    if (nonce == 0) {
      body.write(0x80);
    } else {
      body.write(0x81);
      body.write(nonce);
    }
    body.write(0x80 + balance.length);
    body.writeBytes(balance);
    body.write(0xa0);
    body.writeBytes(root);
    body.write(0xa0);
    body.writeBytes(code);
    final byte[] b = body.toByteArray();
    final byte[] out = new byte[2 + b.length];
    out[0] = (byte) 0xf8;
    out[1] = (byte) b.length;
    System.arraycopy(b, 0, out, 2, b.length);
    return out;
  }

  @Test
  void accountsDropEmptyRootAndCodeHash() {
    final Random r = new Random(3);
    final byte[] balance = new byte[9];
    r.nextBytes(balance);
    final byte[] root = new byte[32];
    final byte[] code = new byte[32];
    r.nextBytes(root);
    r.nextBytes(code);
    // externally owned: 76 bytes down to 12
    final byte[] eoa = account(5, balance, EMPTY_ROOT, EMPTY_CODE);
    assertThat(roundTrip(eoa)).hasSize(eoa.length - 66 + 1);
    // contract without storage: the root goes, the code hash after it stays
    final byte[] noStorage = account(1, balance, EMPTY_ROOT, code);
    assertThat(roundTrip(noStorage)).hasSize(noStorage.length - 33 + 1);
    // storage but no code
    final byte[] noCode = account(0, balance, root, EMPTY_CODE);
    assertThat(roundTrip(noCode)).hasSize(noCode.length - 33 + 1);
    // neither empty: stored as before
    final byte[] full = account(0, balance, root, code);
    assertThat(ValueCodec.decode(ValueCodec.encode(full))).isEqualTo(full);
    // the items alone, and odd placements, still round trip
    final byte[] items = new byte[66];
    items[0] = (byte) 0xa0;
    System.arraycopy(EMPTY_ROOT, 0, items, 1, 32);
    items[33] = (byte) 0xa0;
    System.arraycopy(EMPTY_CODE, 0, items, 34, 32);
    assertThat(roundTrip(items)).hasSize(1);
    assertThat(roundTrip(java.util.Arrays.copyOfRange(items, 33, 66))).hasSize(1);
    assertThat(roundTrip(java.util.Arrays.copyOf(items, 33))).hasSize(34);
    for (int i = 0; i < 2000; i++) {
      final byte[] pre = new byte[r.nextInt(80)];
      r.nextBytes(pre);
      final byte[] v = new byte[pre.length + 66];
      System.arraycopy(pre, 0, v, 0, pre.length);
      System.arraycopy(items, 0, v, pre.length, 66);
      if (r.nextBoolean()) {
        v[pre.length + 1 + r.nextInt(65)] ^= 1; // one item no longer matches
      }
      roundTrip(v);
    }
  }

  /** RLP of a branch node with the given children (null for empty) and an empty value. */
  private static byte[] branch(final byte[][] kids) {
    final java.io.ByteArrayOutputStream p = new java.io.ByteArrayOutputStream();
    for (final byte[] k : kids) {
      if (k == null) {
        p.write(0x80);
      } else {
        p.write(0xa0);
        p.writeBytes(k);
      }
    }
    p.write(0x80);
    final byte[] body = p.toByteArray();
    final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
    if (body.length <= 55) {
      out.write(0xc0 + body.length);
    } else if (body.length <= 255) {
      out.write(0xf8);
      out.write(body.length);
    } else {
      out.write(0xf9);
      out.write(body.length >>> 8);
      out.write(body.length & 0xff);
    }
    out.writeBytes(body);
    return out.toByteArray();
  }

  private static byte[] trieRoundTrip(final byte[] v) {
    final byte[] e = ValueCodec.encode(ValueCodec.TRIE, v);
    assertThat(ValueCodec.decode(ValueCodec.TRIE, e)).isEqualTo(v);
    return e;
  }

  @Test
  void trieBranchNodesDropTheirItemHeaders() {
    final Random r = new Random(4);
    for (int kids = 0; kids <= 16; kids++) {
      for (int trial = 0; trial < 50; trial++) {
        final byte[][] k = new byte[16][];
        final java.util.List<Integer> slots = new java.util.ArrayList<>();
        for (int i = 0; i < 16; i++) {
          slots.add(i);
        }
        java.util.Collections.shuffle(slots, r);
        for (int i = 0; i < kids; i++) {
          k[slots.get(i)] = new byte[32];
          r.nextBytes(k[slots.get(i)]);
        }
        final byte[] node = branch(k);
        // header, a 0xa0 per child, a 0x80 per empty child and the value: 3 bytes for the bitmap
        assertThat(trieRoundTrip(node)).hasSize(3 + 32 * kids);
      }
    }
  }

  @Test
  void otherTrieValuesKeepTheirBytes() {
    final Random r = new Random(5);
    // a leaf node: [compact path, value]
    final byte[] leaf = java.util.HexFormat.of().parseHex("e3a120" + "11".repeat(32) + "05");
    assertThat(trieRoundTrip(leaf)).isEqualTo(leaf);
    // a branch with a value, or an inline child, stays as it is
    final byte[][] k = new byte[16][];
    k[3] = new byte[32];
    k[9] = new byte[32];
    final byte[] withValue = branch(k);
    withValue[withValue.length - 1] = 0x07;
    assertThat(trieRoundTrip(withValue)).isEqualTo(withValue);
    // the same branch with a long-form header where the short one fits is not canonical: kept
    final byte[] one =
        branch(
            new byte[][] {
              new byte[32],
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null,
              null
            });
    final byte[] longForm = new byte[one.length + 1];
    longForm[0] = (byte) 0xf8;
    longForm[1] = (byte) (one.length - 1);
    System.arraycopy(one, 1, longForm, 2, one.length - 1);
    assertThat(trieRoundTrip(longForm)).isEqualTo(longForm);
    // values that are not lists, e.g. the world state root hash, and empty values
    final byte[] hash = new byte[32];
    r.nextBytes(hash);
    hash[0] = 0x12;
    assertThat(trieRoundTrip(hash)).hasSize(33);
    assertThat(trieRoundTrip(new byte[0])).isEmpty();
    // anything else round trips
    for (int i = 0; i < 20_000; i++) {
      final byte[] v = new byte[r.nextInt(600)];
      r.nextBytes(v);
      trieRoundTrip(v);
    }
  }
}
