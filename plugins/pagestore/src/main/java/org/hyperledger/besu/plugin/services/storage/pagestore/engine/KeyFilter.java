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

import java.util.concurrent.atomic.AtomicLongArray;

/**
 * An in-memory bloom filter of the keys of a tree: a lookup it rules out answers "absent" without
 * reading a page. Keys are only ever added (a deleted key stays a false positive).
 *
 * <p>Bits are set before the commit that adds the key is published; a reader that sees the new root
 * (a volatile read) sees the bits too. Readers of an older version may see bits of newer keys,
 * which only costs a page read.
 */
final class KeyFilter {
  private static final int HASHES = 7;
  private static final java.lang.invoke.VarHandle LONG_BE =
      java.lang.invoke.MethodHandles.byteArrayViewVarHandle(
          long[].class, java.nio.ByteOrder.BIG_ENDIAN);
  private final AtomicLongArray bits;
  private final long mask; // bit count - 1 (a power of two)

  /** A filter sized for about expectedKeys keys at roughly 1% false positives (10 bits a key). */
  KeyFilter(final long expectedKeys) {
    long n = Long.highestOneBit(Math.max(1L << 16, expectedKeys * 10 - 1)) << 1;
    n = Math.min(n, 1L << 36); // 8 GiB of bits at most
    this.bits = new AtomicLongArray((int) (n >>> 6));
    this.mask = n - 1;
  }

  long bytes() {
    return (long) bits.length() * 8;
  }

  void add(final byte[] key) {
    long h1 = hash(key, 0x9E3779B97F4A7C15L);
    final long h2 = hash(key, 0xC2B2AE3D27D4EB4FL) | 1;
    for (int i = 0; i < HASHES; i++) {
      final long b = h1 & mask;
      final int w = (int) (b >>> 6);
      final long m = 1L << b;
      // plain read first: most adds set bits that are already set
      long cur = bits.get(w);
      while ((cur & m) == 0 && !bits.compareAndSet(w, cur, cur | m)) {
        cur = bits.get(w);
      }
      h1 += h2;
    }
  }

  boolean mightContain(final byte[] key) {
    long h1 = hash(key, 0x9E3779B97F4A7C15L);
    final long h2 = hash(key, 0xC2B2AE3D27D4EB4FL) | 1;
    for (int i = 0; i < HASHES; i++) {
      final long b = h1 & mask;
      if ((bits.get((int) (b >>> 6)) & (1L << b)) == 0) {
        return false;
      }
      h1 += h2;
    }
    return true;
  }

  /** A 64-bit hash of all the key bytes (keys are often hashes, but not always). */
  private static long hash(final byte[] key, final long seed) {
    long h = seed ^ key.length;
    int i = 0;
    for (; i + 8 <= key.length; i += 8) {
      h = mix(h ^ (long) LONG_BE.get(key, i));
    }
    long tail = 0;
    for (; i < key.length; i++) {
      tail = tail << 8 | (key[i] & 0xFF);
    }
    return mix(h ^ tail ^ seed);
  }

  private static long mix(long z) {
    z = (z ^ (z >>> 33)) * 0xFF51AFD7ED558CCDL;
    z = (z ^ (z >>> 33)) * 0xC4CEB9FE1A85EC53L;
    return z ^ (z >>> 33);
  }
}
