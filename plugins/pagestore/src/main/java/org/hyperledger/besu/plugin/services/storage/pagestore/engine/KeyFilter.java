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
  private static final long MAGIC = 0x5053_4B46_0001L; // "PSKF" v1
  private final AtomicLongArray bits;
  private final long mask; // bit count - 1 (a power of two)
  // false while the keys the tree held at open are still being added: not consulted until then
  private volatile boolean ready;

  /** A filter sized for about expectedKeys keys at roughly 1% false positives (10 bits a key). */
  KeyFilter(final long expectedKeys) {
    long n = Long.highestOneBit(Math.max(1L << 16, expectedKeys * 10 - 1)) << 1;
    n = Math.min(n, 1L << 36); // 8 GiB of bits at most
    this.bits = new AtomicLongArray((int) (n >>> 6));
    this.mask = n - 1;
  }

  private KeyFilter(final AtomicLongArray bits) {
    this.bits = bits;
    this.mask = (long) bits.length() * 64 - 1;
  }

  boolean ready() {
    return ready;
  }

  void markReady() {
    ready = true;
  }

  /** Saves the filter, as of store version version, to file (replaced atomically). */
  void save(final java.nio.file.Path file, final long version) throws java.io.IOException {
    final java.nio.file.Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
    try (var out =
        new java.io.DataOutputStream(
            new java.io.BufferedOutputStream(java.nio.file.Files.newOutputStream(tmp), 1 << 20))) {
      out.writeLong(MAGIC);
      out.writeLong(version);
      out.writeLong(bits.length());
      for (int i = 0; i < bits.length(); i++) {
        out.writeLong(bits.get(i));
      }
    }
    java.nio.file.Files.move(
        tmp,
        file,
        java.nio.file.StandardCopyOption.REPLACE_EXISTING,
        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
  }

  /** The filter saved in file as of store version version, ready; or null if there is none. */
  static KeyFilter load(final java.nio.file.Path file, final long version) {
    if (!java.nio.file.Files.exists(file)) {
      return null;
    }
    try (var in =
        new java.io.DataInputStream(
            new java.io.BufferedInputStream(java.nio.file.Files.newInputStream(file), 1 << 20))) {
      if (in.readLong() != MAGIC || in.readLong() != version) {
        return null;
      }
      final long words = in.readLong();
      if (words <= 0 || words > (1L << 30) || Long.bitCount(words) != 1) {
        return null;
      }
      final AtomicLongArray a = new AtomicLongArray((int) words);
      for (int i = 0; i < words; i++) {
        a.set(i, in.readLong());
      }
      final KeyFilter f = new KeyFilter(a);
      f.ready = true;
      return f;
    } catch (final java.io.IOException e) {
      return null;
    }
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
