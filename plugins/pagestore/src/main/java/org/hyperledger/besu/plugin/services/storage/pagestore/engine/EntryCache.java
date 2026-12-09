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
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * The entries of the trees' pages that were read or written lately, by key: a read that finds its
 * key here reads no page. The kernel's page cache keeps whole leaves, of which a read wants one
 * entry out of dozens; this keeps the entries alone, so the same memory holds many times the keys.
 *
 * <p>It holds what the pages hold, not the commits buffered on top of them, which readers look up
 * first. The pages change when a checkpoint applies the buffered commits, which puts their entries
 * here before it publishes its roots, and when a tree is cleared or bulk merged, which empties
 * this. A reader may use it only if its state holds every commit put here so far, in its buffer or
 * its pages: its version must be at least {@link #validFrom}, which the writer raises before it
 * changes an entry. A reader checks that after it read an entry, and under the bucket's lock before
 * it adds one, so it never sees nor leaves behind an entry of a state it does not hold.
 *
 * <p>A table of buckets of a few entries each. Reads take no lock. A full bucket drops an entry not
 * read since the bucket was last full.
 */
final class EntryCache {
  /** The cached fact that a key is not in the pages. */
  static final byte[] ABSENT = new byte[0];

  private static final int WAYS = 8;
  private static final int STRIPES = 1024;
  // what an entry costs on the heap beyond its key and value: itself, two array headers, its slot
  private static final int OVERHEAD = 72;
  private static final VarHandle LONGS =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private static final class Entry {
    final int tree;
    final int tag;
    final byte[] key;
    final byte[] val;
    // read since its bucket was last full; racy on purpose
    byte used;

    Entry(final int tree, final int tag, final byte[] key, final byte[] val) {
      this.tree = tree;
      this.tag = tag;
      this.key = key;
      this.val = val;
    }

    int bytes() {
      return OVERHEAD + key.length + val.length;
    }
  }

  private final AtomicReferenceArray<Entry> slots;
  private final int bucketMask;
  private final Object[] locks = new Object[STRIPES];
  // per stripe, whether it may hold an entry (under its lock): a clear skips the others
  private final boolean[] dirty = new boolean[STRIPES];
  private final int maxValue;
  private final LongAdder entries = new LongAdder();
  private final LongAdder bytes = new LongAdder();
  private final LongAdder evicted = new LongAdder();
  // the version a reader's state must have at least to read or add entries
  private volatile long validFrom;

  /**
   * @param budgetBytes the heap to use, about: sized for entries of entryBytes each
   * @param entryBytes the size expected of a key and its value together
   * @param maxValue values longer than this are not kept
   */
  EntryCache(final long budgetBytes, final int entryBytes, final int maxValue) {
    final long wanted = Math.max(WAYS, budgetBytes / (OVERHEAD + entryBytes));
    final long buckets = Long.highestOneBit(Math.min(wanted / WAYS, (1 << 30) / WAYS));
    this.slots = new AtomicReferenceArray<>((int) (buckets * WAYS));
    this.bucketMask = (int) buckets - 1;
    this.maxValue = maxValue;
    for (int i = 0; i < STRIPES; i++) {
      locks[i] = new Object();
    }
  }

  static long hash(final int tree, final byte[] key) {
    long h = 0x9E3779B97F4A7C15L * (tree + 1) ^ key.length;
    int i = 0;
    for (; i + 8 <= key.length; i += 8) {
      h = Long.rotateLeft((h ^ (long) LONGS.get(key, i)) * 0xC2B2AE3D27D4EB4FL, 31);
    }
    long tail = 0;
    for (int s = 0; i < key.length; i++, s += 8) {
      tail |= (key[i] & 0xFFL) << s;
    }
    h = (h ^ tail) * 0xC2B2AE3D27D4EB4FL;
    h ^= h >>> 33;
    h *= 0xFF51AFD7ED558CCDL;
    h ^= h >>> 33;
    h *= 0xC4CEB9FE1A85EC53L;
    h ^= h >>> 33;
    return h;
  }

  /** Whether a reader of a state with this version may use the cache right now. */
  boolean usableAt(final long version) {
    return version >= validFrom;
  }

  /**
   * The cached value of key for a reader at version: its value, {@link #ABSENT}, or null if it is
   * not here or the reader may not use the cache.
   */
  byte[] get(final int tree, final byte[] key, final long hash, final long version) {
    final int base = ((int) (hash >>> 32) & bucketMask) * WAYS;
    final int tag = (int) hash;
    for (int i = 0; i < WAYS; i++) {
      final Entry e = slots.getAcquire(base + i);
      if (e != null && e.tag == tag && e.tree == tree && Arrays.equals(e.key, key)) {
        // after the entry was read: a writer raises validFrom before it changes any
        if (version < validFrom) {
          return null;
        }
        if (e.used == 0) {
          e.used = 1;
        }
        return e.val;
      }
    }
    return null;
  }

  /** Adds what a reader at version found in the pages: a value, or null for none. */
  void add(
      final int tree, final byte[] key, final long hash, final byte[] value, final long version) {
    if (value != null && value.length > maxValue) {
      return;
    }
    final int bucket = (int) (hash >>> 32) & bucketMask;
    synchronized (locks[bucket & (STRIPES - 1)]) {
      // under the lock a writer takes to change this bucket after it raised validFrom
      if (version < validFrom) {
        return;
      }
      store(tree, key.clone(), hash, bucket, value == null ? ABSENT : value, false);
    }
  }

  /**
   * Before a change to the pages is published: no reader of a state older than version may use the
   * cache from here on. The writer then puts in what it changed, or clears the cache.
   */
  void raise(final long version) {
    if (version > validFrom) {
      validFrom = version;
    }
  }

  /**
   * Puts in what a writer changed in the pages (null: deleted), after {@link #raise}. With
   * onlyKnown, a key not here already is left out.
   */
  void written(final int tree, final byte[] key, final byte[] value, final boolean onlyKnown) {
    final long hash = hash(tree, key);
    final int bucket = (int) (hash >>> 32) & bucketMask;
    synchronized (locks[bucket & (STRIPES - 1)]) {
      if (value != null && value.length > maxValue) {
        remove(tree, key, hash, bucket);
      } else {
        store(tree, key, hash, bucket, value == null ? ABSENT : value, onlyKnown);
      }
    }
  }

  /** Empties the cache, after {@link #raise}. */
  void clear() {
    for (int s = 0; s < STRIPES; s++) {
      synchronized (locks[s]) {
        if (!dirty[s]) {
          continue;
        }
        dirty[s] = false;
        for (int bucket = s; bucket <= bucketMask; bucket += STRIPES) {
          for (int i = 0; i < WAYS; i++) {
            final Entry e = slots.getPlain(bucket * WAYS + i);
            if (e != null) {
              slots.setRelease(bucket * WAYS + i, null);
              entries.decrement();
              bytes.add(-e.bytes());
            }
          }
        }
      }
    }
  }

  // under the bucket's lock
  private void store(
      final int tree,
      final byte[] key,
      final long hash,
      final int bucket,
      final byte[] value,
      final boolean onlyKnown) {
    final int base = bucket * WAYS;
    final int tag = (int) hash;
    int empty = -1;
    for (int i = 0; i < WAYS; i++) {
      final Entry e = slots.getPlain(base + i);
      if (e == null) {
        if (empty < 0) {
          empty = i;
        }
      } else if (e.tag == tag && e.tree == tree && Arrays.equals(e.key, key)) {
        final Entry n = new Entry(tree, tag, e.key, value);
        n.used = e.used;
        slots.setRelease(base + i, n);
        bytes.add(n.bytes() - e.bytes());
        return;
      }
    }
    if (onlyKnown) {
      return;
    }
    final Entry n = new Entry(tree, tag, key, value);
    dirty[bucket & (STRIPES - 1)] = true;
    if (empty < 0) {
      // the first not read since the bucket was last full; the others get another round
      final int from = (int) (hash >>> 20) & (WAYS - 1);
      int victim = -1;
      for (int k = 0; k < WAYS && victim < 0; k++) {
        final int i = (from + k) & (WAYS - 1);
        final Entry e = slots.getPlain(base + i);
        if (e.used == 0) {
          victim = i;
        } else {
          e.used = 0;
        }
      }
      if (victim < 0) {
        victim = from;
      }
      bytes.add(-slots.getPlain(base + victim).bytes());
      entries.decrement();
      evicted.increment();
      empty = victim;
    }
    slots.setRelease(base + empty, n);
    entries.increment();
    bytes.add(n.bytes());
  }

  // under the bucket's lock
  private void remove(final int tree, final byte[] key, final long hash, final int bucket) {
    final int base = bucket * WAYS;
    final int tag = (int) hash;
    for (int i = 0; i < WAYS; i++) {
      final Entry e = slots.getPlain(base + i);
      if (e != null && e.tag == tag && e.tree == tree && Arrays.equals(e.key, key)) {
        slots.setRelease(base + i, null);
        entries.decrement();
        bytes.add(-e.bytes());
        return;
      }
    }
  }

  long entries() {
    return entries.sum();
  }

  /** The heap the entries take, about. */
  long bytes() {
    return bytes.sum() + (long) slots.length() * 4;
  }

  long capacity() {
    return slots.length();
  }

  long evictedThenReset() {
    return evicted.sumThenReset();
  }
}
