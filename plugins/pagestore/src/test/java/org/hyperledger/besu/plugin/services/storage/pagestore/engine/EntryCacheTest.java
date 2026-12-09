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
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EntryCacheTest {

  @TempDir Path dir;

  private static byte[] key(final int i) {
    return ("key-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8);
  }

  @Test
  void aReaderOfAnOlderStateNeitherSeesNorAddsEntries() {
    final EntryCache c = new EntryCache(1 << 20, 64, 1024);
    final byte[] k = key(1);
    final long h = EntryCache.hash(0, k);
    c.add(0, k, h, new byte[] {1}, 5);
    assertThat(c.get(0, k, h, 5)).containsExactly(1);
    assertThat(c.get(1, k, EntryCache.hash(1, k), 5)).isNull();

    // a checkpoint of the state at version 7 puts its entries in
    c.raise(7);
    c.written(0, k, new byte[] {2}, false);
    assertThat(c.get(0, k, h, 5)).isNull();
    assertThat(c.get(0, k, h, 7)).containsExactly(2);
    c.add(0, k, h, new byte[] {1}, 5);
    assertThat(c.get(0, k, h, 8)).containsExactly(2);

    // a delete is kept as the fact that the key is absent, as is a read that found nothing
    c.written(0, k, null, false);
    assertThat(c.get(0, k, h, 7)).isSameAs(EntryCache.ABSENT);
    final byte[] none = key(2);
    c.add(0, none, EntryCache.hash(0, none), null, 7);
    assertThat(c.get(0, none, EntryCache.hash(0, none), 7)).isSameAs(EntryCache.ABSENT);

    // only keys cached already, when asked so; and no value too long to keep
    final byte[] unknown = key(3);
    c.written(0, unknown, new byte[] {3}, true);
    assertThat(c.get(0, unknown, EntryCache.hash(0, unknown), 7)).isNull();
    c.written(0, k, new byte[2000], false);
    assertThat(c.get(0, k, h, 7)).isNull();

    c.raise(9);
    c.clear();
    assertThat(c.entries()).isZero();
    assertThat(c.get(0, none, EntryCache.hash(0, none), 9)).isNull();
  }

  @Test
  void aFullCacheDropsEntriesNotReadLatelyFirst() {
    final EntryCache c = new EntryCache(64 * 136, 64, 1024);
    assertThat(c.capacity()).isEqualTo(64);
    final int n = 5000;
    final byte[] hot = key(-1);
    final long hh = EntryCache.hash(0, hot);
    c.add(0, hot, hh, new byte[] {9}, 1);
    for (int i = 0; i < n; i++) {
      assertThat(c.get(0, hot, hh, 1)).containsExactly(9);
      c.add(0, key(i), EntryCache.hash(0, key(i)), new byte[] {(byte) i}, 1);
    }
    assertThat(c.entries()).isLessThanOrEqualTo(64).isGreaterThan(48);
    int found = 0;
    for (int i = 0; i < n; i++) {
      final byte[] v = c.get(0, key(i), EntryCache.hash(0, key(i)), 1);
      if (v != null) {
        assertThat(v).containsExactly((byte) i);
        found++;
      }
    }
    assertThat(found).isEqualTo((int) c.entries() - 1);
  }

  private static byte[] seqBytes(final long seq) {
    return ByteBuffer.allocate(8).putLong(seq).array();
  }

  private static long seqOf(final byte[] v) {
    return v == null ? 0 : ByteBuffer.wrap(v).getLong();
  }

  /**
   * Readers, commits and checkpoints at once: a read never returns a value older than one committed
   * before it began, a view never changes, and of a pair of keys of which every commit keeps
   * exactly one, a view sees exactly one.
   */
  @Test
  void readsThroughTheCacheAreNeverStale() throws Exception {
    final List<byte[]> trees = List.of(new byte[] {1}, new byte[] {2});
    final PageStore store =
        PageStore.open(
            dir,
            new PageStore.Config(4096, false, 1L << 20, 60_000),
            trees,
            List.of(),
            List.of(trees.get(1)),
            List.of());
    final int keys = 160;
    final int pairs = 40;
    final AtomicLongArray committed = new AtomicLongArray(keys * 2);
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicReference<Throwable> failed = new AtomicReference<>();
    final AtomicLong reads = new AtomicLong();
    final AtomicLong longViews = new AtomicLong();
    final Batch first = new Batch(2);
    for (int p = 0; p < pairs; p++) {
      first.put(0, ("pair-" + p + "-a").getBytes(java.nio.charset.StandardCharsets.UTF_8), key(p));
    }
    store.commit(first);

    final Thread writer =
        new Thread(
            () -> {
              final Random r = new Random(1);
              long seq = 0;
              final boolean[] onB = new boolean[pairs];
              try {
                while (!stop.get()) {
                  seq++;
                  final Batch b = new Batch(2);
                  final int[] changed = new int[12];
                  for (int i = 0; i < changed.length; i++) {
                    changed[i] = r.nextInt(keys * 2);
                    b.put(changed[i] / keys, key(changed[i] % keys), seqBytes(seq));
                  }
                  final int p = r.nextInt(pairs);
                  final String name = "pair-" + p + "-";
                  final byte[] from =
                      (name + (onB[p] ? "b" : "a"))
                          .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                  final byte[] to =
                      (name + (onB[p] ? "a" : "b"))
                          .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                  onB[p] = !onB[p];
                  b.delete(0, from);
                  b.put(0, to, seqBytes(seq));
                  store.commit(b);
                  for (final int c : changed) {
                    committed.set(c, seq);
                  }
                }
              } catch (final Throwable e) {
                failed.compareAndSet(null, e);
              }
            });
    final Thread checkpointer =
        new Thread(
            () -> {
              try {
                while (!stop.get()) {
                  store.checkpointSync();
                }
              } catch (final Throwable e) {
                failed.compareAndSet(null, e);
              }
            });
    final Thread[] readers = new Thread[4];
    for (int t = 0; t < readers.length; t++) {
      final int id = t;
      readers[t] =
          new Thread(
              () -> {
                final Random r = new Random(100 + id);
                try {
                  while (!stop.get() && failed.get() == null) {
                    final int k = r.nextInt(keys * 2);
                    final long before = committed.get(k);
                    if (r.nextInt(4) != 0) {
                      final long got = seqOf(store.get(k / keys, key(k % keys)));
                      if (got < before) {
                        throw new AssertionError("read " + got + ", committed before " + before);
                      }
                      if (before > 0 && !store.contains(k / keys, key(k % keys))) {
                        throw new AssertionError("a committed key is not there");
                      }
                    } else {
                      try (PageStore.View v = store.view()) {
                        final long got = seqOf(v.get(k / keys, key(k % keys)));
                        if (got < before) {
                          throw new AssertionError("view " + got + ", committed before " + before);
                        }
                        final int p = r.nextInt(pairs);
                        final byte[] a =
                            ("pair-" + p + "-a").getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        final byte[] b =
                            ("pair-" + p + "-b").getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        for (int round = 0; round < 6; round++) {
                          if ((v.get(0, a) == null) == (v.get(0, b) == null)) {
                            throw new AssertionError("a view sees both or none of a pair");
                          }
                          if (v.contains(0, a) == v.contains(0, b)) {
                            throw new AssertionError("a view has both or none of a pair");
                          }
                          if (seqOf(v.get(k / keys, key(k % keys))) != got) {
                            throw new AssertionError("a view changed");
                          }
                          Thread.yield();
                        }
                      }
                    }
                    reads.incrementAndGet();
                  }
                } catch (final Throwable e) {
                  failed.compareAndSet(null, e);
                }
              });
    }
    // views kept over several checkpoints: they read what they read at first, whatever the cache
    // took in since, and add nothing a later reader may not see
    final Thread[] viewers = new Thread[2];
    for (int t = 0; t < viewers.length; t++) {
      viewers[t] =
          new Thread(
              () -> {
                try {
                  while (!stop.get() && failed.get() == null) {
                    try (PageStore.View v = store.view()) {
                      final long[] seen = new long[keys * 2];
                      for (int k = 0; k < seen.length; k++) {
                        seen[k] = seqOf(v.get(k / keys, key(k % keys)));
                      }
                      final long until = store.completedCheckpoints() + 3;
                      while (!stop.get() && store.completedCheckpoints() < until) {
                        for (int k = 0; k < seen.length; k++) {
                          if (seqOf(v.get(k / keys, key(k % keys))) != seen[k]) {
                            throw new AssertionError("a long view changed");
                          }
                        }
                        longViews.incrementAndGet();
                      }
                    }
                  }
                } catch (final Throwable e) {
                  failed.compareAndSet(null, e);
                }
              });
    }
    writer.start();
    checkpointer.start();
    for (final Thread t : viewers) {
      t.start();
    }
    for (final Thread t : readers) {
      t.start();
    }
    Thread.sleep(4000);
    stop.set(true);
    writer.join();
    checkpointer.join();
    for (final Thread t : readers) {
      t.join();
    }
    for (final Thread t : viewers) {
      t.join();
    }
    assertThat(failed.get()).isNull();
    assertThat(reads.get()).isGreaterThan(1000);
    assertThat(longViews.get()).isGreaterThan(10);
    assertThat(store.entryCacheHits()).isGreaterThan(100);
    // and what is there in the end is what was committed last
    for (int k = 0; k < keys * 2; k++) {
      assertThat(seqOf(store.get(k / keys, key(k % keys)))).isEqualTo(committed.get(k));
    }
    store.close();
  }
}
