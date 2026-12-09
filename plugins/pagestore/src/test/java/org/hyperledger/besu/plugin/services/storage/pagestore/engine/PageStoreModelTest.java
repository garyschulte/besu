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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PageStoreModelTest {

  @TempDir Path dir;

  private static final class Key implements Comparable<Key> {
    final byte[] b;

    Key(final byte[] b) {
      this.b = b;
    }

    @Override
    public int compareTo(final Key o) {
      return Arrays.compareUnsigned(b, o.b);
    }

    @Override
    public boolean equals(final Object o) {
      return o instanceof Key k && Arrays.equals(b, k.b);
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(b);
    }
  }

  private static final List<byte[]> TREES = List.of(new byte[] {1}, new byte[] {2}, new byte[] {3});

  private PageStore open(final int pageSize) {
    // tree 2 is compressed and tree 1 uses the trie-node codec: the model test covers both. Tree
    // 2 keeps its large values in the blob log, the others in overflow pages.
    return open(pageSize, List.of(TREES.get(2)));
  }

  private PageStore open(final int pageSize, final List<byte[]> blobTrees) {
    return PageStore.open(
        dir,
        new PageStore.Config(pageSize, false, 1L << 20, 60_000),
        TREES,
        List.of(TREES.get(2)),
        List.of(TREES.get(1)),
        blobTrees);
  }

  private long blobFileBytes() throws java.io.IOException {
    try (var s = java.nio.file.Files.list(dir)) {
      return s.filter(
              p -> {
                final String n = p.getFileName().toString();
                return n.startsWith("data.blobs.") && !n.startsWith("data.blobs.meta");
              })
          .mapToLong(p -> p.toFile().length())
          .sum();
    }
  }

  @Test
  void largeValuesOfABlobTreeGoToTheBlobLogAndGiveTheirFilesBackAsTheyAgeOut() throws Exception {
    // (the tests run with blob files of 1 MB, see build.gradle)
    PageStore store = open(4096);
    final Random r = new Random(11);
    final TreeMap<Key, byte[]> model = new TreeMap<>();
    final long pagesBefore = store.pageCount();
    // like trie logs: one large value a block, the oldest dropped once 20 are kept
    for (int block = 0; block < 200; block++) {
      final Batch b = new Batch(TREES.size());
      final byte[] k = new byte[] {(byte) (block >> 8), (byte) block};
      final byte[] v = new byte[60_000 + r.nextInt(60_000)];
      r.nextBytes(v);
      b.put(2, k, v);
      model.put(new Key(k), v);
      if (block >= 20) {
        final byte[] old = new byte[] {(byte) ((block - 20) >> 8), (byte) (block - 20)};
        b.delete(2, old);
        model.remove(new Key(old));
      }
      store.commit(b);
      if (block % 3 == 0) {
        store.checkpointSync();
      }
      if (block == 100) {
        // a crash: the values appended since the last checkpoint come back from the WAL
        simulateCrash(store);
        store = open(4096);
        verifyTree(store, 2, model);
      }
    }
    for (int i = 0; i < 4; i++) {
      store.checkpointSync();
    }
    verifyTree(store, 2, model);
    final long live = model.values().stream().mapToLong(v -> v.length).sum();
    // (the tree's codec adds a byte to each value it cannot compress)
    assertThat(store.blobBytes()).isBetween(live, live + model.size());
    // the page file holds the keys only: the 200 values, of 22 pages on average, never went in
    assertThat(store.pageCount() - pagesBefore).isLessThan(1000);
    // files whose values all aged out are gone: about 2 MB in use, in files of 1 MB
    assertThat(store.blobFiles()).isLessThanOrEqualTo(5);
    assertThat(blobFileBytes()).isLessThan(6L << 20);
    store.close();
    store = open(4096);
    verifyTree(store, 2, model);
    assertThat(store.blobBytes()).isBetween(live, live + model.size());
    store.close();
  }

  @Test
  void aTreeHoldsLargeValuesOfBothKindsAfterBlobsAreTurnedOn() throws Exception {
    PageStore store = open(4096, List.of());
    final Random r = new Random(12);
    final TreeMap<Key, byte[]> model = new TreeMap<>();
    for (int round = 0; round < 6; round++) {
      if (round == 3) {
        store.close();
        store = open(4096);
      }
      final Batch b = new Batch(TREES.size());
      for (int i = 0; i < 300; i++) {
        final byte[] k = new byte[8];
        r.nextBytes(k);
        k[0] = (byte) (i % 50); // rewrites and deletes of earlier keys too
        k[1] = 0;
        final byte[] key = Arrays.copyOf(k, 2);
        if (i % 7 == 0) {
          b.delete(2, key);
          model.remove(new Key(key));
        } else {
          final byte[] v = new byte[i % 3 == 0 ? 20 : 5000 + r.nextInt(20000)];
          r.nextBytes(v);
          b.put(2, key, v);
          model.put(new Key(key), v);
        }
      }
      store.commit(b);
      store.checkpointSync();
      verifyTree(store, 2, model);
    }
    assertThat(store.blobBytes()).isPositive();
    store.close();
    store = open(4096, List.of());
    verifyTree(store, 2, model);
    store.close();
  }

  private static byte[] randomKey(final Random r) {
    // mix of short shared-prefix keys, hash-like keys and long keys (two-byte cell lengths)
    final int kind = r.nextInt(5);
    if (kind == 4) {
      final byte[] k = new byte[100 + r.nextInt(Pages.MAX_KEY - 99)];
      r.nextBytes(k);
      Arrays.fill(k, 0, 90, (byte) r.nextInt(2));
      return k;
    }
    if (kind == 0) {
      final byte[] k = new byte[1 + r.nextInt(6)];
      for (int i = 0; i < k.length; i++) {
        k[i] = (byte) r.nextInt(4);
      }
      return k;
    }
    final byte[] k = new byte[kind == 1 ? 32 : 64];
    r.nextBytes(k);
    if (kind == 3) {
      // storage-like: few account prefixes
      Arrays.fill(k, 0, 32, (byte) r.nextInt(3));
    }
    return k;
  }

  private static byte[] randomValue(final Random r) {
    final int kind = r.nextInt(20);
    final int len =
        kind == 0
            ? 3000 + r.nextInt(40000)
            : kind == 1 ? 0 : kind == 2 ? 100 + r.nextInt(2500) : r.nextInt(120);
    final byte[] v = new byte[len];
    r.nextBytes(v);
    return v;
  }

  @SuppressWarnings("unchecked")
  @Test
  void randomizedAgainstModel() {
    for (final int pageSize : new int[] {4096, 16384}) {
      final Random r = new Random(42 + pageSize);
      final NavigableMap<Key, byte[]>[] model = new NavigableMap[TREES.size()];
      for (int t = 0; t < model.length; t++) {
        model[t] = new TreeMap<>();
      }
      final List<byte[]> known = new ArrayList<>();
      PageStore store = open(pageSize);
      for (int round = 0; round < 300; round++) {
        final Batch b = new Batch(TREES.size());
        final int ops = r.nextInt(10) == 0 ? 3000 : 1 + r.nextInt(200);
        for (int i = 0; i < ops; i++) {
          final int t = r.nextInt(TREES.size());
          final byte[] k =
              !known.isEmpty() && r.nextBoolean()
                  ? known.get(r.nextInt(known.size()))
                  : randomKey(r);
          if (r.nextInt(4) == 0) {
            b.delete(t, k);
            model[t].remove(new Key(k));
          } else {
            final byte[] v = randomValue(r);
            b.put(t, k, v);
            model[t].put(new Key(k), v);
            known.add(k);
          }
        }
        // a snapshot taken before the commit must not see it
        final PageStore.View before = store.view();
        store.commit(b);
        before.close();

        if (round % 37 == 0) {
          final int t = r.nextInt(TREES.size());
          store.clear(t);
          model[t].clear();
        }
        if (round % 41 == 0) {
          // bulk load into a tree, merged with its content
          final int t = r.nextInt(TREES.size());
          final TreeMap<Key, byte[]> add = new TreeMap<>();
          for (int i = 0; i < 2000; i++) {
            add.put(new Key(randomKey(r)), randomValue(r));
          }
          // in a bulk load or not; held in memory or spilled to pages, by size
          final PageStore.BulkLoad load = r.nextBoolean() ? store.startBulkLoad(t) : null;
          try (PageStore.BulkWriter w = store.bulkWriter(t)) {
            add.forEach((k, v) -> w.put(k.b, v));
            w.commit();
          }
          model[t].putAll(add);
          if (load != null) {
            // a commit after the bulk writer's over some of its keys wins
            final Batch later = new Batch(TREES.size());
            int n = 0;
            for (final Key k : add.keySet()) {
              if (n++ % 7 == 0) {
                final byte[] v = randomValue(r);
                later.put(t, k.b, v);
                model[t].put(k, v);
              }
            }
            store.commit(later);
            if (r.nextBoolean()) {
              verify(store, model, r);
            }
            load.close();
          }
        }
        if (round % 50 == 49) {
          if (r.nextBoolean()) {
            store.close();
          } else {
            simulateCrash(store);
          }
          store = open(pageSize);
        }
        if (round % 10 == 0) {
          verify(store, model, r);
        }
      }
      verify(store, model, r);
      store.close();
      // fresh directory per page size
      deleteAll(dir);
    }
  }

  /** Drops the store without a checkpoint: the WAL has to bring the commits back. */
  private static void simulateCrash(final PageStore store) {
    try {
      // a background checkpoint holds the mapping while it runs: let it finish, then drop the
      // store without the final checkpoint a close would make
      final var await = PageStore.class.getDeclaredMethod("awaitInflight");
      await.setAccessible(true);
      await.invoke(store);
      final var exec = PageStore.class.getDeclaredField("checkpointer");
      exec.setAccessible(true);
      ((java.util.concurrent.ExecutorService) exec.get(store)).shutdown();
      final var walField = PageStore.class.getDeclaredField("wal");
      walField.setAccessible(true);
      ((Wal) walField.get(store)).close();
      final var fileField = PageStore.class.getDeclaredField("file");
      fileField.setAccessible(true);
      ((PageFile) fileField.get(store)).close();
    } catch (final ReflectiveOperationException e) {
      throw new RuntimeException(e);
    }
  }

  private static void deleteAll(final Path dir) {
    final java.io.File[] files = dir.toFile().listFiles();
    if (files != null) {
      for (final java.io.File f : files) {
        f.delete();
      }
    }
  }

  private static void verify(
      final PageStore store, final NavigableMap<Key, byte[]>[] model, final Random r) {
    for (int t = 0; t < model.length; t++) {
      final NavigableMap<Key, byte[]> m = model[t];
      for (final Map.Entry<Key, byte[]> e : m.entrySet()) {
        assertThat(store.get(t, e.getKey().b)).as("tree %d", t).isEqualTo(e.getValue());
      }
      try (PageStore.View v = store.view()) {
        // full forward scan
        final KeyCursor c = v.cursor(t).first();
        for (final Map.Entry<Key, byte[]> e : m.entrySet()) {
          assertThat(c.isValid()).isTrue();
          assertThat(c.key()).isEqualTo(e.getKey().b);
          assertThat(c.value()).isEqualTo(e.getValue());
          c.next();
        }
        assertThat(c.isValid()).isFalse();
        // full backward scan
        final KeyCursor back = v.cursor(t).last();
        for (final Map.Entry<Key, byte[]> e : m.descendingMap().entrySet()) {
          assertThat(back.isValid()).isTrue();
          assertThat(back.key()).isEqualTo(e.getKey().b);
          back.prev();
        }
        assertThat(back.isValid()).isFalse();
        // nearest lookups
        for (int i = 0; i < 200; i++) {
          final byte[] probe = randomKey(r);
          final Map.Entry<Key, byte[]> ge = m.ceilingEntry(new Key(probe));
          final KeyCursor g = v.cursor(t).seekGE(probe);
          if (ge == null) {
            assertThat(g.isValid()).isFalse();
          } else {
            assertThat(g.key()).isEqualTo(ge.getKey().b);
          }
          final Map.Entry<Key, byte[]> le = m.floorEntry(new Key(probe));
          final KeyCursor l = v.cursor(t).seekLE(probe);
          if (le == null) {
            assertThat(l.isValid()).isFalse();
          } else {
            assertThat(l.key()).isEqualTo(le.getKey().b);
          }
          assertThat(store.get(t, probe)).isEqualTo(m.get(new Key(probe)));
        }
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void storageLikeKeysShareBranchPrefixes() {
    // account hash || slot hash under few accounts: separators share long prefixes, which branch
    // pages store once; splits and rewrites must keep every key reachable
    PageStore store = open(4096);
    final Random r = new Random(7);
    final byte[][] accounts = new byte[40][32];
    for (final byte[] a : accounts) {
      r.nextBytes(a);
    }
    // a few accounts that differ only in their last byte
    for (int i = 1; i < 4; i++) {
      accounts[i] = accounts[0].clone();
      accounts[i][31] = (byte) (accounts[0][31] + i);
    }
    final NavigableMap<Key, byte[]>[] model = new NavigableMap[TREES.size()];
    for (int t = 0; t < model.length; t++) {
      model[t] = new TreeMap<>();
    }
    final List<byte[]> known = new ArrayList<>();
    for (int round = 0; round < 6; round++) {
      final Batch b = new Batch(TREES.size());
      for (int i = 0; i < 35_000; i++) {
        if (!known.isEmpty() && r.nextInt(8) == 0) {
          final byte[] k = known.get(r.nextInt(known.size()));
          b.delete(0, k);
          model[0].remove(new Key(k));
          continue;
        }
        final byte[] k = new byte[64];
        System.arraycopy(accounts[r.nextInt(accounts.length)], 0, k, 0, 32);
        for (int j = 32; j < 64; j++) {
          k[j] = (byte) r.nextInt();
        }
        final byte[] v = new byte[1 + r.nextInt(32)];
        r.nextBytes(v);
        b.put(0, k, v);
        model[0].put(new Key(k), v);
        known.add(k);
      }
      store.commit(b);
      store.checkpointSync();
      if (round == 3) {
        store.close();
        store = open(4096);
      }
    }
    verify(store, model, r);
    try (PageStore.View v = store.view()) {
      for (int i = 0; i < 5000; i++) {
        final byte[] a = accounts[r.nextInt(accounts.length)];
        final byte[] probe;
        switch (r.nextInt(4)) {
          case 0 -> probe = a.clone();
          case 1 -> probe = Arrays.copyOf(a, 32 + 1 + r.nextInt(32));
          case 2 -> {
            final Key near = model[0].ceilingKey(new Key(Arrays.copyOf(a, 40)));
            probe = near == null ? a.clone() : near.b.clone();
            probe[63] ^= 1;
          }
          default -> {
            probe = Arrays.copyOf(a, 64);
            for (int j = 32; j < 64; j++) {
              probe[j] = (byte) r.nextInt();
            }
          }
        }
        assertThat(store.get(0, probe)).isEqualTo(model[0].get(new Key(probe)));
        final Map.Entry<Key, byte[]> ge = model[0].ceilingEntry(new Key(probe));
        final KeyCursor g = v.cursor(0).seekGE(probe);
        if (ge == null) {
          assertThat(g.isValid()).isFalse();
        } else {
          assertThat(g.key()).isEqualTo(ge.getKey().b);
        }
        final Map.Entry<Key, byte[]> le = model[0].floorEntry(new Key(probe));
        final KeyCursor l = v.cursor(0).seekLE(probe);
        if (le == null) {
          assertThat(l.isValid()).isFalse();
        } else {
          assertThat(l.key()).isEqualTo(le.getKey().b);
        }
      }
    }
    // separators stored without the prefix a page shares: more children than 4 KB of full
    // 34-byte separators hold (80), less than ideal where a page spans two accounts
    final String stats = store.analyze();
    final java.util.regex.Matcher m =
        java.util.regex.Pattern.compile("leaves=([\\d,]+).*branches=([\\d,]+)").matcher(stats);
    assertThat(m.find()).as(stats).isTrue();
    final long leaves = Long.parseLong(m.group(1).replace(",", ""));
    final long branches = Long.parseLong(m.group(2).replace(",", ""));
    assertThat(leaves).as(stats).isGreaterThan(1000);
    assertThat(branches * 50).as(stats).isLessThan(leaves);
    // the walk that keeps branches in memory reaches each of them, and no leaf
    assertThat(store.touchBranches(0)).isEqualTo(branches);
    store.close();
  }

  @Test
  void snapshotIsolation() {
    final PageStore store = open(4096);
    final Batch b = new Batch(TREES.size());
    for (int i = 0; i < 5000; i++) {
      b.put(0, ("k" + i).getBytes(), ("v" + i).getBytes());
    }
    store.commit(b);
    final PageStore.View snap = store.view();
    for (int round = 0; round < 20; round++) {
      final Batch u = new Batch(TREES.size());
      for (int i = 0; i < 5000; i++) {
        if (i % 3 == 0) {
          u.delete(0, ("k" + i).getBytes());
        } else {
          u.put(0, ("k" + i).getBytes(), ("x" + round + "-" + i).getBytes());
        }
      }
      store.commit(u);
      store.checkpointSync();
    }
    for (int i = 0; i < 5000; i++) {
      assertThat(snap.get(0, ("k" + i).getBytes())).isEqualTo(("v" + i).getBytes());
    }
    snap.close();
    assertThat(store.get(0, "k1".getBytes())).isEqualTo("x19-1".getBytes());
    assertThat(store.get(0, "k3".getBytes())).isNull();
    store.close();
  }

  @Test
  void cursorOverBufferAndPagesWalksBothWays() {
    final PageStore store = open(4096);
    final Random r = new Random(7);
    final TreeMap<Key, byte[]> model = new TreeMap<>();
    // some of it in the pages, the rest buffered in several runs, deletes among them
    for (int round = 0; round < 40; round++) {
      final Batch b = new Batch(TREES.size());
      for (int i = 0; i < 50; i++) {
        final byte[] k = new byte[] {(byte) r.nextInt(16), (byte) r.nextInt(16)};
        if (r.nextInt(3) == 0) {
          b.delete(2, k);
          model.remove(new Key(k));
        } else {
          final byte[] v = randomValue(r);
          b.put(2, k, v);
          model.put(new Key(k), v);
        }
      }
      store.commit(b);
      if (round == 20) {
        store.checkpointSync();
      }
    }
    try (PageStore.View v = store.view()) {
      for (int walk = 0; walk < 200; walk++) {
        final byte[] probe = new byte[] {(byte) r.nextInt(16), (byte) r.nextInt(16)};
        final boolean up = r.nextBoolean();
        final KeyCursor c = up ? v.cursor(2).seekGE(probe) : v.cursor(2).seekLE(probe);
        Map.Entry<Key, byte[]> expected =
            up ? model.ceilingEntry(new Key(probe)) : model.floorEntry(new Key(probe));
        for (int step = 0; step < 30; step++) {
          if (expected == null) {
            assertThat(c.isValid()).isFalse();
            break;
          }
          assertThat(c.isValid()).isTrue();
          assertThat(c.key()).isEqualTo(expected.getKey().b);
          assertThat(c.value()).isEqualTo(expected.getValue());
          if (r.nextBoolean()) {
            c.next();
            expected = model.higherEntry(expected.getKey());
          } else {
            c.prev();
            expected = model.lowerEntry(expected.getKey());
          }
        }
      }
    }
    store.close();
  }

  @Test
  void readersSeeWholeCommitsWhileCheckpointsApplyThem() throws Exception {
    final PageStore store = open(4096);
    final int keys = 2000;
    final java.util.concurrent.atomic.AtomicBoolean stop =
        new java.util.concurrent.atomic.AtomicBoolean();
    final java.util.concurrent.atomic.AtomicReference<Throwable> failure =
        new java.util.concurrent.atomic.AtomicReference<>();
    final Thread[] readers = new Thread[4];
    for (int t = 0; t < readers.length; t++) {
      readers[t] =
          new Thread(
              () -> {
                final Random r = new Random(Thread.currentThread().threadId());
                try {
                  while (!stop.get()) {
                    // every commit rewrites every key with its round: a view holds one round
                    try (PageStore.View v = store.view()) {
                      final byte[] first = v.get(0, key(0));
                      for (int i = 0; i < 50; i++) {
                        assertThat(v.get(0, key(r.nextInt(keys)))).isEqualTo(first);
                      }
                    }
                    // a short read sees some complete round
                    final byte[] one = store.get(0, key(r.nextInt(keys)));
                    assertThat(one == null || one.length == 4).isTrue();
                  }
                } catch (final Throwable e) {
                  failure.compareAndSet(null, e);
                }
              });
      readers[t].start();
    }
    for (int round = 0; round < 300; round++) {
      final Batch b = new Batch(TREES.size());
      final byte[] v = java.nio.ByteBuffer.allocate(4).putInt(round).array();
      for (int i = 0; i < keys; i++) {
        b.put(0, key(i), v);
      }
      store.commit(b);
    }
    stop.set(true);
    for (final Thread t : readers) {
      t.join();
    }
    assertThat(failure.get()).isNull();
    store.checkpointSync();
    for (int i = 0; i < keys; i++) {
      assertThat(store.get(0, key(i)))
          .isEqualTo(java.nio.ByteBuffer.allocate(4).putInt(299).array());
    }
    store.close();
  }

  private static byte[] key(final int i) {
    return ("key-" + i).getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  }

  @Test
  void concurrentCommitsAllLand() throws Exception {
    final PageStore store = open(4096);
    final int threads = 8;
    final int perThread = 300;
    final java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
    final List<Thread> ts = new ArrayList<>();
    final List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
    for (int t = 0; t < threads; t++) {
      final int ti = t;
      final Thread th =
          new Thread(
              () -> {
                try {
                  go.await();
                  for (int i = 0; i < perThread; i++) {
                    final Batch b = new Batch(TREES.size());
                    // each thread rewrites its own key: the last value must win
                    b.put(0, ("t" + ti).getBytes(), ("v" + i).getBytes());
                    b.put(1, ("t" + ti + "-" + i).getBytes(), new byte[] {(byte) i});
                    store.commit(b);
                  }
                } catch (final Throwable e) {
                  errors.add(e);
                }
              });
      th.start();
      ts.add(th);
    }
    go.countDown();
    for (final Thread th : ts) {
      th.join();
    }
    assertThat(errors).isEmpty();
    for (int t = 0; t < threads; t++) {
      assertThat(store.get(0, ("t" + t).getBytes())).isEqualTo(("v" + (perThread - 1)).getBytes());
      for (int i = 0; i < perThread; i++) {
        assertThat(store.get(1, ("t" + t + "-" + i).getBytes())).isEqualTo(new byte[] {(byte) i});
      }
    }
    store.close();
    // and it all survives a reopen
    final PageStore again = open(4096);
    assertThat(again.get(0, "t3".getBytes())).isEqualTo(("v" + (perThread - 1)).getBytes());
    again.close();
  }

  @Test
  void interruptedCommitterDoesNotBreakTheStore() throws Exception {
    final PageStore store = open(4096);
    final Thread t =
        new Thread(
            () -> {
              Thread.currentThread().interrupt();
              for (int i = 0; i < 50; i++) {
                final Batch b = new Batch(TREES.size());
                b.put(0, ("k" + i).getBytes(), new byte[100]);
                store.commit(b);
              }
              store.checkpointSync();
            });
    final List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
    t.setUncaughtExceptionHandler((th, e) -> errors.add(e));
    t.start();
    t.join();
    assertThat(errors).isEmpty();
    // another thread keeps committing after the interrupted one
    final Batch b = new Batch(TREES.size());
    b.put(0, "after".getBytes(), "ok".getBytes());
    store.commit(b);
    store.close();
    final PageStore again = open(4096);
    assertThat(again.get(0, "k49".getBytes())).hasSize(100);
    assertThat(again.get(0, "after".getBytes())).isEqualTo("ok".getBytes());
    again.close();
  }

  @Test
  void bulkLoadKeepsCommitOrderAndIsDurableWhenClosed() throws Exception {
    PageStore store = open(4096);
    final Random r = new Random(5);
    final TreeMap<Key, byte[]> model = new TreeMap<>();
    // older commits, some of whose keys the bulk writers overwrite
    final List<byte[]> older = new ArrayList<>();
    final Batch b = new Batch(TREES.size());
    for (int i = 0; i < 5000; i++) {
      final byte[] k = key(i * 2);
      final byte[] v = randomValue(r);
      b.put(0, k, v);
      model.put(new Key(k), v);
      older.add(k);
    }
    store.commit(b);
    final PageStore.BulkLoad load = store.startBulkLoad(0);
    // one writer small enough to stay in memory, one that spills to pages, one rolled back
    for (final int entries : new int[] {300, 40_000}) {
      final TreeMap<Key, byte[]> add = new TreeMap<>();
      for (int i = 0; i < entries; i++) {
        final byte[] v = new byte[100];
        r.nextBytes(v);
        add.put(new Key(key(i * 3)), v);
      }
      try (PageStore.BulkWriter w = store.bulkWriter(0)) {
        add.forEach((k, v) -> w.put(k.b, v));
        w.commit();
      }
      model.putAll(add);
    }
    try (PageStore.BulkWriter w = store.bulkWriter(0)) {
      w.put(key(1), new byte[] {9});
      // dropped by close
    }
    final var held = PageStore.class.getDeclaredField("bulkHeld");
    held.setAccessible(true);
    assertThat(((java.util.concurrent.atomic.AtomicLong) held.get(store)).get()).isZero();
    // a later commit over some of the bulk keys wins
    final Batch later = new Batch(TREES.size());
    for (int i = 0; i < 40_000; i += 11) {
      final byte[] v = {(byte) i};
      later.put(0, key(i * 3), v);
      model.put(new Key(key(i * 3)), v);
    }
    store.commit(later);
    assertThat(store.get(0, key(1))).isNull();
    load.close();
    // durable: a crash right after the load loses nothing
    simulateCrash(store);
    store = open(4096);
    try (PageStore.View v = store.view()) {
      final KeyCursor c = v.cursor(0).first();
      for (final Map.Entry<Key, byte[]> e : model.entrySet()) {
        assertThat(c.isValid()).isTrue();
        assertThat(c.key()).isEqualTo(e.getKey().b);
        assertThat(c.value()).isEqualTo(e.getValue());
        c.next();
      }
      assertThat(c.isValid()).isFalse();
    }
    store.close();
  }

  @Test
  void bulkTreesGoIntoTheirGapsAsTheyAre() throws Exception {
    for (final int pageSize : new int[] {4096, 16384}) {
      PageStore store = open(pageSize);
      final Random r = new Random(11 + pageSize);
      final TreeMap<Key, byte[]> model = new TreeMap<>();
      // keys 1000 apart, with gaps for the bulk writers, some across leaf boundaries; a gap
      // crosses a digit, so a separator between two leaves can lie inside a bulk tree's range
      final int regions = 400;
      final Batch base = new Batch(TREES.size());
      for (int i = 0; i < regions; i++) {
        final byte[] v = randomValue(r);
        base.put(0, gkey(i * 1000 + 500), v);
        model.put(new Key(gkey(i * 1000 + 500)), v);
      }
      store.commit(base);
      store.checkpointSync();
      final PageStore.BulkLoad load = store.startBulkLoad(0);
      final List<Integer> gaps = new ArrayList<>();
      for (int i = 0; i < regions - 1; i++) {
        gaps.add(i);
      }
      java.util.Collections.shuffle(gaps, r);
      for (int n = 0; n < gaps.size(); n++) {
        final int gap = gaps.get(n);
        // most fill part of their gap; some spill over into the next region's key, or into a
        // gap filled before: those are merged instead
        final boolean overlap = r.nextInt(10) == 0;
        final int from = gap * 1000 + 501 + r.nextInt(100);
        final int count = overlap ? 1200 : 300 + r.nextInt(500);
        final int to = Math.min(from + count, (regions - 1) * 1000 + 1499);
        try (PageStore.BulkWriter w = store.bulkWriter(0)) {
          for (int k = from; k < to; k++) {
            final byte[] v = new byte[100 + r.nextInt(200)];
            r.nextBytes(v);
            w.put(gkey(k), v);
            model.put(new Key(gkey(k)), v);
          }
          w.commit();
        }
        if (n % 9 == 0) {
          // newer commits over and around a graft not in the pages yet
          final Batch later = new Batch(TREES.size());
          for (int k = from; k < to; k += 37) {
            if (r.nextBoolean()) {
              later.delete(0, gkey(k));
              model.remove(new Key(gkey(k)));
            } else {
              final byte[] v = randomValue(r);
              later.put(0, gkey(k), v);
              model.put(new Key(gkey(k)), v);
            }
          }
          store.commit(later);
        }
        if (n % 60 == 0) {
          verifyTree(store, model);
        }
        if (n % 50 == 49) {
          store.checkpointSync();
        }
      }
      verifyTree(store, model);
      load.close();
      verifyTree(store, model);
      final long[] counts = store.graftCounts();
      assertThat(counts[0]).as("grafted").isGreaterThan(300);
      assertThat(counts[2]).as("refused").isGreaterThan(0);
      // the grafts are durable once the load is closed
      simulateCrash(store);
      store = open(pageSize);
      verifyTree(store, model);
      store.close();
      deleteAll(dir);
    }
  }

  // fixed width: numeric order is key order
  private static byte[] gkey(final int i) {
    return String.format("g%09d", i).getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  }

  private static void verifyTree(final PageStore store, final TreeMap<Key, byte[]> model) {
    for (final Map.Entry<Key, byte[]> e : model.entrySet()) {
      assertThat(store.get(0, e.getKey().b)).isEqualTo(e.getValue());
    }
    try (PageStore.View v = store.view()) {
      final KeyCursor c = v.cursor(0).first();
      for (final Map.Entry<Key, byte[]> e : model.entrySet()) {
        assertThat(c.isValid()).isTrue();
        assertThat(c.key()).isEqualTo(e.getKey().b);
        assertThat(c.value()).isEqualTo(e.getValue());
        c.next();
      }
      assertThat(c.isValid()).isFalse();
      final KeyCursor back = v.cursor(0).last();
      for (final Key k : model.descendingKeySet()) {
        assertThat(back.isValid()).isTrue();
        assertThat(back.key()).isEqualTo(k.b);
        back.prev();
      }
      assertThat(back.isValid()).isFalse();
      // nearest lookups in and around every region
      for (int i = 0; i < 400 * 1000; i += 397) {
        final Map.Entry<Key, byte[]> ge = model.ceilingEntry(new Key(gkey(i)));
        final KeyCursor g = v.cursor(0).seekGE(gkey(i));
        if (ge == null) {
          assertThat(g.isValid()).isFalse();
        } else {
          assertThat(g.key()).isEqualTo(ge.getKey().b);
        }
        final Map.Entry<Key, byte[]> le = model.floorEntry(new Key(gkey(i)));
        final KeyCursor l = v.cursor(0).seekLE(gkey(i));
        if (le == null) {
          assertThat(l.isValid()).isFalse();
        } else {
          assertThat(l.key()).isEqualTo(le.getKey().b);
        }
      }
    }
  }

  @Test
  void commitsToABulkLoadedTreeAreDurableAtCheckpoints() throws Exception {
    PageStore store = open(4096);
    final Batch first = new Batch(TREES.size());
    first.put(0, key(1), new byte[] {1});
    first.put(1, key(1), new byte[] {1});
    store.commit(first);
    store.checkpointSync();
    final PageStore.BulkLoad load = store.startBulkLoad(0);
    // logged for tree 1 only
    final Batch second = new Batch(TREES.size());
    second.put(0, key(2), new byte[] {2});
    second.put(1, key(2), new byte[] {2});
    store.commit(second);
    assertThat(store.get(0, key(2))).isEqualTo(new byte[] {2});
    simulateCrash(store);
    store = open(4096);
    // the crash lost the bulk-loaded tree's part of the commit, not the rest of it
    assertThat(store.get(0, key(1))).isEqualTo(new byte[] {1});
    assertThat(store.get(0, key(2))).isNull();
    assertThat(store.get(1, key(2))).isEqualTo(new byte[] {2});
    // once the load is over, a commit to it is durable again
    final PageStore.BulkLoad again = store.startBulkLoad(0);
    final Batch third = new Batch(TREES.size());
    third.put(0, key(3), new byte[] {3});
    store.commit(third);
    again.close();
    final Batch fourth = new Batch(TREES.size());
    fourth.put(0, key(4), new byte[] {4});
    store.commit(fourth);
    simulateCrash(store);
    store = open(4096);
    assertThat(store.get(0, key(3))).isEqualTo(new byte[] {3});
    assertThat(store.get(0, key(4))).isEqualTo(new byte[] {4});
    store.close();
    // the first load was on the store that crashed: nothing to end
    assertThat(load).isNotNull();
  }

  @Test
  void bulkMergeOfManyChunksIntoNonEmptyTree() {
    final PageStore store = open(4096);
    final Random r = new Random(11);
    final TreeMap<Key, byte[]> model = new TreeMap<>();
    // an existing tree
    for (int round = 0; round < 10; round++) {
      final Batch b = new Batch(TREES.size());
      for (int i = 0; i < 10_000; i++) {
        final byte[] k = new byte[32];
        r.nextBytes(k);
        final byte[] v = randomValue(r);
        b.put(0, k, v);
        model.put(new Key(k), v);
      }
      store.commit(b);
    }
    // a sorted run spanning several merge chunks, interleaved with the existing keys
    final TreeMap<Key, byte[]> run = new TreeMap<>();
    for (int i = 0; i < 200_000; i++) {
      final byte[] k = new byte[32];
      r.nextBytes(k);
      run.put(new Key(k), randomValue(r));
    }
    try (PageStore.BulkWriter w = store.bulkWriter(0)) {
      run.forEach((k, v) -> w.put(k.b, v));
      w.commit();
    }
    model.putAll(run);
    try (PageStore.View v = store.view()) {
      final KeyCursor c = v.cursor(0).first();
      for (final Map.Entry<Key, byte[]> e : model.entrySet()) {
        assertThat(c.isValid()).isTrue();
        assertThat(c.key()).isEqualTo(e.getKey().b);
        assertThat(c.value()).isEqualTo(e.getValue());
        c.next();
      }
      assertThat(c.isValid()).isFalse();
    }
    // walking the whole tree to free it must find only valid pages
    store.clear(0);
    assertThat(store.get(0, model.firstKey().b)).isNull();
    store.close();
  }

  @Test
  void singleFileStoreIsSplitIntoChunkFiles() throws Exception {
    PageStore store = open(4096);
    final Random r = new Random(5);
    final Batch b = new Batch(TREES.size());
    final byte[][] keys = new byte[5000][];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = new byte[32];
      r.nextBytes(keys[i]);
      b.put(0, keys[i], keys[i]);
    }
    store.commit(b);
    store.close();
    // the earlier layout: one file, "data.pages"
    java.nio.file.Files.move(dir.resolve("data.pages.00000"), dir.resolve("data.pages"));
    store = open(4096);
    assertThat(java.nio.file.Files.exists(dir.resolve("data.pages"))).isFalse();
    assertThat(java.nio.file.Files.exists(dir.resolve("data.pages.00000"))).isTrue();
    for (final byte[] k : keys) {
      assertThat(store.get(0, k)).isEqualTo(k);
    }
    store.close();
  }

  @Test
  void spaceIsReused() {
    final PageStore store = open(4096);
    final Random r = new Random(1);
    final byte[][] keys = new byte[20000][];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = new byte[32];
      r.nextBytes(keys[i]);
    }
    long sizeAfterWarmup = 0;
    for (int round = 0; round < 60; round++) {
      final Batch b = new Batch(TREES.size());
      for (final byte[] k : keys) {
        final byte[] v = new byte[40];
        r.nextBytes(v);
        b.put(0, k, v);
      }
      store.commit(b);
      store.checkpointSync();
      if (round == 10) {
        sizeAfterWarmup = store.fileBytes();
      }
    }
    // rewriting the same keys over and over does not grow the file much
    assertThat(store.fileBytes()).isLessThan(sizeAfterWarmup * 2);
    store.close();
  }

  @Test
  void filterSizesParse() {
    assertThat(PageStore.parseCount("1200")).isEqualTo(1200);
    assertThat(PageStore.parseCount("32k")).isEqualTo(32_000);
    assertThat(PageStore.parseCount("1200M")).isEqualTo(1_200_000_000L);
    assertThat(PageStore.parseCount(" 2G ")).isEqualTo(2_000_000_000L);
  }

  @Test
  void fileShrinksByMovingPagesBelowTheFreedSpace() throws Exception {
    PageStore store = open(4096);
    final Random r = new Random(3);
    final TreeMap<Key, byte[]> model0 = new TreeMap<>();
    final TreeMap<Key, byte[]> model2 = new TreeMap<>();
    // old entries first, so that the new ones, kept, lie at the end of the file
    final List<byte[]> old = new ArrayList<>();
    for (int phase = 0; phase < 2; phase++) {
      for (int round = 0; round < 4; round++) {
        final Batch b = new Batch(TREES.size());
        for (int i = 0; i < 4000; i++) {
          final byte[] k = new byte[32];
          r.nextBytes(k);
          // some values go to overflow pages
          final byte[] v = new byte[i % 25 == 0 ? 5000 + r.nextInt(9000) : 40 + r.nextInt(60)];
          r.nextBytes(v);
          final int tree = i % 3 == 0 ? 2 : 0;
          b.put(tree, k, v);
          if (phase == 0) {
            old.add(k);
            old.add(new byte[] {(byte) tree});
          } else {
            (tree == 0 ? model0 : model2).put(new Key(k), v);
          }
        }
        store.commit(b);
        store.checkpointSync();
      }
    }
    final Batch del = new Batch(TREES.size());
    for (int i = 0; i < old.size(); i += 2) {
      del.delete(old.get(i + 1)[0], old.get(i));
    }
    store.commit(del);
    for (int i = 0; i < 3; i++) {
      store.checkpointSync();
    }
    final long before = store.pageCount();
    final long free = store.reusablePageCount();
    final long target = before - free + Math.max(64, (before - free) / 10);
    assertThat(target).isLessThan(before * 3 / 4);
    // a reader of the version before the shrink keeps its pages until it closes
    final PageStore.View pinned = store.view();
    assertThat(store.startShrink(target)).isTrue();
    int checks = 0;
    for (; checks < 400 && store.shrinkTarget() != 0; checks++) {
      final Batch b = new Batch(TREES.size());
      b.put(1, new byte[] {(byte) checks}, new byte[] {1});
      store.commit(b);
      store.checkpointSyncRelocating();
      // the free-page bitmaps the checkpoints write meanwhile do not grow the file
      assertThat(store.pageCount()).isLessThanOrEqualTo(before);
      if (checks == 20) {
        // the pages the pinned reader reaches are not cut while it is open
        assertThat(store.shrinkTarget()).isEqualTo(target);
        verifyTree(pinned, 0, model0);
        pinned.close();
      }
      store.shrinkStep();
    }
    assertThat(store.shrinkTarget()).isZero();
    assertThat(store.pageCount()).isLessThanOrEqualTo(target);
    verifyTree(store, 0, model0);
    verifyTree(store, 2, model2);
    store.close();
    store = open(4096);
    assertThat(store.pageCount()).isLessThanOrEqualTo(target);
    verifyTree(store, 0, model0);
    verifyTree(store, 2, model2);
    store.close();
  }

  private static void verifyTree(
      final PageStore store, final int tree, final TreeMap<Key, byte[]> m) {
    try (PageStore.View v = store.view()) {
      verifyTree(v, tree, m);
    }
  }

  private static void verifyTree(
      final PageStore.View v, final int tree, final TreeMap<Key, byte[]> m) {
    for (final Map.Entry<Key, byte[]> e : m.entrySet()) {
      assertThat(v.get(tree, e.getKey().b)).isEqualTo(e.getValue());
    }
    int n = 0;
    final KeyCursor c = v.cursor(tree);
    for (c.first(); c.isValid(); c.next()) {
      n++;
    }
    assertThat(n).isEqualTo(m.size());
  }

  @Test
  void aRunWithNoRoomBelowTheTargetGoesToTheBlobLog() throws Exception {
    PageStore store = open(4096);
    final Random r = new Random(21);
    final TreeMap<Key, byte[]> model = new TreeMap<>();
    // values of one overflow page each, every other one deleted again: the free pages below the
    // target are single pages, and no run of pages fits between them
    final List<byte[]> keys = new ArrayList<>();
    for (int round = 0; round < 4; round++) {
      final Batch b = new Batch(TREES.size());
      for (int i = 0; i < 1000; i++) {
        final byte[] k = new byte[] {(byte) round, (byte) (i >> 8), (byte) i};
        final byte[] v = new byte[3000];
        r.nextBytes(v);
        b.put(0, k, v);
        keys.add(k);
        model.put(new Key(k), v);
      }
      store.commit(b);
      store.checkpointSync();
    }
    final Batch del = new Batch(TREES.size());
    for (int i = 0; i < keys.size(); i += 2) {
      del.delete(0, keys.get(i));
      model.remove(new Key(keys.get(i)));
    }
    store.commit(del);
    for (int i = 0; i < 3; i++) {
      store.checkpointSync();
    }
    // large values, written last: their runs lie at the end of the file
    final Batch big = new Batch(TREES.size());
    for (int i = 0; i < 20; i++) {
      final byte[] k = new byte[] {9, (byte) i};
      final byte[] v = new byte[60_000 + r.nextInt(5000)];
      r.nextBytes(v);
      big.put(0, k, v);
      model.put(new Key(k), v);
    }
    store.commit(big);
    for (int i = 0; i < 3; i++) {
      store.checkpointSync();
    }
    assertThat(store.blobBytes()).isZero();
    final long before = store.pageCount();
    final long target = before - 20 * 15 - 200;
    assertThat(store.startShrink(target)).isTrue();
    for (int i = 0; i < 200 && store.shrinkTarget() != 0; i++) {
      store.checkpointSyncRelocating();
      store.shrinkStep();
    }
    // the file is cut although no run of 15 free pages lay below the target
    assertThat(store.shrinkTarget()).isZero();
    assertThat(store.pageCount()).isLessThanOrEqualTo(target);
    assertThat(store.blobBytes()).isPositive();
    verifyTree(store, 0, model);
    store.close();
    store = open(4096);
    verifyTree(store, 0, model);
    store.close();
  }

  @Test
  void readsAndCommitsPreemptTheShrink() throws Exception {
    final PageStore store = open(4096);
    final Random r = new Random(5);
    final List<byte[]> keep = new ArrayList<>();
    for (int phase = 0; phase < 2; phase++) {
      final Batch b = new Batch(TREES.size());
      for (int i = 0; i < 20000; i++) {
        final byte[] k = new byte[32];
        r.nextBytes(k);
        b.put(0, k, new byte[64]);
        if (phase == 1) {
          keep.add(k);
        } else if (i % 2 == 0) {
          keep.add(null);
          keep.add(k);
        }
      }
      store.commit(b);
      store.checkpointSync();
    }
    final Batch del = new Batch(TREES.size());
    for (int i = 0; i + 1 < keep.size(); i++) {
      if (keep.get(i) == null) {
        del.delete(0, keep.get(i + 1));
      }
    }
    store.commit(del);
    for (int i = 0; i < 3; i++) {
      store.checkpointSync();
    }
    final long used = store.pageCount() - store.reusablePageCount();
    assertThat(store.startShrink(used + used / 10)).isTrue();
    // a busy reader, far above the busy rate: each shrink checkpoint stops early
    final java.util.concurrent.atomic.AtomicBoolean stop =
        new java.util.concurrent.atomic.AtomicBoolean();
    final byte[] probe = keep.get(keep.size() - 1);
    final Thread reader =
        new Thread(
            () -> {
              while (!stop.get()) {
                store.get(0, probe);
              }
            });
    reader.start();
    try {
      for (int i = 0; i < 5; i++) {
        store.checkpointSyncRelocating();
      }
    } finally {
      stop.set(true);
      reader.join();
    }
    assertThat(store.relocatePreemptedCount()).isGreaterThanOrEqualTo(4);
    // idle again: the shrink goes on to the end
    for (int i = 0; i < 200 && store.shrinkTarget() != 0; i++) {
      store.checkpointSyncRelocating();
      store.shrinkStep();
    }
    assertThat(store.shrinkTarget()).isZero();
    assertThat(store.get(0, probe)).isNotNull();
    store.close();
  }
}
