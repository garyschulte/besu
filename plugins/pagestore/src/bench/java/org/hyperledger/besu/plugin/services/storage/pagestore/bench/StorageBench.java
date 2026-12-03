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
package org.hyperledger.besu.plugin.services.storage.pagestore.bench;

import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_INFO_STATE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.ACCOUNT_STORAGE_STORAGE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.CODE_STORAGE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_BRANCH_STORAGE;
import static org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier.TRIE_LOG_STORAGE;

import org.hyperledger.besu.ethereum.storage.keyvalue.KeyValueSegmentIdentifier;
import org.hyperledger.besu.metrics.noop.NoOpMetricsSystem;
import org.hyperledger.besu.plugin.services.storage.DataStorageFormat;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.pagestore.PageStoreKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.PageStore;
import org.hyperledger.besu.plugin.services.storage.rocksdb.RocksDBMetricsFactory;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.RocksDBConfigurationBuilder;
import org.hyperledger.besu.plugin.services.storage.rocksdb.segmented.OptimisticRocksDBColumnarKeyValueStorage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.tuweni.bytes.Bytes;

/**
 * Head-to-head benchmark of Besu storage engines through the {@link SegmentedKeyValueStorage}
 * interface Besu uses, on a synthetic Bonsai-shaped dataset.
 *
 * <pre>
 * args: load|run|both engine=rocksdb|rocksdb-hs|pagestore dir=PATH accounts=N slots=N [threads=N]
 *       [blocks=N] [seconds=N] [pageSize=N] [workloads=a,b,c]
 * </pre>
 */
public class StorageBench {

  static final List<SegmentIdentifier> SEGMENTS =
      Arrays.stream(KeyValueSegmentIdentifier.values())
          .filter(s -> s.includeInDatabaseFormat(DataStorageFormat.BONSAI))
          .map(s -> (SegmentIdentifier) s)
          .toList();

  // ---------------------------------------------------------------- dataset model

  /** Deterministic Bonsai-like dataset: keys derived from indexes so reads can regenerate them. */
  static final class Dataset {
    final long accounts;
    final long slots;
    final int contracts;
    final long[] slotPrefix; // slotPrefix[c] = first global slot index of contract c
    final long accountTrieNodes;
    final long storageTrieNodes;
    final long codes;

    Dataset(final long accounts, final long slots) {
      this.accounts = accounts;
      this.slots = slots;
      this.contracts = (int) Math.max(1, accounts / 10);
      // power law: contract c gets weight 1/(c+1)^0.9
      final double[] w = new double[contracts];
      double sum = 0;
      for (int c = 0; c < contracts; c++) {
        w[c] = 1.0 / Math.pow(c + 1, 0.9);
        sum += w[c];
      }
      slotPrefix = new long[contracts + 1];
      long acc = 0;
      for (int c = 0; c < contracts; c++) {
        slotPrefix[c] = acc;
        acc += Math.max(1, Math.round(slots * w[c] / sum));
      }
      slotPrefix[contracts] = acc;
      this.accountTrieNodes = accounts / 2;
      this.storageTrieNodes = acc / 3;
      this.codes = Math.max(1, contracts / 5);
    }

    long totalSlots() {
      return slotPrefix[contracts];
    }

    /** Contract c is account c * 10 (spread through the account index space). */
    static long contractAccount(final int c) {
      return (long) c * 10;
    }

    int contractOfSlot(final long g) {
      int lo = 0;
      int hi = contracts - 1;
      while (lo < hi) {
        final int mid = (lo + hi + 1) >>> 1;
        if (slotPrefix[mid] <= g) {
          lo = mid;
        } else {
          hi = mid - 1;
        }
      }
      return lo;
    }
  }

  static long mix(long z) {
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
    return z ^ (z >>> 31);
  }

  static void fillHash(final byte[] out, final int off, final long seed) {
    long s = seed;
    for (int i = 0; i < 32; i += 8) {
      s = mix(s + 0x9E3779B97F4A7C15L);
      for (int b = 0; b < 8; b++) {
        out[off + i + b] = (byte) (s >>> (56 - 8 * b));
      }
    }
  }

  static byte[] accountKey(final long a) {
    final byte[] k = new byte[32];
    fillHash(k, 0, a * 3 + 1);
    return k;
  }

  static byte[] slotKey(final long account, final long slot) {
    final byte[] k = new byte[64];
    fillHash(k, 0, account * 3 + 1);
    fillHash(k, 32, mix(account) ^ (slot * 7 + 5));
    return k;
  }

  static byte[] missingSlotKey(final long account, final long n) {
    final byte[] k = new byte[64];
    fillHash(k, 0, account * 3 + 1);
    fillHash(k, 32, ~(mix(account) ^ (n * 13 + 11)));
    return k;
  }

  static byte[] value(final SplittableRandom r, final int min, final int max) {
    final byte[] v = new byte[min + r.nextInt(max - min + 1)];
    r.nextBytes(v);
    return v;
  }

  static byte[] accountValue(final SplittableRandom r) {
    // RLP of nonce, balance, storage root, code hash: ~70-80 bytes
    return value(r, 70, 80);
  }

  static byte[] slotValue(final SplittableRandom r) {
    // RLP of a trimmed 32-byte word: mostly short
    return r.nextInt(3) == 0 ? value(r, 30, 33) : value(r, 1, 12);
  }

  static byte[] accountTrieNodeKey(final long n) {
    // nibble path of depth 5..8
    final long h = mix(n * 31 + 7);
    final int depth = 5 + (int) ((h >>> 60) & 3);
    final byte[] k = new byte[depth];
    for (int i = 0; i < depth; i++) {
      k[i] = (byte) ((h >>> (4 * i)) & 0xF);
    }
    return k;
  }

  static byte[] storageTrieNodeKey(final long account, final long n) {
    final long h = mix(account * 1_000_003 + n * 31 + 7);
    final int depth = 1 + (int) ((h >>> 59) & 7);
    final byte[] k = new byte[32 + depth];
    fillHash(k, 0, account * 3 + 1);
    for (int i = 0; i < depth; i++) {
      k[32 + i] = (byte) ((h >>> (4 * i)) & 0xF);
    }
    return k;
  }

  static byte[] codeKey(final long n) {
    final byte[] k = new byte[32];
    fillHash(k, 0, ~n * 17);
    return k;
  }

  // ---------------------------------------------------------------- engines

  static SnappableKeyValueStorage openEngine(
      final String engine, final Path dir, final Map<String, String> opts) throws IOException {
    Files.createDirectories(dir);
    return switch (engine) {
      case "rocksdb", "rocksdb-hs" ->
          new OptimisticRocksDBColumnarKeyValueStorage(
              new RocksDBConfigurationBuilder()
                  .databaseDir(dir)
                  .isHighSpec(engine.equals("rocksdb-hs"))
                  .build(),
              SEGMENTS,
              List.of(),
              new NoOpMetricsSystem(),
              RocksDBMetricsFactory.PUBLIC_ROCKS_DB_METRICS);
      case "pagestore" ->
          new PageStoreKeyValueStorage(
              dir,
              new PageStore.Config(
                  Integer.parseInt(opts.getOrDefault("pageSize", "8192")),
                  false,
                  Long.parseLong(opts.getOrDefault("checkpointMB", "256")) << 20,
                  30_000),
              SEGMENTS);
      default -> throw new IllegalArgumentException("unknown engine " + engine);
    };
  }

  // ---------------------------------------------------------------- load

  static void load(final SegmentedKeyValueStorage db, final Dataset d) {
    final long t0 = System.nanoTime();
    final int batch = 50_000;
    final SplittableRandom r = new SplittableRandom(1);
    SegmentedKeyValueStorageTransaction tx = db.startTransaction();
    int inTx = 0;
    long written = 0;
    // accounts
    for (long a = 0; a < d.accounts; a++) {
      tx.put(ACCOUNT_INFO_STATE, accountKey(a), accountValue(r));
      if (++inTx == batch) {
        tx.commit();
        tx = db.startTransaction();
        written += inTx;
        inTx = 0;
      }
    }
    progress("accounts", d.accounts, t0);
    // storage
    for (int c = 0; c < d.contracts; c++) {
      final long acct = Dataset.contractAccount(c);
      final long n = d.slotPrefix[c + 1] - d.slotPrefix[c];
      for (long s = 0; s < n; s++) {
        tx.put(ACCOUNT_STORAGE_STORAGE, slotKey(acct, s), slotValue(r));
        if (++inTx == batch) {
          tx.commit();
          tx = db.startTransaction();
          written += inTx;
          inTx = 0;
        }
      }
    }
    progress("slots", d.totalSlots(), t0);
    for (long n = 0; n < d.accountTrieNodes; n++) {
      tx.put(TRIE_BRANCH_STORAGE, accountTrieNodeKey(n), value(r, 100, 532));
      if (++inTx == batch) {
        tx.commit();
        tx = db.startTransaction();
        written += inTx;
        inTx = 0;
      }
    }
    for (long n = 0; n < d.storageTrieNodes; n++) {
      final int c = d.contractOfSlot(r.nextLong(d.totalSlots()));
      tx.put(
          TRIE_BRANCH_STORAGE,
          storageTrieNodeKey(Dataset.contractAccount(c), n),
          value(r, 70, 532));
      if (++inTx == batch) {
        tx.commit();
        tx = db.startTransaction();
        written += inTx;
        inTx = 0;
      }
    }
    progress("trie nodes", d.accountTrieNodes + d.storageTrieNodes, t0);
    for (long n = 0; n < d.codes; n++) {
      tx.put(CODE_STORAGE, codeKey(n), value(r, 200, 24_576));
      if (++inTx == 2_000) {
        tx.commit();
        tx = db.startTransaction();
        written += inTx;
        inTx = 0;
      }
    }
    tx.commit();
    written += inTx;
    final double secs = (System.nanoTime() - t0) / 1e9;
    System.out.printf(
        "LOAD done: %,d entries in %.1fs (%,.0f puts/s)%n", written, secs, written / secs);
  }

  static void progress(final String what, final long n, final long t0) {
    System.out.printf("  loaded %s: %,d (%.1fs)%n", what, n, (System.nanoTime() - t0) / 1e9);
  }

  // ---------------------------------------------------------------- workloads

  record Result(String name, long ops, double seconds, long[] latNanos) {
    double opsPerSec() {
      return ops / seconds;
    }

    long pct(final double p) {
      if (latNanos == null || latNanos.length == 0) {
        return -1;
      }
      return latNanos[Math.min(latNanos.length - 1, (int) (latNanos.length * p))];
    }
  }

  interface Op {
    /** Runs one operation; returns the number of logical operations it did. */
    int run(SplittableRandom r);
  }

  static Result timed(
      final String name,
      final int threads,
      final double seconds,
      final java.util.function.Supplier<Op> opFactory)
      throws InterruptedException {
    // warmup
    runThreads(threads, Math.min(3.0, seconds / 3), opFactory, null);
    final List<long[]> samples = new ArrayList<>();
    final long[] counted = runThreads(threads, seconds, opFactory, samples);
    long total = 0;
    int nsamp = 0;
    for (final long[] s : samples) {
      nsamp += s.length;
    }
    final long[] all = new long[nsamp];
    int at = 0;
    for (final long[] s : samples) {
      System.arraycopy(s, 0, all, at, s.length);
      at += s.length;
    }
    Arrays.sort(all);
    total = counted[0];
    return new Result(name, total, counted[1] / 1e9, all);
  }

  static long[] runThreads(
      final int threads,
      final double seconds,
      final java.util.function.Supplier<Op> opFactory,
      final List<long[]> samplesOut)
      throws InterruptedException {
    final AtomicLong ops = new AtomicLong();
    final CountDownLatch start = new CountDownLatch(1);
    final List<Thread> ts = new ArrayList<>();
    final long[][] samples = new long[threads][];
    final long durationNanos = (long) (seconds * 1e9);
    for (int t = 0; t < threads; t++) {
      final int ti = t;
      final Op op = opFactory.get();
      final Thread th =
          new Thread(
              () -> {
                final SplittableRandom r = new SplittableRandom(1234 + ti * 7919L);
                final long[] lat = new long[200_000];
                int nlat = 0;
                long local = 0;
                try {
                  start.await();
                } catch (final InterruptedException e) {
                  return;
                }
                final long end = System.nanoTime() + durationNanos;
                long now = System.nanoTime();
                int i = 0;
                while (now < end) {
                  final long s = now;
                  local += op.run(r);
                  now = System.nanoTime();
                  if ((i++ & 7) == 0 && nlat < lat.length) {
                    lat[nlat++] = now - s;
                  }
                }
                ops.addAndGet(local);
                samples[ti] = Arrays.copyOf(lat, nlat);
              });
      th.start();
      ts.add(th);
    }
    final long t0 = System.nanoTime();
    start.countDown();
    for (final Thread th : ts) {
      th.join();
    }
    final long elapsed = System.nanoTime() - t0;
    if (samplesOut != null) {
      samplesOut.addAll(Arrays.asList(samples));
    }
    return new long[] {ops.get(), elapsed};
  }

  static void report(final String engine, final Result r) {
    System.out.printf(
        "RESULT engine=%s workload=%s ops/s=%,.0f p50=%.2fus p99=%.2fus p99.9=%.2fus%n",
        engine, r.name, r.opsPerSec(), r.pct(0.5) / 1e3, r.pct(0.99) / 1e3, r.pct(0.999) / 1e3);
  }

  static byte[] randomExistingSlot(final Dataset d, final SplittableRandom r) {
    final long g = r.nextLong(d.totalSlots());
    final int c = d.contractOfSlot(g);
    return slotKey(Dataset.contractAccount(c), g - d.slotPrefix[c]);
  }

  static void runWorkloads(
      final String engine,
      final SnappableKeyValueStorage db,
      final Dataset d,
      final Map<String, String> opts)
      throws InterruptedException {
    final double secs = Double.parseDouble(opts.getOrDefault("seconds", "10"));
    final int threads = Integer.parseInt(opts.getOrDefault("threads", "8"));
    final List<String> wl =
        Arrays.asList(
            opts.getOrDefault(
                    "workloads",
                    "get-slot,get-slot-mt,get-miss,get-account,get-trie,multiget,scan,nearest,snapshot-get,block,block-mt")
                .split(","));
    final Blackhole bh = new Blackhole();

    if (wl.contains("get-slot")) {
      report(
          engine,
          timed(
              "get-slot(1t)",
              1,
              secs,
              () -> r -> bh.consume(db.get(ACCOUNT_STORAGE_STORAGE, randomExistingSlot(d, r)))));
    }
    if (wl.contains("get-slot-mt")) {
      report(
          engine,
          timed(
              "get-slot(" + threads + "t)",
              threads,
              secs,
              () -> r -> bh.consume(db.get(ACCOUNT_STORAGE_STORAGE, randomExistingSlot(d, r)))));
    }
    if (wl.contains("get-miss")) {
      report(
          engine,
          timed(
              "get-miss(1t)",
              1,
              secs,
              () ->
                  r -> {
                    final int c = d.contractOfSlot(r.nextLong(d.totalSlots()));
                    return bh.consume(
                        db.get(
                            ACCOUNT_STORAGE_STORAGE,
                            missingSlotKey(Dataset.contractAccount(c), r.nextLong())));
                  }));
    }
    if (wl.contains("get-account")) {
      report(
          engine,
          timed(
              "get-account(1t)",
              1,
              secs,
              () ->
                  r -> bh.consume(db.get(ACCOUNT_INFO_STATE, accountKey(r.nextLong(d.accounts))))));
    }
    if (wl.contains("get-trie")) {
      report(
          engine,
          timed(
              "get-trie(1t)",
              1,
              secs,
              () ->
                  r ->
                      bh.consume(
                          db.get(
                              TRIE_BRANCH_STORAGE,
                              accountTrieNodeKey(r.nextLong(d.accountTrieNodes))))));
    }
    if (wl.contains("multiget")) {
      report(
          engine,
          timed(
              "multiget-64(1t)",
              1,
              secs,
              () ->
                  r -> {
                    final List<byte[]> keys = new ArrayList<>(64);
                    for (int i = 0; i < 64; i++) {
                      keys.add(randomExistingSlot(d, r));
                    }
                    db.multiget(ACCOUNT_STORAGE_STORAGE, keys).forEach(bh::consume);
                    return 64;
                  }));
    }
    if (wl.contains("scan")) {
      // iterate up to 100 storage entries of an account: storage range / self destruct pattern
      report(
          engine,
          timed(
              "scan-100(1t)",
              1,
              secs,
              () ->
                  r -> {
                    final int c = d.contractOfSlot(r.nextLong(d.totalSlots()));
                    final byte[] start = new byte[32];
                    fillHash(start, 0, Dataset.contractAccount(c) * 3 + 1);
                    final byte[] end = Arrays.copyOf(start, 64);
                    Arrays.fill(end, 32, 64, (byte) 0xFF);
                    int n = 0;
                    try (Stream<Pair<byte[], byte[]>> s =
                        db.streamFromKey(ACCOUNT_STORAGE_STORAGE, start, end)) {
                      final var it = s.iterator();
                      while (n < 100 && it.hasNext()) {
                        bh.consume(it.next());
                        n++;
                      }
                    }
                    return Math.max(1, n);
                  }));
    }
    if (wl.contains("nearest")) {
      report(
          engine,
          timed(
              "nearest-before(1t)",
              1,
              secs,
              () ->
                  r -> {
                    final byte[] k = new byte[64];
                    r.nextBytes(k);
                    return bh.consume(db.getNearestBefore(ACCOUNT_STORAGE_STORAGE, Bytes.wrap(k)));
                  }));
    }
    if (wl.contains("snapshot-get")) {
      // take a snapshot, read 50 slots from it, close it
      report(
          engine,
          timed(
              "snapshot+50get(1t)",
              1,
              secs,
              () ->
                  r -> {
                    final SnappedKeyValueStorage snap = db.takeSnapshot();
                    try {
                      for (int i = 0; i < 50; i++) {
                        bh.consume(snap.get(ACCOUNT_STORAGE_STORAGE, randomExistingSlot(d, r)));
                      }
                    } finally {
                      try {
                        snap.close();
                      } catch (final IOException e) {
                        throw new RuntimeException(e);
                      }
                    }
                    return 50;
                  }));
    }
    if (wl.contains("block")) {
      blockSim(engine, db, d, opts, 0, bh);
    }
    if (wl.contains("block-mt")) {
      blockSim(engine, db, d, opts, threads, bh);
    }
    System.out.println("blackhole " + bh.sink);
  }

  /**
   * Simulated block processing: reads of slots, accounts and trie nodes, then one commit with the
   * writes a block causes. With readerThreads > 0, other threads read concurrently (RPC, txpool).
   */
  static void blockSim(
      final String engine,
      final SnappableKeyValueStorage db,
      final Dataset d,
      final Map<String, String> opts,
      final int readerThreads,
      final Blackhole bh)
      throws InterruptedException {
    final int blocks = Integer.parseInt(opts.getOrDefault("blocks", "300"));
    final int slotReads = Integer.parseInt(opts.getOrDefault("blockSlotReads", "4000"));
    final int slotWrites = Integer.parseInt(opts.getOrDefault("blockSlotWrites", "1500"));
    final SplittableRandom r = new SplittableRandom(99);
    final AtomicLong bgReads = new AtomicLong();
    final List<Thread> bg = new ArrayList<>();
    final boolean[] stop = {false};
    for (int t = 0; t < readerThreads; t++) {
      final int ti = t;
      final Thread th =
          new Thread(
              () -> {
                final SplittableRandom rr = new SplittableRandom(5 + ti);
                long n = 0;
                while (!stop[0]) {
                  bh.consume(db.get(ACCOUNT_STORAGE_STORAGE, randomExistingSlot(d, rr)));
                  n++;
                }
                bgReads.addAndGet(n);
              });
      th.setDaemon(true);
      th.start();
      bg.add(th);
    }
    final long[] readNanos = new long[blocks];
    final long[] commitNanos = new long[blocks];
    long nextNew = d.totalSlots() * 2;
    final long t0 = System.nanoTime();
    for (int b = 0; b < blocks; b++) {
      final long rs = System.nanoTime();
      final List<byte[]> touched = new ArrayList<>(slotReads);
      for (int i = 0; i < slotReads; i++) {
        final byte[] k;
        if (i % 10 == 9) {
          final int c = d.contractOfSlot(r.nextLong(d.totalSlots()));
          k = missingSlotKey(Dataset.contractAccount(c), r.nextLong());
        } else {
          k = randomExistingSlot(d, r);
        }
        bh.consume(db.get(ACCOUNT_STORAGE_STORAGE, k));
        touched.add(k);
      }
      final List<byte[]> accts = new ArrayList<>();
      for (int i = 0; i < slotReads / 8; i++) {
        final byte[] k = accountKey(r.nextLong(d.accounts));
        bh.consume(db.get(ACCOUNT_INFO_STATE, k));
        accts.add(k);
      }
      // trie node reads during root calculation
      for (int i = 0; i < slotReads / 2; i++) {
        bh.consume(db.get(TRIE_BRANCH_STORAGE, accountTrieNodeKey(r.nextLong(d.accountTrieNodes))));
      }
      readNanos[b] = System.nanoTime() - rs;

      final long cs = System.nanoTime();
      final SegmentedKeyValueStorageTransaction tx = db.startTransaction();
      for (int i = 0; i < slotWrites; i++) {
        final int kind = r.nextInt(10);
        if (kind < 7) {
          tx.put(ACCOUNT_STORAGE_STORAGE, touched.get(r.nextInt(touched.size())), slotValue(r));
        } else if (kind < 9) {
          final int c = d.contractOfSlot(r.nextLong(d.totalSlots()));
          tx.put(
              ACCOUNT_STORAGE_STORAGE,
              slotKey(Dataset.contractAccount(c), nextNew++),
              slotValue(r));
        } else {
          tx.remove(ACCOUNT_STORAGE_STORAGE, touched.get(r.nextInt(touched.size())));
        }
      }
      for (int i = 0; i < accts.size() / 2; i++) {
        tx.put(ACCOUNT_INFO_STATE, accts.get(i), accountValue(r));
      }
      for (int i = 0; i < slotWrites * 2; i++) {
        tx.put(
            TRIE_BRANCH_STORAGE,
            accountTrieNodeKey(r.nextLong(d.accountTrieNodes)),
            value(r, 100, 532));
      }
      final byte[] trieLogKey = new byte[32];
      fillHash(trieLogKey, 0, 1_000_000_000L + b);
      tx.put(TRIE_LOG_STORAGE, trieLogKey, value(r, 30_000, 120_000));
      tx.commit();
      commitNanos[b] = System.nanoTime() - cs;
    }
    final double total = (System.nanoTime() - t0) / 1e9;
    stop[0] = true;
    for (final Thread th : bg) {
      th.join();
    }
    final long[] rsort = readNanos.clone();
    final long[] csort = commitNanos.clone();
    Arrays.sort(rsort);
    Arrays.sort(csort);
    System.out.printf(
        "RESULT engine=%s workload=block-sim(bg=%d) blocks/s=%.1f read-phase p50=%.2fms p99=%.2fms commit p50=%.2fms p99=%.2fms max=%.2fms bg-reads/s=%,.0f%n",
        engine,
        readerThreads,
        blocks / total,
        rsort[blocks / 2] / 1e6,
        rsort[(int) (blocks * 0.99)] / 1e6,
        csort[blocks / 2] / 1e6,
        csort[(int) (blocks * 0.99)] / 1e6,
        csort[blocks - 1] / 1e6,
        bgReads.get() / total);
  }

  static final class Blackhole {
    volatile long sink;

    int consume(final Object o) {
      if (o == null) {
        sink++;
      } else if (o instanceof Optional<?> opt && opt.isPresent() && opt.get() instanceof byte[] b) {
        sink += b.length;
      } else {
        sink += o.hashCode() & 1;
      }
      return 1;
    }
  }

  static long dirSize(final Path dir) throws IOException {
    try (Stream<Path> files = Files.walk(dir)) {
      return files
          .filter(Files::isRegularFile)
          .mapToLong(
              p -> {
                try {
                  // allocated size, sparse files count what they use
                  final Object blocks = Files.getAttribute(p, "unix:blocks");
                  return ((Number) blocks).longValue() * 512;
                } catch (final Exception e) {
                  try {
                    return Files.size(p);
                  } catch (final IOException ex) {
                    return 0;
                  }
                }
              })
          .sum();
    }
  }

  public static void main(final String[] args) throws Exception {
    final String mode = args[0];
    final Map<String, String> opts = new LinkedHashMap<>();
    for (int i = 1; i < args.length; i++) {
      final int eq = args[i].indexOf('=');
      opts.put(args[i].substring(0, eq), args[i].substring(eq + 1));
    }
    final String engine = opts.get("engine");
    final Path dir = Path.of(opts.get("dir")).resolve(engine.replace("-hs", ""));
    final Path params = dir.resolve("bench.properties");
    final Dataset d;
    if (mode.equals("load") || mode.equals("both")) {
      d =
          new Dataset(
              Long.parseLong(opts.getOrDefault("accounts", "1000000")),
              Long.parseLong(opts.getOrDefault("slots", "4000000")));
      try (SnappableKeyValueStorage db = openEngine(engine, dir, opts)) {
        System.out.printf(
            "LOAD engine=%s accounts=%,d slots=%,d trie=%,d codes=%,d%n",
            engine, d.accounts, d.totalSlots(), d.accountTrieNodes + d.storageTrieNodes, d.codes);
        load(db, d);
        if (db instanceof PageStoreKeyValueStorage ps) {
          System.out.println("ANALYZE after load\n" + ps.store().analyze());
        }
      }
      final Properties p = new Properties();
      p.setProperty("accounts", Long.toString(d.accounts));
      p.setProperty("slots", Long.toString(d.slots));
      try (OutputStream out = Files.newOutputStream(params)) {
        p.store(out, null);
      }
      System.out.printf("SIZE engine=%s bytes=%,d%n", engine, dirSize(dir));
    } else {
      final Properties p = new Properties();
      try (InputStream in = Files.newInputStream(params)) {
        p.load(in);
      }
      d =
          new Dataset(
              Long.parseLong(p.getProperty("accounts")), Long.parseLong(p.getProperty("slots")));
    }
    if (mode.equals("run") || mode.equals("both")) {
      final long o0 = System.nanoTime();
      try (SnappableKeyValueStorage db = openEngine(engine, dir, opts)) {
        System.out.printf("OPEN engine=%s %.1fs%n", engine, (System.nanoTime() - o0) / 1e9);
        runWorkloads(engine, db, d, opts);
        if (db instanceof PageStoreKeyValueStorage ps) {
          System.out.println("STATS " + ps.store().stats());
        }
      }
      System.out.printf("SIZE engine=%s bytes=%,d%n", engine, dirSize(dir));
    }
  }
}
