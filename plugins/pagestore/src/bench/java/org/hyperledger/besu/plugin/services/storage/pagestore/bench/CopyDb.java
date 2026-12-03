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

import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SortedWriter;
import org.hyperledger.besu.plugin.services.storage.pagestore.PageStoreKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.PageStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;

import org.apache.commons.lang3.tuple.Pair;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksIterator;

/**
 * Copies a Besu RocksDB database into a page store, segment by segment in key order, through the
 * bulk loader: the page store ends up with the same content, packed as a fresh load packs it.
 *
 * <pre>
 * copy   srcDataPath dstDataPath [pageSize]   copies the database, and the rest of the data dir
 * verify srcDataPath dstDataPath [pageSize]   compares every entry of both
 * </pre>
 */
public class CopyDb {

  public static void main(final String[] args) throws Exception {
    final String mode = args[0];
    final Path src = Path.of(args[1]);
    final Path dst = Path.of(args[2]);
    // optional 4th argument: segments to include ("CODE_STORAGE") or exclude ("-CODE_STORAGE"),
    // comma separated, so a copy can be done in parts
    final String filter = args.length > 3 ? args[3] : "";
    final java.util.Set<String> only = new java.util.HashSet<>();
    final java.util.Set<String> skip = new java.util.HashSet<>();
    for (final String f : filter.split(",")) {
      if (f.startsWith("-")) {
        skip.add(f.substring(1));
      } else if (!f.isBlank()) {
        only.add(f);
      }
    }
    final int pageSize = 8192;
    final List<SegmentIdentifier> segments = StorageBench.SEGMENTS;

    if (mode.equals("cffiles")) {
      // the SST files of the column family named by args[3], one per line, from a read-only open
      cfFiles(src.resolve("database").toString(), args[3], segments);
      return;
    }
    if (mode.equals("sizes")) {
      rocksSizes(src.resolve("database").toString(), segments);
      return;
    }
    if (mode.equals("copy")) {
      copyDataDir(src, dst);
    }
    RocksDB.loadLibrary();
    final String rocksDir = src.resolve("database").toString();
    final List<byte[]> cfNames;
    try (Options listOptions = new Options()) {
      cfNames = RocksDB.listColumnFamilies(listOptions, rocksDir);
    }
    // opened directly: no automatic compaction, so the source does not grow while it is read
    // (an open still deletes the files left behind by an interrupted compaction)
    final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setDisableAutoCompactions(true);
    final List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
    for (final byte[] name : cfNames) {
      descriptors.add(new ColumnFamilyDescriptor(name, cfOptions));
    }
    final List<ColumnFamilyHandle> handles = new ArrayList<>();
    // read-only: no compaction, no writes, and only the files the copy reads are opened (the
    // others may be placeholders)
    final boolean readOnly = Boolean.getBoolean("copydb.readOnly");
    try (DBOptions dbOptions = new DBOptions().setMaxOpenFiles(4096);
        RocksDB from =
            readOnly
                ? RocksDB.openReadOnly(dbOptions, rocksDir, descriptors, handles)
                : RocksDB.open(dbOptions, rocksDir, descriptors, handles);
        PageStoreKeyValueStorage to =
            new PageStoreKeyValueStorage(
                dst.resolve("database"),
                new PageStore.Config(pageSize, false, 64L << 20, 30_000),
                segments)) {
      final long t0 = System.nanoTime();
      long total = 0;
      for (final SegmentIdentifier segment : segments) {
        ColumnFamilyHandle handle = null;
        for (int i = 0; i < cfNames.size(); i++) {
          if (Arrays.equals(cfNames.get(i), segment.getId())) {
            handle = handles.get(i);
          }
        }
        if (handle == null
            || skip.contains(segment.getName())
            || (!only.isEmpty() && !only.contains(segment.getName()))) {
          continue;
        }
        final long s0 = System.nanoTime();
        final long n =
            mode.equals("copy")
                ? copy(from, handle, to, segment)
                : verify(from, handle, to, segment);
        total += n;
        System.out.printf(
            "%s %-28s %,15d entries %8.1fs%n",
            mode, segment.getName(), n, (System.nanoTime() - s0) / 1e9);
      }
      System.out.printf(
          "%s done: %,d entries in %.1fs%n", mode, total, (System.nanoTime() - t0) / 1e9);
      if (Boolean.getBoolean("copydb.analyze")) {
        System.out.println(to.store().analyze());
      }
      for (final ColumnFamilyHandle h : handles) {
        h.close();
      }
    }
    System.out.printf(
        "SIZE rocksdb=%,d pagestore=%,d%n",
        StorageBench.dirSize(src.resolve("database")),
        StorageBench.dirSize(dst.resolve("database")));
  }

  private static void cfFiles(
      final String dir, final String segmentName, final List<SegmentIdentifier> segments)
      throws Exception {
    RocksDB.loadLibrary();
    byte[] id = null;
    for (final SegmentIdentifier seg : segments) {
      if (seg.getName().equals(segmentName)) {
        id = seg.getId();
      }
    }
    final List<byte[]> cfNames;
    try (Options listOptions = new Options()) {
      cfNames = RocksDB.listColumnFamilies(listOptions, dir);
    }
    final List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
    for (final byte[] name : cfNames) {
      descriptors.add(new ColumnFamilyDescriptor(name, new ColumnFamilyOptions()));
    }
    final List<ColumnFamilyHandle> handles = new ArrayList<>();
    try (DBOptions dbOptions = new DBOptions();
        RocksDB db = RocksDB.openReadOnly(dbOptions, dir, descriptors, handles)) {
      for (final org.rocksdb.LiveFileMetaData f : db.getLiveFilesMetaData()) {
        if (Arrays.equals(f.columnFamilyName(), id)) {
          System.out.println("CFFILE " + f.fileName().replaceFirst("^/", ""));
        }
      }
      for (final ColumnFamilyHandle h : handles) {
        h.close();
      }
    }
  }

  /** RocksDB's own per column family sizes: SST files, blob files, estimated keys. */
  private static void rocksSizes(final String dir, final List<SegmentIdentifier> segments)
      throws Exception {
    RocksDB.loadLibrary();
    final List<byte[]> cfNames;
    try (Options listOptions = new Options()) {
      cfNames = RocksDB.listColumnFamilies(listOptions, dir);
    }
    final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setDisableAutoCompactions(true);
    final List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
    for (final byte[] name : cfNames) {
      descriptors.add(new ColumnFamilyDescriptor(name, cfOptions));
    }
    final List<ColumnFamilyHandle> handles = new ArrayList<>();
    long totalSst = 0;
    long totalBlob = 0;
    try (DBOptions dbOptions = new DBOptions().setMaxOpenFiles(4096);
        RocksDB db = RocksDB.open(dbOptions, dir, descriptors, handles)) {
      for (int i = 0; i < cfNames.size(); i++) {
        String name = java.util.HexFormat.of().formatHex(cfNames.get(i));
        for (final SegmentIdentifier seg : segments) {
          if (Arrays.equals(seg.getId(), cfNames.get(i))) {
            name = seg.getName();
          }
        }
        final long sst = db.getLongProperty(handles.get(i), "rocksdb.total-sst-files-size");
        final long blob = db.getLongProperty(handles.get(i), "rocksdb.total-blob-file-size");
        final long keys = db.getLongProperty(handles.get(i), "rocksdb.estimate-num-keys");
        totalSst += sst;
        totalBlob += blob;
        if (sst + blob > 0) {
          System.out.printf(
              "rocksdb %-28s sst=%8.2f GiB blob=%8.2f GiB keys~%,d%n",
              name, sst / (double) (1L << 30), blob / (double) (1L << 30), keys);
        }
      }
      for (final ColumnFamilyHandle h : handles) {
        h.close();
      }
    }
    System.out.printf(
        "rocksdb total sst=%.2f GiB blob=%.2f GiB%n",
        totalSst / (double) (1L << 30), totalBlob / (double) (1L << 30));
  }

  /** Copies everything in the data dir except the database itself (metadata, keys, ...). */
  private static void copyDataDir(final Path src, final Path dst) throws IOException {
    Files.createDirectories(dst);
    try (Stream<Path> files = Files.list(src)) {
      for (final Path f : (Iterable<Path>) files::iterator) {
        if (Files.isRegularFile(f)) {
          Files.copy(f, dst.resolve(f.getFileName()), StandardCopyOption.REPLACE_EXISTING);
        }
      }
    }
  }

  private static long copy(
      final RocksDB from,
      final ColumnFamilyHandle handle,
      final PageStoreKeyValueStorage to,
      final SegmentIdentifier segment)
      throws Exception {
    final int threads = Integer.getInteger("copydb.threads", 0);
    if (threads > 0) {
      return copyParallel(from, handle, to, segment, threads);
    }
    long n = 0;
    final SortedWriter w = to.startSortedWriter(segment);
    try (ReadOptions ro =
            new ReadOptions()
                .setFillCache(false)
                .setVerifyChecksums(false)
                .setReadaheadSize(8L << 20);
        RocksIterator it = from.newIterator(handle, ro)) {
      for (it.seekToFirst(); it.isValid(); it.next()) {
        w.put(it.key(), it.value());
        n++;
        if ((n & 0x3FFFFF) == 0) {
          System.out.printf("  %s: %,d entries%n", segment.getName(), n);
        }
      }
    } catch (final RuntimeException e) {
      w.rollback();
      throw e;
    }
    w.commit();
    return n;
  }

  /**
   * Copies a segment whose values are read at random (blob files): the key space is cut into 4096
   * ranges by the first 12 key bits, read concurrently without readahead, and written in order.
   * Assumes keys are spread evenly (hashes). Keys shorter than 2 bytes land in range 0.
   */
  private static long copyParallel(
      final RocksDB from,
      final ColumnFamilyHandle handle,
      final PageStoreKeyValueStorage to,
      final SegmentIdentifier segment,
      final int threads)
      throws Exception {
    final int ranges = 4096;
    final int window = threads * 4;
    final java.util.concurrent.ExecutorService pool =
        java.util.concurrent.Executors.newFixedThreadPool(threads);
    final java.util.ArrayDeque<java.util.concurrent.Future<List<byte[][]>>> pending =
        new java.util.ArrayDeque<>();
    final SortedWriter w = to.startSortedWriter(segment);
    long n = 0;
    long nextReport = 1L << 20;
    final long t0 = System.nanoTime();
    try {
      int submitted = 0;
      for (int r = 0; r < ranges; r++) {
        while (submitted < ranges && pending.size() < window) {
          final int range = submitted++;
          pending.add(pool.submit(() -> readRange(from, handle, range, ranges)));
        }
        for (final byte[][] kv : pending.poll().get()) {
          w.put(kv[0], kv[1]);
          n++;
        }
        if (n >= nextReport) {
          nextReport += 1L << 20;
          System.out.printf(
              "  %s: %,d entries, range %d/%d, %.0f/s%n",
              segment.getName(), n, r + 1, ranges, n / ((System.nanoTime() - t0) / 1e9));
        }
      }
    } catch (final Exception e) {
      w.rollback();
      throw e;
    } finally {
      pool.shutdownNow();
    }
    w.commit();
    return n;
  }

  private static List<byte[][]> readRange(
      final RocksDB from, final ColumnFamilyHandle handle, final int range, final int ranges) {
    final List<byte[][]> out = new ArrayList<>();
    final byte[] lower = {(byte) (range >>> 4), (byte) ((range & 0xF) << 4)};
    try (ReadOptions ro = new ReadOptions().setFillCache(false).setVerifyChecksums(false);
        RocksIterator it = from.newIterator(handle, ro)) {
      if (range == 0) {
        it.seekToFirst();
      } else {
        it.seek(lower);
      }
      for (; it.isValid(); it.next()) {
        final byte[] k = it.key();
        // the range of a key, consistent with key order (a missing byte counts as 0)
        final int prefix =
            (k.length >= 1 ? (k[0] & 0xFF) << 4 : 0) | (k.length >= 2 ? (k[1] & 0xFF) >>> 4 : 0);
        if (prefix > range) {
          break;
        }
        out.add(new byte[][] {k, it.value()});
      }
    }
    return out;
  }

  private static long verify(
      final RocksDB from,
      final ColumnFamilyHandle handle,
      final PageStoreKeyValueStorage to,
      final SegmentIdentifier segment) {
    long n = 0;
    try (ReadOptions ro =
            new ReadOptions()
                .setFillCache(false)
                .setVerifyChecksums(false)
                .setReadaheadSize(8L << 20);
        RocksIterator ia = from.newIterator(handle, ro);
        Stream<Pair<byte[], byte[]>> b = to.stream(segment)) {
      final Iterator<Pair<byte[], byte[]>> ib = b.iterator();
      for (ia.seekToFirst(); ia.isValid(); ia.next()) {
        if (!ib.hasNext()) {
          throw new IllegalStateException(segment.getName() + ": page store ends early at " + n);
        }
        final Pair<byte[], byte[]> y = ib.next();
        if (!Arrays.equals(ia.key(), y.getKey()) || !Arrays.equals(ia.value(), y.getValue())) {
          throw new IllegalStateException(segment.getName() + ": entry " + n + " differs");
        }
        n++;
      }
      if (ib.hasNext()) {
        throw new IllegalStateException(segment.getName() + ": page store has more entries");
      }
    }
    return n;
  }
}
