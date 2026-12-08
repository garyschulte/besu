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
package org.hyperledger.besu.plugin.services.storage.pagestore;

import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.SegmentBulkLoad;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappableKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.SortedWriter;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.Batch;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.KeyCursor;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.PageStore;

import java.lang.ref.Cleaner;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.tuweni.bytes.Bytes;

/** Besu segmented storage on a {@link PageStore}: each segment is one tree. */
public class PageStoreKeyValueStorage implements SnappableKeyValueStorage {
  static final Cleaner CLEANER = Cleaner.create();

  private final PageStore store;
  private final Map<SegmentIdentifier, Integer> treeBySegment = new IdentityHashMap<>();

  public PageStoreKeyValueStorage(
      final Path dir, final PageStore.Config config, final List<SegmentIdentifier> segments) {
    // append-only data (blocks, receipts, trie logs) is compressed; state is not, so that the reads
    // on the block processing path never decompress. Storage slot values only drop their leading
    // zeros, which a read puts back with a copy (-Dpagestore.packStorage=false keeps them).
    // Accounts drop the empty storage root and code hash most of them end with
    // (-Dpagestore.packAccounts=false keeps them). Either is fixed when the tree is created.
    final boolean compressStatic =
        Boolean.parseBoolean(System.getProperty("pagestore.compressStatic", "true"));
    final boolean packStorage =
        Boolean.parseBoolean(System.getProperty("pagestore.packStorage", "true"));
    final boolean packAccounts =
        Boolean.parseBoolean(System.getProperty("pagestore.packAccounts", "true"));
    // trie nodes: branch nodes drop the RLP headers of their child hashes and empty children
    // (-Dpagestore.packTrie=false keeps them), fixed when the tree is created as well
    final boolean packTrie = Boolean.parseBoolean(System.getProperty("pagestore.packTrie", "true"));
    // The segments whose data is written once (chain data, trie logs) keep the values too large
    // for a leaf in append-only files, not in pages (-Dpagestore.blobLog=false keeps them in
    // overflow pages). So does bytecode, written once as well (-Dpagestore.blobCode=false).
    // Either may change from one start to the next: values already written stay where they are.
    final boolean blobLog = Boolean.parseBoolean(System.getProperty("pagestore.blobLog", "true"));
    final boolean blobCode =
        blobLog && Boolean.parseBoolean(System.getProperty("pagestore.blobCode", "true"));
    this.store =
        PageStore.open(
            dir,
            config,
            segments.stream().map(SegmentIdentifier::getId).toList(),
            segments.stream()
                .filter(
                    s ->
                        (compressStatic && (s.containsStaticData() || isCode(s)))
                            || (packStorage && isStorage(s))
                            || (packAccounts && isAccount(s)))
                .map(SegmentIdentifier::getId)
                .toList(),
            segments.stream()
                .filter(s -> packTrie && isTrie(s))
                .map(SegmentIdentifier::getId)
                .toList(),
            segments.stream()
                .filter(s -> (blobLog && s.containsStaticData()) || (blobCode && isCode(s)))
                .map(SegmentIdentifier::getId)
                .toList());
    for (final SegmentIdentifier s : segments) {
      treeBySegment.put(s, store.indexOf(s.getId()));
    }
  }

  /**
   * Bytecode is keyed by its hash, so it is written once and never changes, and Besu caches it in
   * memory: compressing it costs little and saves the most space with tens of millions of
   * contracts.
   */
  private static boolean isCode(final SegmentIdentifier s) {
    return "CODE_STORAGE".equals(s.getName());
  }

  /** Flat storage slots: values are 32 bytes, padded with zeros (most are small numbers). */
  private static boolean isStorage(final SegmentIdentifier s) {
    return "ACCOUNT_STORAGE_STORAGE".equals(s.getName());
  }

  /** Trie nodes by location (account and storage tries): RLP branch, extension and leaf nodes. */
  private static boolean isTrie(final SegmentIdentifier s) {
    return "TRIE_BRANCH_STORAGE".equals(s.getName());
  }

  /** Flat accounts: RLP [nonce, balance, storage root, code hash]; most have no storage or code. */
  private static boolean isAccount(final SegmentIdentifier s) {
    return "ACCOUNT_INFO_STATE".equals(s.getName());
  }

  public PageStore store() {
    return store;
  }

  int tree(final SegmentIdentifier segment) {
    final Integer t = treeBySegment.get(segment);
    if (t != null) {
      return t;
    }
    final int byId = store.indexOf(segment.getId());
    if (byId < 0) {
      throw new StorageException("unknown segment " + segment.getName());
    }
    return byId;
  }

  @Override
  public Optional<byte[]> get(final SegmentIdentifier segment, final byte[] key)
      throws StorageException {
    return Optional.ofNullable(store.get(tree(segment), key));
  }

  @Override
  public List<Optional<byte[]>> multiget(final SegmentIdentifier segment, final List<byte[]> keys)
      throws StorageException {
    final byte[][] values = store.multiGet(tree(segment), keys);
    final List<Optional<byte[]>> out = new ArrayList<>(values.length);
    for (final byte[] v : values) {
      out.add(Optional.ofNullable(v));
    }
    return out;
  }

  @Override
  public boolean containsKey(final SegmentIdentifier segment, final byte[] key)
      throws StorageException {
    return store.contains(tree(segment), key);
  }

  @Override
  public Optional<NearestKeyValue> getNearestBefore(
      final SegmentIdentifier segment, final Bytes key) throws StorageException {
    try (PageStore.View v = store.view()) {
      return nearest(v.cursor(tree(segment)).seekLE(key.toArrayUnsafe()));
    }
  }

  @Override
  public Optional<NearestKeyValue> getNearestAfter(final SegmentIdentifier segment, final Bytes key)
      throws StorageException {
    try (PageStore.View v = store.view()) {
      return nearest(v.cursor(tree(segment)).seekGE(key.toArrayUnsafe()));
    }
  }

  static Optional<NearestKeyValue> nearest(final KeyCursor c) {
    if (!c.isValid()) {
      return Optional.empty();
    }
    return Optional.of(new NearestKeyValue(Bytes.wrap(c.key()), Optional.of(c.value())));
  }

  @Override
  public SegmentedKeyValueStorageTransaction startTransaction() throws StorageException {
    return new Transaction();
  }

  /**
   * Until the load ends for a segment, its sorted writers commit without making their entries
   * durable: the next checkpoint does. A crash meanwhile can lose them while it keeps later
   * commits, which suits a sync that clears the segments when it starts over. Closing the load
   * makes everything committed durable.
   */
  @Override
  public SegmentBulkLoad startBulkLoad(final List<SegmentIdentifier> segmentIdentifiers) {
    final int[] trees = segmentIdentifiers.stream().mapToInt(this::tree).toArray();
    final PageStore.BulkLoad load = store.startBulkLoad(trees);
    return new SegmentBulkLoad() {
      @Override
      public CompletableFuture<Void> end(final SegmentIdentifier segment) {
        if (!segmentIdentifiers.contains(segment)) {
          throw new IllegalArgumentException("the load was not started with " + segment.getName());
        }
        load.end(tree(segment));
        return CompletableFuture.completedFuture(null);
      }

      @Override
      public void close() {
        load.close();
      }
    };
  }

  @Override
  public SortedWriter startSortedWriter(final SegmentIdentifier segment) throws StorageException {
    final PageStore.BulkWriter w = store.bulkWriter(tree(segment));
    return new SortedWriter() {
      @Override
      public void put(final byte[] key, final byte[] value) {
        try {
          w.put(key, value);
        } catch (final IllegalArgumentException e) {
          throw new StorageException(e.getMessage());
        }
      }

      @Override
      public void commit() {
        w.commit();
      }

      @Override
      public void rollback() {
        w.rollback();
      }
    };
  }

  @Override
  public Stream<Pair<byte[], byte[]>> stream(final SegmentIdentifier segment) {
    return streamOf(store.view(), true, tree(segment), null, null, true);
  }

  @Override
  public Stream<Pair<byte[], byte[]>> streamFromKey(
      final SegmentIdentifier segment, final byte[] startKey) {
    return streamOf(store.view(), true, tree(segment), startKey, null, true);
  }

  @Override
  public Stream<Pair<byte[], byte[]>> streamFromKey(
      final SegmentIdentifier segment, final byte[] startKey, final byte[] endKey) {
    return streamOf(store.view(), true, tree(segment), startKey, endKey, true);
  }

  @Override
  public Stream<byte[]> streamKeys(final SegmentIdentifier segment) {
    return streamOf(store.view(), true, tree(segment), null, null, false).map(Pair::getKey);
  }

  /**
   * A stream over a view, from startKey (inclusive) to endKey (inclusive). When ownsView, the view
   * is released when the stream is exhausted, closed, or garbage collected.
   */
  static Stream<Pair<byte[], byte[]>> streamOf(
      final PageStore.View view,
      final boolean ownsView,
      final int tree,
      final byte[] startKey,
      final byte[] endKey,
      final boolean withValues) {
    final KeyCursor c =
        startKey == null ? view.cursor(tree).first() : view.cursor(tree).seekGE(startKey);
    final Runnable release = ownsView ? view::close : () -> {};
    final Spliterator<Pair<byte[], byte[]>> split =
        new Spliterators.AbstractSpliterator<>(
            Long.MAX_VALUE, Spliterator.ORDERED | Spliterator.NONNULL | Spliterator.DISTINCT) {
          boolean done;

          @Override
          public boolean tryAdvance(
              final java.util.function.Consumer<? super Pair<byte[], byte[]>> action) {
            if (done) {
              return false;
            }
            if (!c.isValid() || (endKey != null && c.compareKeyTo(endKey) > 0)) {
              done = true;
              release.run();
              return false;
            }
            action.accept(Pair.of(c.key(), withValues ? c.value() : null));
            c.next();
            return true;
          }
        };
    final Stream<Pair<byte[], byte[]>> s = StreamSupport.stream(split, false).onClose(release);
    if (ownsView) {
      // safety net for streams that are neither drained nor closed
      CLEANER.register(s, release);
    }
    return s;
  }

  @Override
  public boolean tryDelete(final SegmentIdentifier segment, final byte[] key)
      throws StorageException {
    final Batch b = new Batch(store.treeCount());
    b.delete(tree(segment), key);
    return store.tryCommit(b);
  }

  @Override
  public Set<byte[]> getAllKeysThat(
      final SegmentIdentifier segment, final Predicate<byte[]> returnCondition) {
    try (Stream<byte[]> keys = streamKeys(segment)) {
      return keys.filter(returnCondition).collect(Collectors.toSet());
    }
  }

  @Override
  public Set<byte[]> getAllValuesFromKeysThat(
      final SegmentIdentifier segment, final Predicate<byte[]> returnCondition) {
    try (Stream<Pair<byte[], byte[]>> all = stream(segment)) {
      return all.filter(p -> returnCondition.test(p.getKey()))
          .map(Pair::getValue)
          .collect(Collectors.toSet());
    }
  }

  @Override
  public void clear(final SegmentIdentifier segment) {
    store.clear(tree(segment));
  }

  @Override
  public boolean isClosed() {
    return store.isClosed();
  }

  @Override
  public void close() {
    store.close();
  }

  @Override
  public SnappedKeyValueStorage takeSnapshot() {
    return new PageStoreSnapshot(this, store.view());
  }

  /** Buffers the operations and commits them as one batch. */
  private final class Transaction implements SegmentedKeyValueStorageTransaction {
    private Batch batch = new Batch(store.treeCount());

    @Override
    public void put(final SegmentIdentifier segment, final byte[] key, final byte[] value) {
      check();
      batch.put(tree(segment), key, value);
    }

    @Override
    public void remove(final SegmentIdentifier segment, final byte[] key) {
      check();
      batch.delete(tree(segment), key);
    }

    @Override
    public void commit() throws StorageException {
      check();
      try {
        store.commit(batch);
      } catch (final RuntimeException e) {
        throw new StorageException(e);
      } finally {
        batch = null;
      }
    }

    @Override
    public void rollback() {
      batch = null;
    }

    @Override
    public void close() {
      batch = null;
    }

    private void check() {
      if (batch == null) {
        throw new StorageException("transaction is closed");
      }
    }
  }

  static final class NoOpTransaction implements SegmentedKeyValueStorageTransaction {
    static final NoOpTransaction INSTANCE = new NoOpTransaction();

    @Override
    public void put(final SegmentIdentifier segment, final byte[] key, final byte[] value) {}

    @Override
    public void remove(final SegmentIdentifier segment, final byte[] key) {}

    @Override
    public void commit() {}

    @Override
    public void rollback() {}

    @Override
    public void close() {}
  }

  static <T> T requireNext(final java.util.Iterator<T> it) {
    if (!it.hasNext()) {
      throw new NoSuchElementException();
    }
    return it.next();
  }
}
