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
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorageTransaction;
import org.hyperledger.besu.plugin.services.storage.SnappedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.PageStore;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.tuweni.bytes.Bytes;

/** A read-only view of the storage at the version it was taken. */
public class PageStoreSnapshot implements SnappedKeyValueStorage {
  private final PageStoreKeyValueStorage parent;
  private final PageStore.View view;
  private final AtomicBoolean closed = new AtomicBoolean();

  PageStoreSnapshot(final PageStoreKeyValueStorage parent, final PageStore.View view) {
    this.parent = parent;
    this.view = view;
    // release the pinned version if the snapshot is dropped without close
    PageStoreKeyValueStorage.CLEANER.register(this, view::close);
  }

  private void check() {
    if (closed.get()) {
      throw new IllegalStateException("snapshot is closed");
    }
  }

  @Override
  public Optional<byte[]> get(final SegmentIdentifier segment, final byte[] key)
      throws StorageException {
    check();
    return Optional.ofNullable(view.get(parent.tree(segment), key));
  }

  @Override
  public List<Optional<byte[]>> multiget(final SegmentIdentifier segment, final List<byte[]> keys) {
    check();
    final int t = parent.tree(segment);
    final List<Optional<byte[]>> out = new ArrayList<>(keys.size());
    for (final byte[] k : keys) {
      out.add(Optional.ofNullable(view.get(t, k)));
    }
    return out;
  }

  @Override
  public boolean containsKey(final SegmentIdentifier segment, final byte[] key) {
    check();
    return view.contains(parent.tree(segment), key);
  }

  @Override
  public Optional<NearestKeyValue> getNearestBefore(
      final SegmentIdentifier segment, final Bytes key) {
    check();
    return PageStoreKeyValueStorage.nearest(
        view.cursor(parent.tree(segment)).seekLE(key.toArrayUnsafe()));
  }

  @Override
  public Optional<NearestKeyValue> getNearestAfter(
      final SegmentIdentifier segment, final Bytes key) {
    check();
    return PageStoreKeyValueStorage.nearest(
        view.cursor(parent.tree(segment)).seekGE(key.toArrayUnsafe()));
  }

  @Override
  public SegmentedKeyValueStorageTransaction startTransaction() {
    return PageStoreKeyValueStorage.NoOpTransaction.INSTANCE;
  }

  @Override
  public SegmentedKeyValueStorageTransaction getSnapshotTransaction() {
    return PageStoreKeyValueStorage.NoOpTransaction.INSTANCE;
  }

  @Override
  public Stream<Pair<byte[], byte[]>> stream(final SegmentIdentifier segment) {
    check();
    return PageStoreKeyValueStorage.streamOf(view, false, parent.tree(segment), null, null, true);
  }

  @Override
  public Stream<Pair<byte[], byte[]>> streamFromKey(
      final SegmentIdentifier segment, final byte[] startKey) {
    check();
    return PageStoreKeyValueStorage.streamOf(
        view, false, parent.tree(segment), startKey, null, true);
  }

  @Override
  public Stream<Pair<byte[], byte[]>> streamFromKey(
      final SegmentIdentifier segment, final byte[] startKey, final byte[] endKey) {
    check();
    return PageStoreKeyValueStorage.streamOf(
        view, false, parent.tree(segment), startKey, endKey, true);
  }

  @Override
  public Stream<byte[]> streamKeys(final SegmentIdentifier segment) {
    check();
    return PageStoreKeyValueStorage.streamOf(view, false, parent.tree(segment), null, null, false)
        .map(Pair::getKey);
  }

  @Override
  public boolean tryDelete(final SegmentIdentifier segment, final byte[] key) {
    throw new StorageException("delete is unsupported in snapshots");
  }

  @Override
  public Set<byte[]> getAllKeysThat(
      final SegmentIdentifier segment, final Predicate<byte[]> returnCondition) {
    try (Stream<byte[]> keys = streamKeys(segment)) {
      return keys.filter(returnCondition).collect(Collectors.toUnmodifiableSet());
    }
  }

  @Override
  public Set<byte[]> getAllValuesFromKeysThat(
      final SegmentIdentifier segment, final Predicate<byte[]> returnCondition) {
    try (Stream<Pair<byte[], byte[]>> all = stream(segment)) {
      return all.filter(p -> returnCondition.test(p.getKey()))
          .map(Pair::getValue)
          .collect(Collectors.toUnmodifiableSet());
    }
  }

  @Override
  public void clear(final SegmentIdentifier segment) {
    throw new UnsupportedOperationException("snapshots do not support clear");
  }

  @Override
  public boolean isClosed() {
    return closed.get();
  }

  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      view.close();
    }
  }
}
