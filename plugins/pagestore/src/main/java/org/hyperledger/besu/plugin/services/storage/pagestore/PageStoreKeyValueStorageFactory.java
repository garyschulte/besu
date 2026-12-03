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

import org.hyperledger.besu.plugin.services.BesuConfiguration;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.exception.StorageException;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.KeyValueStorageFactory;
import org.hyperledger.besu.plugin.services.storage.SegmentIdentifier;
import org.hyperledger.besu.plugin.services.storage.SegmentedKeyValueStorage;
import org.hyperledger.besu.plugin.services.storage.pagestore.engine.PageStore;
import org.hyperledger.besu.plugin.services.storage.rocksdb.configuration.DatabaseMetadata;
import org.hyperledger.besu.services.kvstore.SegmentedKeyValueStorageAdapter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Creates the page store backed storage, one store for all segments. */
public class PageStoreKeyValueStorageFactory implements KeyValueStorageFactory {
  private static final Logger LOG = LoggerFactory.getLogger(PageStoreKeyValueStorageFactory.class);
  public static final String NAME = "pagestore";

  private final List<SegmentIdentifier> configuredSegments;
  private final PageStore.Config config;
  private PageStoreKeyValueStorage storage;

  public PageStoreKeyValueStorageFactory(
      final List<SegmentIdentifier> configuredSegments, final PageStore.Config config) {
    this.configuredSegments = configuredSegments;
    this.config = config;
  }

  /** Settings from system properties, for experiments. */
  public static PageStore.Config configFromSystemProperties() {
    final PageStore.Config d = PageStore.Config.defaults();
    return new PageStore.Config(
        Integer.getInteger("pagestore.pageSize", d.pageSize()),
        Boolean.parseBoolean(System.getProperty("pagestore.fsyncWal", "false")),
        Long.getLong("pagestore.checkpointBytes", d.checkpointBytes()),
        Long.getLong("pagestore.checkpointMillis", d.checkpointMillis()));
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public KeyValueStorage create(
      final SegmentIdentifier segment,
      final BesuConfiguration configuration,
      final MetricsSystem metricsSystem)
      throws StorageException {
    return new SegmentedKeyValueStorageAdapter(
        segment, create(List.of(segment), configuration, metricsSystem));
  }

  @Override
  public synchronized SegmentedKeyValueStorage create(
      final List<SegmentIdentifier> segments,
      final BesuConfiguration configuration,
      final MetricsSystem metricsSystem)
      throws StorageException {
    if (storage != null && storage.isClosed()) {
      storage = null;
    }
    if (storage == null) {
      final DatabaseMetadata metadata = readMetadata(configuration);
      final var format = metadata.getVersionedStorageFormat().getFormat();
      final List<SegmentIdentifier> forFormat =
          configuredSegments.stream().filter(s -> s.includeInDatabaseFormat(format)).toList();
      final Path dir = configuration.getStoragePath();
      LOG.info("Opening page store at {} with {}", dir, config);
      storage = new PageStoreKeyValueStorage(dir, config, forFormat);
      registerMetrics(metricsSystem, storage.store());
    }
    return storage;
  }

  private static void registerMetrics(final MetricsSystem metrics, final PageStore store) {
    final long pageSize = store.config().pageSize();
    final var category = org.hyperledger.besu.metrics.BesuMetricCategory.BLOCKCHAIN;
    metrics.createLongGauge(
        category,
        "pagestore_file_bytes",
        "Bytes of the page file up to its last allocated page",
        () -> store.pageCount() * pageSize);
    metrics.createLongGauge(
        category,
        "pagestore_reusable_bytes",
        "Bytes of free pages ready for reuse",
        () -> store.reusablePageCount() * pageSize);
    metrics.createLongGauge(
        category,
        "pagestore_pending_bytes",
        "Bytes of freed pages waiting for checkpoints or readers before reuse",
        () -> store.pendingPageCount() * pageSize);
    metrics.createLongGauge(
        category, "pagestore_wal_bytes", "Bytes of write-ahead log files", store::walBytes);
    metrics.createLongGauge(
        category,
        "pagestore_checkpoints_completed",
        "Checkpoints completed since the store was opened",
        store::completedCheckpoints);
    final var reads =
        metrics.createLabelledSuppliedCounter(
            category,
            "pagestore_reads",
            "Point reads per tree and outcome: found, absent (a leaf was read), filtered (ruled out by the key filter)",
            "tree",
            "result");
    final String[] outcomes = {"found", "absent", "filtered"};
    for (int t = 0; t < store.treeCount(); t++) {
      final int tree = t;
      for (int o = 0; o < outcomes.length; o++) {
        final int outcome = o;
        reads.labels(() -> store.readCount(tree, outcome), store.treeLabel(tree), outcomes[o]);
      }
    }
  }

  private static DatabaseMetadata readMetadata(final BesuConfiguration configuration) {
    final Path dataDir = configuration.getDataPath();
    try {
      if (DatabaseMetadata.isPresent(dataDir)) {
        final DatabaseMetadata m = DatabaseMetadata.lookUpFrom(dataDir);
        if (!m.getVersionedStorageFormat()
            .getFormat()
            .equals(configuration.getDataStorageConfiguration().getDatabaseFormat())) {
          throw new StorageException(
              "Database format mismatch: DB at "
                  + dataDir
                  + " is "
                  + m.getVersionedStorageFormat().getFormat());
        }
        return m;
      }
      final DatabaseMetadata m = DatabaseMetadata.defaultForNewDb(configuration);
      Files.createDirectories(dataDir);
      m.writeToDirectory(dataDir);
      return m;
    } catch (final IOException e) {
      throw new StorageException("Failed to read the database metadata", e);
    }
  }

  @Override
  public boolean isSegmentIsolationSupported() {
    return true;
  }

  @Override
  public boolean isSnapshotIsolationSupported() {
    return true;
  }

  @Override
  public synchronized void close() throws IOException {
    if (storage != null) {
      storage.close();
      storage = null;
    }
  }
}
