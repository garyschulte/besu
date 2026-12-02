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

import org.hyperledger.besu.plugin.BesuPlugin;
import org.hyperledger.besu.plugin.ServiceManager;
import org.hyperledger.besu.plugin.services.StorageService;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Registers the page store as a key value storage, selected with --key-value-storage=pagestore. */
public class PageStorePlugin implements BesuPlugin {
  private static final Logger LOG = LoggerFactory.getLogger(PageStorePlugin.class);
  private PageStoreKeyValueStorageFactory factory;

  @Override
  public void register(final ServiceManager context) {
    context
        .getService(StorageService.class)
        .ifPresentOrElse(
            service -> {
              factory =
                  new PageStoreKeyValueStorageFactory(
                      service.getAllSegmentIdentifiers(),
                      PageStoreKeyValueStorageFactory.configFromSystemProperties());
              service.registerKeyValueStorage(factory);
            },
            () -> LOG.error("Failed to register the page store: no StorageService"));
  }

  @Override
  public void start() {}

  @Override
  public void stop() {
    if (factory != null) {
      try {
        factory.close();
      } catch (final IOException e) {
        LOG.error("Failed to close the page store", e);
      }
    }
  }
}
