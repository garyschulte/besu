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

/** A position in the keys of one tree at one version, in increasing key order. */
public interface KeyCursor {
  boolean isValid();

  /** Positions at the first key >= key. */
  KeyCursor seekGE(byte[] key);

  /** Positions at the last key <= key. */
  KeyCursor seekLE(byte[] key);

  KeyCursor first();

  KeyCursor last();

  void next();

  void prev();

  byte[] key();

  byte[] value();

  /** Compares the current key with the given key. */
  int compareKeyTo(byte[] other);
}
