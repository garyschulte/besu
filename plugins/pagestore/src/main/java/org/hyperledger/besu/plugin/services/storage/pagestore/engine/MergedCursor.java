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

import java.util.Arrays;

/**
 * A cursor over a tree's buffered runs and its pages together: the keys of all of them, each with
 * the value of the newest source that holds it, without the keys whose newest operation is a
 * delete.
 *
 * <p>Moving forward, every source is positioned at its first key >= the current one; moving
 * backward, at its last key <= the current one. A change of direction positions them again.
 */
final class MergedCursor implements KeyCursor {
  private static final int TREE = -2;
  private static final int NONE = -1;

  private final BTree.Ops[] runs; // newest first
  private final int[] pos;
  // the oldest sources: the pages, and trees not in them yet, none holding a key another holds
  private final Cursor[] trees;
  private final boolean encoded;

  private boolean valid;
  private boolean forward = true;
  private byte[] key;
  private byte[] value; // as stored, for a run's entry
  private boolean valueFromTree;
  private int valueTree;

  MergedCursor(final BTree.Ops[] runs, final Cursor tree, final boolean encoded) {
    this(runs, new Cursor[] {tree}, encoded);
  }

  MergedCursor(final BTree.Ops[] runs, final Cursor[] trees, final boolean encoded) {
    this.runs = runs;
    this.pos = new int[runs.length];
    this.trees = trees;
    this.encoded = encoded;
  }

  @Override
  public boolean isValid() {
    return valid;
  }

  @Override
  public KeyCursor seekGE(final byte[] k) {
    for (int i = 0; i < runs.length; i++) {
      final int s = Runs.search(runs[i], k);
      pos[i] = s >= 0 ? s : -s - 1;
    }
    for (final Cursor tree : trees) {
      tree.seekGE(k);
    }
    forward = true;
    settleForward();
    return this;
  }

  @Override
  public KeyCursor seekLE(final byte[] k) {
    for (int i = 0; i < runs.length; i++) {
      final int s = Runs.search(runs[i], k);
      pos[i] = s >= 0 ? s : -s - 2;
    }
    for (final Cursor tree : trees) {
      tree.seekLE(k);
    }
    forward = false;
    settleBackward();
    return this;
  }

  @Override
  public KeyCursor first() {
    Arrays.fill(pos, 0);
    for (final Cursor tree : trees) {
      tree.first();
    }
    forward = true;
    settleForward();
    return this;
  }

  @Override
  public KeyCursor last() {
    for (int i = 0; i < runs.length; i++) {
      pos[i] = runs[i].size() - 1;
    }
    for (final Cursor tree : trees) {
      tree.last();
    }
    forward = false;
    settleBackward();
    return this;
  }

  @Override
  public void next() {
    if (!valid) {
      return;
    }
    final byte[] at = key;
    if (!forward) {
      // every source to its first key > at
      for (int i = 0; i < runs.length; i++) {
        final int s = Runs.search(runs[i], at);
        pos[i] = s >= 0 ? s + 1 : -s - 1;
      }
      for (final Cursor tree : trees) {
        tree.seekGE(at);
        if (tree.isValid() && tree.compareKeyTo(at) == 0) {
          tree.next();
        }
      }
      forward = true;
    } else {
      stepPast(at, true);
    }
    settleForward();
  }

  @Override
  public void prev() {
    if (!valid) {
      return;
    }
    final byte[] at = key;
    if (forward) {
      // every source to its last key < at
      for (int i = 0; i < runs.length; i++) {
        final int s = Runs.search(runs[i], at);
        pos[i] = s >= 0 ? s - 1 : -s - 2;
      }
      for (final Cursor tree : trees) {
        tree.seekLE(at);
        if (tree.isValid() && tree.compareKeyTo(at) == 0) {
          tree.prev();
        }
      }
      forward = false;
    } else {
      stepPast(at, false);
    }
    settleBackward();
  }

  /** Moves every source positioned at k one entry on, in the given direction. */
  private void stepPast(final byte[] k, final boolean fwd) {
    for (int i = 0; i < runs.length; i++) {
      final int p = pos[i];
      if (p >= 0 && p < runs[i].size() && Arrays.equals(runs[i].keys()[p], k)) {
        pos[i] = fwd ? p + 1 : p - 1;
      }
    }
    for (final Cursor tree : trees) {
      if (tree.isValid() && tree.compareKeyTo(k) == 0) {
        if (fwd) {
          tree.next();
        } else {
          tree.prev();
        }
      }
    }
  }

  private void settleForward() {
    settle(true);
  }

  private void settleBackward() {
    settle(false);
  }

  /**
   * Makes the smallest (forward) or largest (backward) key of the sources current, skipping keys
   * whose newest operation is a delete.
   */
  private void settle(final boolean fwd) {
    while (true) {
      int best = NONE;
      byte[] bestKey = null;
      for (int i = 0; i < runs.length; i++) {
        final int p = pos[i];
        if (p < 0 || p >= runs[i].size()) {
          continue;
        }
        final byte[] k = runs[i].keys()[p];
        // strictly better only: on equal keys the newer run, seen first, wins
        if (best == NONE
            || (fwd
                ? Arrays.compareUnsigned(k, bestKey) < 0
                : Arrays.compareUnsigned(k, bestKey) > 0)) {
          best = i;
          bestKey = k;
        }
      }
      int bestTree = -1;
      for (int t = 0; t < trees.length; t++) {
        final Cursor tree = trees[t];
        if (!tree.isValid()) {
          continue;
        }
        final int c = best == NONE ? -1 : tree.compareKeyTo(bestKey);
        // on equal keys a run wins, and no two trees hold the same key
        if (best == NONE || (fwd ? c < 0 : c > 0)) {
          best = TREE;
          bestTree = t;
          bestKey = tree.key();
        }
      }
      if (best == NONE) {
        valid = false;
        key = null;
        value = null;
        return;
      }
      if (best == TREE) {
        valid = true;
        key = bestKey;
        valueFromTree = true;
        valueTree = bestTree;
        value = null;
        return;
      }
      final byte[] v = runs[best].vals()[pos[best]];
      if (v == null) {
        // deleted: hides the key in the older sources too
        stepPast(bestKey, fwd);
        continue;
      }
      valid = true;
      key = bestKey;
      valueFromTree = false;
      value = v;
      return;
    }
  }

  @Override
  public byte[] key() {
    return key;
  }

  @Override
  public byte[] value() {
    if (valueFromTree) {
      return trees[valueTree].value();
    }
    return encoded ? ValueCodec.decode(value) : value;
  }

  @Override
  public int compareKeyTo(final byte[] other) {
    return Arrays.compareUnsigned(key, other);
  }
}
