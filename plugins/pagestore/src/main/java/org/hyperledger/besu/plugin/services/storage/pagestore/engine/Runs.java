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
 * The committed operations of one tree that are not in its pages yet: sorted runs, newest first, a
 * null value standing for a delete. Immutable: a commit makes a new instance that shares the runs
 * it keeps, so a reader that holds an instance sees one version.
 *
 * <p>A new run is merged with the newest ones while they are no more than twice its size, which
 * keeps the number of runs logarithmic in the number of operations and the work per operation too.
 */
final class Runs {
  /** What {@link #find} returns for a key no run holds (identity, never a stored value). */
  static final byte[] MISSING = new byte[0];

  // per entry: the key and value arrays' headers and the references to them, roughly
  static final int ENTRY_OVERHEAD = 64;

  static final Runs EMPTY = new Runs(new BTree.Ops[0], 0, new BTree.Graft[0]);

  private final BTree.Ops[] runs;
  private final long bytes;
  // trees built apart, in commit order: when one was added, no run nor the pages held a key of its
  // range, so only the runs added after it can, and those are read first
  private final BTree.Graft[] grafts;

  private Runs(final BTree.Ops[] runs, final long bytes, final BTree.Graft[] grafts) {
    this.runs = runs;
    this.bytes = bytes;
    this.grafts = grafts;
  }

  boolean isEmpty() {
    return runs.length == 0 && grafts.length == 0;
  }

  int graftCount() {
    return grafts.length;
  }

  BTree.Graft graft(final int i) {
    return grafts[i];
  }

  /** These runs with a graft added. */
  Runs addGraft(final BTree.Graft g, final long graftBytes) {
    final BTree.Graft[] out = Arrays.copyOf(grafts, grafts.length + 1);
    out[grafts.length] = g;
    return new Runs(runs, bytes + graftBytes, out);
  }

  /** The graft whose range holds key, or null. */
  BTree.Graft graftFor(final byte[] key) {
    for (final BTree.Graft g : grafts) {
      if (Arrays.compareUnsigned(key, g.first()) >= 0
          && Arrays.compareUnsigned(key, g.last()) <= 0) {
        return g;
      }
    }
    return null;
  }

  /** Whether a run or a graft holds a key from first to last. */
  boolean overlaps(final byte[] first, final byte[] last) {
    for (final BTree.Ops run : runs) {
      final int i = search(run, first);
      if (i >= 0) {
        return true;
      }
      final int at = -i - 1;
      if (at < run.size() && Arrays.compareUnsigned(run.keys()[at], last) <= 0) {
        return true;
      }
    }
    for (final BTree.Graft g : grafts) {
      if (Arrays.compareUnsigned(g.last(), first) >= 0
          && Arrays.compareUnsigned(g.first(), last) <= 0) {
        return true;
      }
    }
    return false;
  }

  /** Heap held by the operations, roughly. */
  long bytes() {
    return bytes;
  }

  int runCount() {
    return runs.length;
  }

  /** Run i, 0 being the newest. */
  BTree.Ops run(final int i) {
    return runs[i];
  }

  static long bytesOf(final BTree.Ops ops) {
    long b = 0;
    for (int i = 0; i < ops.size(); i++) {
      b += ops.keys()[i].length + ENTRY_OVERHEAD;
      if (ops.vals()[i] != null) {
        b += ops.vals()[i].length;
      }
    }
    return b;
  }

  /** These runs with newer operations (sorted, one per key) on top. */
  Runs add(final BTree.Ops newer, final long newerBytes) {
    BTree.Ops run = newer;
    int keep = 0;
    while (keep < runs.length && runs[keep].size() <= 2 * run.size()) {
      run = merge(run, runs[keep]);
      keep++;
    }
    final BTree.Ops[] out = new BTree.Ops[runs.length - keep + 1];
    out[0] = run;
    System.arraycopy(runs, keep, out, 1, runs.length - keep);
    return new Runs(out, bytes + newerBytes, grafts);
  }

  /**
   * The value of key: the newest run's that holds it, null when that is a delete, or {@link
   * #MISSING} when no run holds it.
   */
  byte[] find(final byte[] key) {
    for (final BTree.Ops run : runs) {
      final int i = search(run, key);
      if (i >= 0) {
        return run.vals()[i];
      }
    }
    return MISSING;
  }

  /** All the operations as one run, the newest winning. */
  BTree.Ops merged() {
    if (runs.length == 0) {
      return new BTree.Ops(new byte[0][], new byte[0][], 0);
    }
    BTree.Ops acc = runs[runs.length - 1];
    for (int i = runs.length - 2; i >= 0; i--) {
      acc = merge(runs[i], acc);
    }
    return acc;
  }

  /** Index of key in run, or -(insertion point) - 1. */
  static int search(final BTree.Ops run, final byte[] key) {
    final byte[][] keys = run.keys();
    int lo = 0;
    int hi = run.size() - 1;
    while (lo <= hi) {
      final int mid = (lo + hi) >>> 1;
      final int c = Arrays.compareUnsigned(keys[mid], key);
      if (c < 0) {
        lo = mid + 1;
      } else if (c > 0) {
        hi = mid - 1;
      } else {
        return mid;
      }
    }
    return -(lo + 1);
  }

  /** One sorted run of both, newer winning on equal keys; deletes are kept. */
  static BTree.Ops merge(final BTree.Ops newer, final BTree.Ops older) {
    final int n = newer.size();
    final int m = older.size();
    final byte[][] keys = new byte[n + m][];
    final byte[][] vals = new byte[n + m][];
    int i = 0;
    int j = 0;
    int out = 0;
    while (i < n && j < m) {
      final int c = Arrays.compareUnsigned(newer.keys()[i], older.keys()[j]);
      if (c < 0) {
        keys[out] = newer.keys()[i];
        vals[out++] = newer.vals()[i++];
      } else if (c > 0) {
        keys[out] = older.keys()[j];
        vals[out++] = older.vals()[j++];
      } else {
        keys[out] = newer.keys()[i];
        vals[out++] = newer.vals()[i++];
        j++;
      }
    }
    while (i < n) {
      keys[out] = newer.keys()[i];
      vals[out++] = newer.vals()[i++];
    }
    while (j < m) {
      keys[out] = older.keys()[j];
      vals[out++] = older.vals()[j++];
    }
    return new BTree.Ops(keys, vals, out);
  }
}
