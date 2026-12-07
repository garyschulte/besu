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
import java.util.Comparator;

/** Operations buffered for one commit, per tree. The last operation on a key wins. */
public final class Batch {
  private static final Comparator<Op> BY_KEY = (a, b) -> Arrays.compareUnsigned(a.key, b.key);

  private record Op(byte[] key, byte[] val) {}

  private Op[][] ops;
  private int[] sizes;
  private int total;

  public Batch(final int trees) {
    ops = new Op[trees][];
    sizes = new int[trees];
  }

  public void put(final int tree, final byte[] key, final byte[] value) {
    if (key.length > Pages.MAX_KEY) {
      throw new IllegalArgumentException("key longer than " + Pages.MAX_KEY + " bytes");
    }
    add(tree, new Op(key, value));
  }

  public void delete(final int tree, final byte[] key) {
    add(tree, new Op(key, null));
  }

  private void add(final int tree, final Op op) {
    Op[] arr = ops[tree];
    if (arr == null) {
      arr = ops[tree] = new Op[16];
    } else if (sizes[tree] == arr.length) {
      arr = ops[tree] = Arrays.copyOf(arr, arr.length * 2);
    }
    arr[sizes[tree]++] = op;
    total++;
  }

  /** Appends the operations of another batch, which then win over this one's on equal keys. */
  public void addAll(final Batch other) {
    for (int t = 0; t < other.ops.length; t++) {
      for (int i = 0; i < other.sizes[t]; i++) {
        add(t, other.ops[t][i]);
      }
    }
  }

  /** Replaces the values of the flagged trees by their encoded form. */
  void encode(final byte[] codecs) {
    for (int t = 0; t < ops.length && t < codecs.length; t++) {
      if (codecs[t] == ValueCodec.NONE || sizes[t] == 0) {
        continue;
      }
      final Op[] arr = ops[t];
      for (int i = 0; i < sizes[t]; i++) {
        if (arr[i].val != null) {
          arr[i] = new Op(arr[i].key, ValueCodec.encode(codecs[t], arr[i].val));
        }
      }
    }
  }

  public boolean isEmpty() {
    return total == 0;
  }

  public int size() {
    return total;
  }

  public void clear() {
    Arrays.fill(ops, null);
    Arrays.fill(sizes, 0);
    total = 0;
  }

  int trees() {
    return ops.length;
  }

  /** Sorted, de-duplicated ops of a tree, or null when the tree has none. */
  BTree.Ops sorted(final int tree) {
    final int n = sizes[tree];
    if (n == 0) {
      return null;
    }
    final Op[] arr = ops[tree];
    // stable: equal keys keep their order, the last one wins
    Arrays.sort(arr, 0, n, BY_KEY);
    final byte[][] keys = new byte[n][];
    final byte[][] vals = new byte[n][];
    int out = 0;
    for (int i = 0; i < n; i++) {
      if (i + 1 < n && Arrays.equals(arr[i].key, arr[i + 1].key)) {
        continue;
      }
      keys[out] = arr[i].key;
      vals[out] = arr[i].val;
      out++;
    }
    return new BTree.Ops(keys, vals, out);
  }
}
