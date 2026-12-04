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

import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.BRANCH;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.BYTE;

import java.lang.foreign.MemorySegment;

/**
 * A position in one version of a tree. The caller keeps that version pinned while it uses the
 * cursor. For a branch level the index is the child index (-1 for the leftmost child), for the leaf
 * level the entry index.
 */
public final class Cursor implements KeyCursor {
  private final BTree tree;
  private final PageFile file;
  private final long root;
  private long[] pids = new long[12];
  private int[] idx = new int[12];
  private int depth = -1; // index of the leaf level, -1 when unpositioned
  private boolean valid;

  private final boolean encoded;

  public Cursor(final BTree tree, final long root) {
    this(tree, root, false);
  }

  public Cursor(final BTree tree, final long root, final boolean encoded) {
    this.tree = tree;
    this.file = tree.file();
    this.root = root;
    this.encoded = encoded;
  }

  @Override
  public boolean isValid() {
    return valid;
  }

  private void push(final int level, final long pid, final int i) {
    if (level == pids.length) {
      pids = java.util.Arrays.copyOf(pids, level * 2);
      idx = java.util.Arrays.copyOf(idx, level * 2);
    }
    pids[level] = pid;
    idx[level] = i;
  }

  /** Positions at the first key >= key. */
  @Override
  public Cursor seekGE(final byte[] key) {
    if (!descend(key)) {
      return this;
    }
    final MemorySegment s = file.segment(pids[depth]);
    final long p = file.offset(pids[depth]);
    int i = Pages.leafSearch(s, p, key);
    if (i < 0) {
      i = -i - 1;
    }
    idx[depth] = i;
    valid = true;
    if (i >= Pages.count(s, p)) {
      nextLeaf();
    }
    return this;
  }

  /** Positions at the last key <= key. */
  @Override
  public Cursor seekLE(final byte[] key) {
    if (!descend(key)) {
      return this;
    }
    final MemorySegment s = file.segment(pids[depth]);
    final long p = file.offset(pids[depth]);
    int i = Pages.leafSearch(s, p, key);
    if (i < 0) {
      i = -i - 2;
    }
    idx[depth] = i;
    valid = true;
    if (i < 0) {
      prevLeaf();
    }
    return this;
  }

  @Override
  public Cursor first() {
    valid = false;
    if (root == 0) {
      return this;
    }
    depth = -1;
    descendEdge(0, root, true);
    valid = true;
    skipEmptyForward();
    return this;
  }

  @Override
  public Cursor last() {
    valid = false;
    if (root == 0) {
      return this;
    }
    descendEdge(0, root, false);
    valid = true;
    skipEmptyBackward();
    return this;
  }

  private boolean descend(final byte[] key) {
    valid = false;
    if (root == 0) {
      return false;
    }
    final int h = Pages.head(key);
    long pid = root;
    int level = 0;
    while (true) {
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      if (s.get(BYTE, p) == BRANCH) {
        final int i = Pages.branchSearch(s, p, key, h);
        push(level++, pid, i);
        pid = Pages.branchChild(s, p, i);
      } else {
        push(level, pid, 0);
        depth = level;
        return true;
      }
    }
  }

  /** Descends from (level, pid) to the leftmost or rightmost leaf. */
  private void descendEdge(final int startLevel, final long startPid, final boolean left) {
    long pid = startPid;
    int level = startLevel;
    while (true) {
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      final int cnt = Pages.count(s, p);
      if (s.get(BYTE, p) == BRANCH) {
        final int i = left ? -1 : cnt - 1;
        push(level++, pid, i);
        pid = Pages.branchChild(s, p, i);
      } else {
        push(level, pid, left ? 0 : cnt - 1);
        depth = level;
        return;
      }
    }
  }

  @Override
  public void next() {
    idx[depth]++;
    skipEmptyForward();
  }

  @Override
  public void prev() {
    idx[depth]--;
    skipEmptyBackward();
  }

  private void skipEmptyForward() {
    final MemorySegment s = file.segment(pids[depth]);
    if (idx[depth] >= Pages.count(s, file.offset(pids[depth]))) {
      nextLeaf();
    }
  }

  private void skipEmptyBackward() {
    if (idx[depth] < 0) {
      prevLeaf();
    }
  }

  private void nextLeaf() {
    while (true) {
      int level = depth - 1;
      while (level >= 0) {
        final MemorySegment s = file.segment(pids[level]);
        final long p = file.offset(pids[level]);
        if (idx[level] + 1 < Pages.count(s, p)) {
          idx[level]++;
          descendEdge(level + 1, Pages.branchChild(s, p, idx[level]), true);
          break;
        }
        level--;
      }
      if (level < 0) {
        valid = false;
        return;
      }
      final MemorySegment s = file.segment(pids[depth]);
      if (Pages.count(s, file.offset(pids[depth])) > 0) {
        return;
      }
    }
  }

  private void prevLeaf() {
    while (true) {
      int level = depth - 1;
      while (level >= 0) {
        if (idx[level] - 1 >= -1) {
          idx[level]--;
          final MemorySegment s = file.segment(pids[level]);
          final long p = file.offset(pids[level]);
          descendEdge(level + 1, Pages.branchChild(s, p, idx[level]), false);
          break;
        }
        level--;
      }
      if (level < 0) {
        valid = false;
        return;
      }
      if (idx[depth] >= 0) {
        return;
      }
    }
  }

  @Override
  public byte[] key() {
    final long pid = pids[depth];
    return tree.readKey(file.segment(pid), file.offset(pid), idx[depth]);
  }

  @Override
  public byte[] value() {
    final long pid = pids[depth];
    final byte[] stored = tree.readValue(file.segment(pid), file.offset(pid), idx[depth]);
    return encoded ? ValueCodec.decode(stored) : stored;
  }

  /** Compares the current key with the given key without copying it. */
  @Override
  public int compareKeyTo(final byte[] other) {
    final long pid = pids[depth];
    final MemorySegment s = file.segment(pid);
    final long p = file.offset(pid);
    return -Pages.compareLeafKey(other, s, p, idx[depth]);
  }
}
