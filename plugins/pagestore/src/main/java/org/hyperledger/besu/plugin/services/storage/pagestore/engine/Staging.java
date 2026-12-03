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

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Pages written by one commit (or one bulk load), built in memory and written to the file in one
 * pass, contiguous pages in one write. Nothing reads a staged page from the file before {@link
 * #flush()}: the pages are not reachable from a published root until then.
 *
 * <p>Not thread safe.
 */
final class Staging {
  private static final int BUFFER_BYTES = 8 << 20;

  private final PageFile file;
  private final int pageSize;
  private final List<byte[]> buffers = new ArrayList<>();
  private int currentBuffer = -1;
  private int currentOffset;

  // staged runs: first page, buffer index, offset in the buffer, number of pages
  private long[] pids = new long[1024];
  private int[] bufferOf = new int[1024];
  private int[] offsetOf = new int[1024];
  private int[] pagesOf = new int[1024];
  private int count;
  private long stagedPages;

  Staging(final PageFile file) {
    this.file = file;
    this.pageSize = file.pageSize();
  }

  long stagedPages() {
    return stagedPages;
  }

  /** A zeroed-or-stale buffer for pages [pid, pid + n), written by flush. */
  MemorySegment stage(final long pid, final int n) {
    final int bytes = n * pageSize;
    final int b;
    final int off;
    if (bytes > BUFFER_BYTES) {
      // a large value: a buffer of its own, dropped after the flush
      buffers.add(new byte[bytes]);
      b = buffers.size() - 1;
      off = 0;
    } else {
      if (currentBuffer < 0 || currentOffset + bytes > BUFFER_BYTES) {
        currentBuffer = nextBuffer(currentBuffer);
        currentOffset = 0;
      }
      b = currentBuffer;
      off = currentOffset;
      currentOffset += bytes;
    }
    if (count == pids.length) {
      final int grown = count * 2;
      pids = Arrays.copyOf(pids, grown);
      bufferOf = Arrays.copyOf(bufferOf, grown);
      offsetOf = Arrays.copyOf(offsetOf, grown);
      pagesOf = Arrays.copyOf(pagesOf, grown);
    }
    pids[count] = pid;
    bufferOf[count] = b;
    offsetOf[count] = off;
    pagesOf[count] = n;
    count++;
    stagedPages += n;
    return MemorySegment.ofArray(buffers.get(b)).asSlice(off, bytes);
  }

  private int nextBuffer(final int after) {
    // reuse the regular sized buffers kept from earlier commits
    for (int i = after + 1; i < buffers.size(); i++) {
      if (buffers.get(i).length == BUFFER_BYTES) {
        return i;
      }
    }
    buffers.add(new byte[BUFFER_BYTES]);
    return buffers.size() - 1;
  }

  /** The staged page pid, or null when it is not staged (rarely used: a linear search). */
  MemorySegment staged(final long pid) {
    for (int i = count - 1; i >= 0; i--) {
      if (pid >= pids[i] && pid < pids[i] + pagesOf[i]) {
        final int off = offsetOf[i] + (int) (pid - pids[i]) * pageSize;
        return MemorySegment.ofArray(buffers.get(bufferOf[i])).asSlice(off, pageSize);
      }
    }
    return null;
  }

  /** Writes every staged page to the file, contiguous ones together, and starts over. */
  void flush() {
    flush(true);
  }

  /**
   * Writes every staged page out. With reuse, the buffers serve the next pages: only once the
   * operation that staged them is over, as it may still hold slices of its staged pages. A flush in
   * the middle of an operation passes false: the buffers are let go, and slices still in use keep
   * them alive.
   */
  void flush(final boolean reuse) {
    if (count == 0) {
      return;
    }
    final Integer[] order = new Integer[count];
    for (int i = 0; i < count; i++) {
      order[i] = i;
    }
    Arrays.sort(order, (a, b) -> Long.compare(pids[a], pids[b]));
    int i = 0;
    while (i < count) {
      final int first = order[i];
      long nextPid = pids[first] + pagesOf[first];
      int nextOff = offsetOf[first] + pagesOf[first] * pageSize;
      int j = i + 1;
      // extend the run while the next pages follow both in the file and in the same buffer
      while (j < count) {
        final int r = order[j];
        if (pids[r] != nextPid || bufferOf[r] != bufferOf[first] || offsetOf[r] != nextOff) {
          break;
        }
        nextPid += pagesOf[r];
        nextOff += pagesOf[r] * pageSize;
        j++;
      }
      file.write(
          pids[first], buffers.get(bufferOf[first]), offsetOf[first], nextOff - offsetOf[first]);
      i = j;
    }
    if (reuse) {
      // drop the oversized buffers, keep the regular ones for the next commit
      buffers.removeIf(b -> b.length != BUFFER_BYTES);
      if (buffers.size() > 16) {
        buffers.subList(16, buffers.size()).clear();
      }
    } else {
      buffers.clear();
    }
    count = 0;
    stagedPages = 0;
    currentBuffer = -1;
    currentOffset = 0;
  }
}
