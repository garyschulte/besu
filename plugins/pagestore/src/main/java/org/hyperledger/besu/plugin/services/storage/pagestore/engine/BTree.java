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
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.BRANCH_SLOT;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.BYTE;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.HDR;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.INT;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.LEAF;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.LEAF_SLOT;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.LEN_MASK;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.LONG;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.OVERFLOW_BIT;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.SHORT;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.TAIL_BIT;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Copy-on-write B+tree over a {@link PageFile}. Reads take a root page id and never lock. Writes
 * ({@link #apply}) merge a sorted batch into a tree and return the new root, writing every changed
 * page anew and handing the replaced ones to the {@link Alloc}.
 */
public final class BTree {

  /** Page allocation used by writers. */
  public interface Alloc {
    long allocate(int pages);

    /**
     * Frees pages [pid, pid + pages), or, for a place in the blob log (see {@link
     * BlobLog#BLOB_BIT}), the value of that many bytes there.
     */
    void free(long pid, int pages);

    /** Whether large values written through this go to the blob log, not to overflow pages. */
    default boolean blobs() {
      return false;
    }

    /** Appends a large value to the blob log and returns its place. */
    default long appendBlob(final byte[] value) {
      throw new UnsupportedOperationException();
    }

    /** Whether {@link #appendBlob} works here, whatever {@link #blobs} says of new values. */
    default boolean hasBlobLog() {
      return false;
    }

    /**
     * Allocates n contiguous pages that end at or below limit, or returns -1 and allocates nothing:
     * for moves, which gain nothing from pages past it.
     */
    default long allocateBelow(final int pages, final long limit) {
      return allocate(pages);
    }

    /** The buffer to build pages [pid, pid + pages) in; written to the file before publishing. */
    MemorySegment stage(long pid, int pages);

    /** A page built in this write and not written to the file yet, or null. */
    MemorySegment staged(long pid);

    /**
     * Called where no staged page is still being filled: before a leaf or branch page is begun
     * (filling a leaf may stage its overflow pages meanwhile). The pages staged so far may be
     * written out here.
     */
    default void safePoint() {}
  }

  /** A sorted, de-duplicated batch for one tree. A null value deletes the key. */
  public record Ops(byte[][] keys, byte[][] vals, int size) {}

  /** A subtree produced by a write, with the smallest key it may hold (null: inherited). */
  record Node(byte[] sep, long pid) {}

  private static final List<Node> EMPTY = List.of();

  private final PageFile file;
  private final int pageSize;
  private final int pageShift;
  private final int maxInline;
  // where the large values of some trees are kept, in place of overflow pages; null: nowhere
  BlobLog blobs;

  public BTree(final PageFile file) {
    this.file = file;
    this.pageSize = file.pageSize();
    this.pageShift = file.pageShift();
    // values up to about half a page live in the leaves, packed with their neighbours; only larger
    // ones get pages of their own (rounded up to whole pages). A leaf still holds at least two
    // entries with the longest keys.
    this.maxInline =
        Math.min(
            Pages.MAX_INLINE,
            Integer.getInteger("pagestore.maxInline", (pageSize - Pages.HDR) / 2 - 64));
    final int ps = pageSize;
    this.leafBuf =
        ThreadLocal.withInitial(() -> java.lang.foreign.Arena.ofAuto().allocate(ps, 4096));
    this.writeBuf =
        ThreadLocal.withInitial(() -> java.lang.foreign.Arena.ofAuto().allocate(ps, 4096));
  }

  public PageFile file() {
    return file;
  }

  // =====================================================================================
  // reads
  // =====================================================================================

  // -------------------------------------------------------------------------------------
  // Point reads descend the branch levels through the mapping (branch pages are few and hot)
  // and read the leaf with pread into a per-thread buffer: a leaf is usually cold, and a cold
  // read through pread costs a fraction of a page fault through the mapping on macOS.
  // All leaves of a tree are at the same depth; the height is cached per root.
  // -------------------------------------------------------------------------------------

  private static final boolean PREAD_LEAVES =
      !"false".equals(System.getProperty("pagestore.preadLeaves"));
  private final long[] heights = new long[256]; // root << 8 | height, racy but self-checking
  private final ThreadLocal<MemorySegment> leafBuf;
  // the leaf a writer rewrites, read with pread: a mmap fault would read ahead pages it never needs
  private final ThreadLocal<MemorySegment> writeBuf;

  private int height(final long root) {
    final int slot = (int) (root ^ (root >>> 17)) & 255;
    final long e = heights[slot];
    if (e >>> 8 == root) {
      return (int) (e & 0xFF);
    }
    return measuredHeight(root);
  }

  /**
   * The height of the tree at root, counted from its pages and not taken from the cache: a page
   * that was the root of one tree may become the root of another of a different height, which
   * readers notice and writers that go by the height must not meet.
   */
  private int measuredHeight(final long root) {
    final int slot = (int) (root ^ (root >>> 17)) & 255;
    int h = 1;
    long pid = root;
    while (true) {
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      if (s.get(BYTE, p) != BRANCH) {
        break;
      }
      pid = Pages.branchChild(s, p, -1);
      h++;
    }
    heights[slot] = root << 8 | h;
    return h;
  }

  /**
   * Brings the leaf that holds or would hold key into the page cache, unless it is page skip, and
   * returns its page id (0 for an empty tree). For a writer that is about to rewrite many leaves
   * one after the other: several threads reading ahead keep the disk busy with more than one read.
   */
  public long prefetch(final long root, final byte[] key, final long skip) {
    if (root == 0) {
      return 0;
    }
    long pid = root;
    int depth = height(root);
    while (depth > 1) {
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      if (s.get(BYTE, p) != BRANCH) {
        return pid; // the height was off: a leaf, read through the mapping already
      }
      pid = Pages.branchChild(s, p, Pages.branchSearch(s, p, key));
      depth--;
    }
    if (pid != skip) {
      file.read(pid, leafBuf.get(), pageSize);
    }
    return pid;
  }

  /**
   * The leaf page pid, read with pread into this thread's buffer (offset 0), or null if it is not a
   * leaf after all.
   */
  private MemorySegment readLeaf(final long pid) {
    final MemorySegment b = leafBuf.get();
    file.read(pid, b, pageSize);
    return b.get(BYTE, 0) == BRANCH ? null : b;
  }

  public byte[] get(final long root, final byte[] key) {
    if (root == 0) {
      return null;
    }
    long pid = root;
    final PageFile f = file;
    int depth = PREAD_LEAVES ? height(root) : Integer.MAX_VALUE;
    while (true) {
      if (depth == 1) {
        final MemorySegment b = readLeaf(pid);
        if (b != null) {
          final int i = Pages.leafSearch(b, 0, key);
          return i < 0 ? null : readValue(b, 0, i);
        }
        depth = Integer.MAX_VALUE; // the height was off: descend through the mapping
      }
      final MemorySegment s = f.segment(pid);
      final long p = f.offset(pid);
      if (s.get(BYTE, p) == BRANCH) {
        pid = Pages.branchChild(s, p, Pages.branchSearch(s, p, key));
        depth--;
        continue;
      }
      final int i = Pages.leafSearch(s, p, key);
      return i < 0 ? null : readValue(s, p, i);
    }
  }

  public boolean contains(final long root, final byte[] key) {
    if (root == 0) {
      return false;
    }
    long pid = root;
    int depth = PREAD_LEAVES ? height(root) : Integer.MAX_VALUE;
    while (true) {
      if (depth == 1) {
        final MemorySegment b = readLeaf(pid);
        if (b != null) {
          return Pages.leafSearch(b, 0, key) >= 0;
        }
        depth = Integer.MAX_VALUE;
      }
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      if (s.get(BYTE, p) == BRANCH) {
        pid = Pages.branchChild(s, p, Pages.branchSearch(s, p, key));
        depth--;
        continue;
      }
      return Pages.leafSearch(s, p, key) >= 0;
    }
  }

  byte[] readKey(final MemorySegment s, final long p, final int i) {
    final long k = Pages.leafKeyAt(s, p, i);
    final int len = Pages.leafKeyLen(s, p, i);
    final int pl = Pages.prefixLen(s, p);
    final byte[] out = new byte[pl + len];
    if (pl > 0) {
      MemorySegment.copy(s, BYTE, p + Pages.prefixOff(s, p), out, 0, pl);
    }
    MemorySegment.copy(s, BYTE, k, out, pl, len);
    return out;
  }

  /** Absolute offset of the value info of leaf entry i. */
  static long infoAt(final MemorySegment s, final long p, final int i) {
    return Pages.leafKeyAt(s, p, i) + Pages.leafKeyLen(s, p, i);
  }

  byte[] readValue(final MemorySegment s, final long p, final int i) {
    final long vi = infoAt(s, p, i);
    final int info = Pages.readInfo(s, vi);
    final long c = vi + Pages.infoSize(info);
    if ((info & OVERFLOW_BIT) != 0) {
      final byte[] out = readOverflow(s.get(LONG, c), info & LEN_MASK, pagesOf(info));
      final int tail = tailOf(info);
      if (tail > 0) {
        MemorySegment.copy(s, BYTE, c + 8, out, out.length - tail, tail);
      }
      return out;
    }
    return Pages.copyBytes(s, c, info);
  }

  /** A value of len bytes whose first bytes are in pages overflow pages from firstPid. */
  byte[] readOverflow(final long firstPid, final int len, final int pages) {
    if (BlobLog.isBlob(firstPid)) {
      return blobs.read(firstPid, len);
    }
    final byte[] out = new byte[len];
    final int inPages = Math.min(len, pages << pageShift);
    if (PREAD_LEAVES) {
      // one pread per chunk the run lies in, instead of a fault per page
      try (java.lang.foreign.Arena a = java.lang.foreign.Arena.ofConfined()) {
        final MemorySegment buf = a.allocate(inPages);
        int done = 0;
        long pid = firstPid;
        while (done < inPages) {
          final long leftInChunk = file.pagesPerChunk() - (pid % file.pagesPerChunk());
          final int n = (int) Math.min(inPages - done, leftInChunk << pageShift);
          file.read(pid, buf.asSlice(done, n), n);
          done += n;
          pid += (n + pageSize - 1) >>> pageShift;
        }
        MemorySegment.copy(buf, BYTE, 0, out, 0, inPages);
      }
      return out;
    }
    int done = 0;
    long pid = firstPid;
    while (done < inPages) {
      final int n = Math.min(pageSize, inPages - done);
      MemorySegment.copy(file.segment(pid), BYTE, file.offset(pid), out, done, n);
      done += n;
      pid++;
    }
    return out;
  }

  // =====================================================================================
  // writes
  // =====================================================================================

  /** Applies a sorted batch to the tree at root and returns the new root (0: empty tree). */
  public long apply(final long root, final Ops ops, final Alloc alloc) {
    if (ops.size() == 0) {
      return root;
    }
    final Writer w = new Writer(alloc);
    final List<Node> res =
        root == 0
            ? w.applyLeaf(0, null, 0, ops, 0, ops.size())
            : w.applyNode(root, ops, 0, ops.size());
    if (res.size() == 1 && res.get(0).pid == root) {
      return root;
    }
    return w.finishRoot(res);
  }

  /**
   * A tree built apart from the others, with the keys from first to last, to be put into another
   * tree as it is: its leaves become leaves of that tree, and only its branch pages go.
   */
  record Graft(byte[] first, byte[] last, long root, List<Node> leaves) {}

  /**
   * Puts the leaves of g into the tree at root, in place, and returns the new root, or -1 when the
   * tree holds a key from g.first to g.last, in which case nothing was written or freed. Only the
   * leaf g goes into and the branches above it are rewritten; g's branch pages are freed.
   */
  long graft(final long root, final Graft g, final Alloc alloc) {
    if (root == 0) {
      return g.root();
    }
    final Writer w = new Writer(alloc);
    final List<Node> res = w.graftNode(root, g);
    if (res == null) {
      return -1;
    }
    final long r = w.finishRoot(res);
    freeBranches(g.root(), alloc);
    return r;
  }

  /** Frees the branch pages of the tree at root, not its leaves. */
  private void freeBranches(final long root, final Alloc alloc) {
    final MemorySegment s = file.segment(root);
    final long p = file.offset(root);
    if (s.get(BYTE, p) != BRANCH) {
      return;
    }
    final int cnt = Pages.count(s, p);
    for (int i = -1; i < cnt; i++) {
      freeBranches(Pages.branchChild(s, p, i), alloc);
    }
    alloc.free(root, 1);
  }

  /** The smallest key of the subtree at pid. */
  private byte[] minKey(final long pid) {
    long at = pid;
    while (true) {
      final MemorySegment s = file.segment(at);
      final long p = file.offset(at);
      if (s.get(BYTE, p) != BRANCH) {
        return readKey(s, p, 0);
      }
      at = Pages.leftmost(s, p);
    }
  }

  /** Frees every page of the tree, overflow runs included. */
  public void freeTree(final long root, final Alloc alloc) {
    if (root == 0) {
      return;
    }
    final MemorySegment s = file.segment(root);
    final long p = file.offset(root);
    final int cnt = Pages.count(s, p);
    if (s.get(BYTE, p) == BRANCH) {
      for (int i = -1; i < cnt; i++) {
        freeTree(Pages.branchChild(s, p, i), alloc);
      }
    } else {
      for (int i = 0; i < cnt; i++) {
        final long vi = infoAt(s, p, i);
        final int info = Pages.readInfo(s, vi);
        if ((info & OVERFLOW_BIT) != 0) {
          freeRun(alloc, s.get(LONG, vi + 5), info);
        }
      }
    }
    alloc.free(root, 1);
  }

  // =====================================================================================
  // relocation: moving a tree's pages below a page limit, so that the file can be cut there
  // =====================================================================================

  /**
   * One pass of moving pages at or past {@link #limit} below it, over one or more trees. Moves stop
   * once the budgets are spent; what is left is moved by a later pass.
   */
  static final class Relocation {
    final long limit;
    // whether the subtree at a page is known to hold no page past the limit, and to mark it so
    final java.util.function.LongPredicate isClean;
    final java.util.function.LongConsumer markClean;
    // pages left to move, and leaves below the limit left to read for their overflow runs
    long movePages;
    long readLeaves;
    // per tree: read the leaves below the limit too, for overflow runs past it
    boolean scanLeaves;
    // results: pages moved, leaves read, leaves seen (counted only where a pass descends)
    long moved;
    long leavesRead;
    long leavesSeen;
    // pages of overflow runs past the limit left there, as no run of free pages below it fitted
    long stuck;
    // whether a budget ran out, or the store got busy, before the pass was over
    boolean cutShort;
    // whether the subtree just walked now holds no page past the limit
    private boolean lastClean;
    // asked every few pages: true stops the pass, as the store is busy
    java.util.function.BooleanSupplier preempt = () -> false;
    boolean preempted;
    private int sinceCheck;

    Relocation(
        final long limit,
        final long movePages,
        final long readLeaves,
        final java.util.function.LongPredicate isClean,
        final java.util.function.LongConsumer markClean) {
      this.limit = limit;
      this.movePages = movePages;
      this.readLeaves = readLeaves;
      this.isClean = isClean;
      this.markClean = markClean;
    }

    boolean spent() {
      if (movePages <= 0) {
        cutShort = true;
        return true;
      }
      if (++sinceCheck >= 32) {
        sinceCheck = 0;
        if (preempt.getAsBoolean()) {
          preempted = true;
          cutShort = true;
          movePages = 0;
          readLeaves = 0;
          return true;
        }
      }
      return false;
    }
  }

  /**
   * Moves the pages of the tree at root that lie at or past r.limit below it, as far as r's budgets
   * go, and returns the new root. A moved page is copied to a page the allocator hands out, and the
   * pages above it are copied too, as for any write: the old ones are freed through alloc, so
   * readers of older versions keep them. Overflow runs are moved with the leaf that refers to them;
   * leaves below the limit are read for them only with r.scanLeaves. Sets whether the whole tree
   * now lies below the limit, see {@link #relocatedClean}.
   */
  long relocate(final long root, final Relocation r, final Alloc alloc) {
    if (root == 0) {
      r.lastClean = true;
      return 0;
    }
    return relocateNode(root, measuredHeight(root) - 1, r, alloc);
  }

  /** Whether the tree the last {@link #relocate} walked lies wholly below the limit. */
  static boolean relocatedClean(final Relocation r) {
    return r.lastClean;
  }

  private long relocateNode(
      final long pid, final int level, final Relocation r, final Alloc alloc) {
    if (level == 0) {
      return relocateLeaf(pid, r, alloc);
    }
    if (pid < r.limit && r.isClean.test(pid)) {
      r.lastClean = true;
      return pid;
    }
    if (r.spent()) {
      r.lastClean = false;
      return pid;
    }
    final MemorySegment s = file.segment(pid);
    final long p = file.offset(pid);
    final int cnt = Pages.count(s, p);
    // the new page of each child that moved; 0 where it stayed (page 0 is a meta page, no child)
    long[] movedTo = null;
    boolean clean = true;
    for (int i = -1; i < cnt; i++) {
      final long c = Pages.branchChild(s, p, i);
      if (level == 1) {
        r.leavesSeen++;
      }
      final long nc = relocateNode(c, level - 1, r, alloc);
      clean &= r.lastClean;
      if (nc != c) {
        if (movedTo == null) {
          movedTo = new long[cnt + 1];
        }
        movedTo[i + 1] = nc;
      }
    }
    long out = pid;
    if (movedTo != null || pid >= r.limit) {
      // a child moved, so this page changes, or it lies past the limit itself: a new copy
      alloc.safePoint();
      out = alloc.allocate(1);
      final MemorySegment d = alloc.stage(out, 1);
      MemorySegment.copy(s, p, d, 0, pageSize);
      if (movedTo != null) {
        for (int i = -1; i < cnt; i++) {
          final long nc = movedTo[i + 1];
          if (nc != 0) {
            d.set(LONG, i < 0 ? 8 : Pages.branchSlot(0, i) + 8, nc);
          }
        }
      }
      alloc.free(pid, 1);
      r.moved++;
      r.movePages--;
      clean &= out < r.limit;
    }
    if (clean) {
      r.markClean.accept(out);
    }
    r.lastClean = clean;
    return out;
  }

  // in place of the first page of a run's new place: the value goes to the blob log
  private static final long TO_BLOB = -2;

  private long relocateLeaf(final long pid, final Relocation r, final Alloc alloc) {
    final boolean past = pid >= r.limit;
    if (!past && (!r.scanLeaves || r.isClean.test(pid))) {
      r.lastClean = true;
      return pid;
    }
    if (r.spent() || (!past && r.readLeaves <= 0)) {
      r.cutShort = true;
      r.lastClean = false;
      return pid;
    }
    final MemorySegment s = readLeaf(pid);
    if (s == null) {
      throw new IllegalStateException("page " + pid + " is not a leaf");
    }
    r.leavesRead++;
    if (!past) {
      r.readLeaves--;
    }
    final int cnt = Pages.count(s, 0);
    // the cells whose overflow runs reach past the limit
    int[] runs = null;
    int nRuns = 0;
    for (int i = 0; i < cnt; i++) {
      final long vi = infoAt(s, 0, i);
      final int info = Pages.readInfo(s, vi);
      if ((info & OVERFLOW_BIT) != 0) {
        final long first = s.get(LONG, vi + Pages.infoSize(info));
        if (!BlobLog.isBlob(first) && first + pagesOf(info) > r.limit) {
          if (runs == null) {
            runs = new int[cnt];
          }
          runs[nRuns++] = i;
        }
      }
    }
    if (!past && nRuns == 0) {
      r.markClean.accept(pid);
      r.lastClean = true;
      return pid;
    }
    // room below the limit for the runs first: a run moved past it again would only be moved
    // again by the next pass. A run needs its pages in a row, which free pages scattered by
    // copy-on-write may never offer: one that finds no room goes to the blob log, which takes a
    // value of any length (TO_BLOB), or, without one, stays where it is for now.
    final long[] tos = new long[nRuns];
    int placed = 0;
    for (int k = 0; k < nRuns; k++) {
      final int info = Pages.readInfo(s, infoAt(s, 0, runs[k]));
      tos[k] = alloc.allocateBelow(pagesOf(info), r.limit);
      if (tos[k] < 0 && alloc.hasBlobLog()) {
        tos[k] = TO_BLOB;
      }
      if (tos[k] == -1) {
        r.stuck += pagesOf(info);
      } else {
        placed++;
      }
    }
    if (!past && placed == 0) {
      r.lastClean = false;
      return pid;
    }
    alloc.safePoint();
    final long out = alloc.allocate(1);
    final MemorySegment d = alloc.stage(out, 1);
    MemorySegment.copy(s, 0, d, 0, pageSize);
    boolean clean = out < r.limit;
    for (int k = 0; k < nRuns; k++) {
      if (tos[k] == -1) {
        clean = false;
        continue;
      }
      final long vi = infoAt(s, 0, runs[k]);
      final int info = Pages.readInfo(s, vi);
      final long at = vi + Pages.infoSize(info);
      final long first = s.get(LONG, at);
      final int pages = pagesOf(info);
      if (tos[k] == TO_BLOB) {
        // the whole value, its tail in the cell included: the cell keeps its shape, and a reader
        // that copies the tail over the end of what it read from the log copies the same bytes
        d.set(LONG, at, alloc.appendBlob(readValue(s, 0, runs[k])));
        alloc.free(first, pages);
        r.moved += pages;
        r.movePages -= pages;
        continue;
      }
      final long to = tos[k];
      final MemorySegment run = alloc.stage(to, pages);
      for (int j = 0; j < pages; j++) {
        MemorySegment.copy(
            file.segment(first + j), file.offset(first + j), run, (long) j << pageShift, pageSize);
      }
      d.set(LONG, at, to);
      alloc.free(first, pages);
      r.moved += pages;
      r.movePages -= pages;
      clean &= to + pages <= r.limit;
    }
    alloc.free(pid, 1);
    r.moved++;
    r.movePages--;
    if (clean && r.scanLeaves) {
      r.markClean.accept(out);
    }
    r.lastClean = clean;
    return out;
  }

  /** Whether any of n leaves picked at random holds a value in overflow pages. */
  boolean sampleOverflow(final long root, final int n, final java.util.Random rnd) {
    if (root == 0) {
      return false;
    }
    for (int k = 0; k < n; k++) {
      long pid = root;
      while (true) {
        final MemorySegment s = file.segment(pid);
        final long p = file.offset(pid);
        final int cnt = Pages.count(s, p);
        if (s.get(BYTE, p) == BRANCH) {
          pid = Pages.branchChild(s, p, rnd.nextInt(cnt + 1) - 1);
          continue;
        }
        for (int i = 0; i < cnt; i++) {
          final long vi = infoAt(s, p, i);
          final int info = Pages.readInfo(s, vi);
          // values in the blob log take no pages
          if ((info & OVERFLOW_BIT) != 0
              && !BlobLog.isBlob(s.get(LONG, vi + Pages.infoSize(info)))) {
            return true;
          }
        }
        break;
      }
    }
    return false;
  }

  /** Page and fill statistics of a tree, for space analysis. */
  public static final class TreeStats {
    public long leafPages;
    public long branchPages;
    public long overflowPages;
    public long blobValues;
    public long blobBytes;
    public long entries;
    public long leafUsedBytes;
    public long branchUsedBytes;
    public long overflowValueBytes;
    public int depth;

    @Override
    public String toString() {
      final double leafFill =
          leafPages == 0 ? 0 : leafUsedBytes / (double) (leafPages * pageSizeHint);
      final double branchFill =
          branchPages == 0 ? 0 : branchUsedBytes / (double) (branchPages * pageSizeHint);
      final double ovfFill =
          overflowPages == 0 ? 0 : overflowValueBytes / (double) (overflowPages * pageSizeHint);
      return String.format(
          "entries=%,d depth=%d leaves=%,d (fill %.0f%%) branches=%,d (fill %.0f%%) overflow=%,d (fill %.0f%%) total=%.1f MiB",
          entries,
          depth,
          leafPages,
          leafFill * 100,
          branchPages,
          branchFill * 100,
          overflowPages,
          ovfFill * 100,
          (leafPages + branchPages + overflowPages) * (double) pageSizeHint / (1 << 20));
    }

    int pageSizeHint;
  }

  /**
   * Reads every branch page of the tree at root through the mapping and returns how many there are,
   * or fewer if stop turned true. The kernel keeps a mapped page it saw read since it last looked,
   * so a tree walked often enough keeps its branches in memory, and a read of it waits for the disk
   * only at its leaf. The root must be of a pinned state.
   */
  long touchBranches(final long root, final java.util.function.BooleanSupplier stop) {
    return root == 0 ? 0 : touchBranches(root, measuredHeight(root), stop);
  }

  private long touchBranches(
      final long pid, final int depth, final java.util.function.BooleanSupplier stop) {
    if (depth <= 1 || stop.getAsBoolean()) {
      return 0;
    }
    final MemorySegment s = file.segment(pid);
    final long p = file.offset(pid);
    if (s.get(BYTE, p) != BRANCH) {
      return 0;
    }
    long n = 1;
    if (depth > 2) {
      // the children are branches too; those of a branch above the leaves are not read
      final int cnt = Pages.count(s, p);
      for (int i = -1; i < cnt; i++) {
        n += touchBranches(Pages.branchChild(s, p, i), depth - 1, stop);
      }
    }
    return n;
  }

  public TreeStats analyze(final long root) {
    final TreeStats st = new TreeStats();
    st.pageSizeHint = pageSize;
    if (root != 0) {
      analyze(root, 1, st);
    }
    return st;
  }

  private void analyze(final long pid, final int level, final TreeStats st) {
    final MemorySegment s = file.segment(pid);
    final long p = file.offset(pid);
    final int cnt = Pages.count(s, p);
    st.depth = Math.max(st.depth, level);
    if (s.get(BYTE, p) == BRANCH) {
      st.branchPages++;
      long used = HDR;
      for (int i = 0; i < cnt; i++) {
        used += BRANCH_SLOT + (s.get(SHORT, Pages.branchSlot(p, i) + 2) & 0xFFFF);
      }
      used += Pages.prefixLen(s, p);
      st.branchUsedBytes += used;
      for (int i = -1; i < cnt; i++) {
        analyze(Pages.branchChild(s, p, i), level + 1, st);
      }
      return;
    }
    st.leafPages++;
    st.entries += cnt;
    long used = HDR + Pages.prefixLen(s, p);
    for (int i = 0; i < cnt; i++) {
      final int klen = Pages.leafKeyLen(s, p, i);
      final long vi = infoAt(s, p, i);
      final int info = Pages.readInfo(s, vi);
      if ((info & OVERFLOW_BIT) != 0) {
        final int len = info & LEN_MASK;
        if (BlobLog.isBlob(s.get(LONG, vi + Pages.infoSize(info)))) {
          st.blobValues++;
          st.blobBytes += len;
        } else {
          st.overflowPages += pagesOf(info);
          st.overflowValueBytes += len - tailOf(info);
        }
      }
      used += LEAF_SLOT + cellBytes(klen, info);
    }
    st.leafUsedBytes += used;
  }

  int overflowPages(final int len) {
    return (len + pageSize - 1) >>> pageShift;
  }

  // ---- large values: full overflow pages, plus a tail kept in the cell when it fits ----

  /** Whether a new value of len bytes keeps its last partial page in the cell. */
  boolean tailInCell(final int len) {
    final int tail = len & (pageSize - 1);
    return len >= pageSize && tail > 0 && tail <= maxInline;
  }

  /** Overflow pages of a stored value, from its value info. */
  int pagesOf(final int info) {
    final int len = info & LEN_MASK;
    return (info & TAIL_BIT) != 0 ? len >>> pageShift : overflowPages(len);
  }

  /** Bytes of a value's tail in its cell, from its value info. */
  int tailOf(final int info) {
    return (info & TAIL_BIT) != 0 ? (info & LEN_MASK) & (pageSize - 1) : 0;
  }

  /** Bytes the value takes in its cell after the value info. */
  int cellValueBytes(final int info) {
    return (info & OVERFLOW_BIT) != 0 ? 8 + tailOf(info) : info;
  }

  /** Bytes of a cell with a key suffix of klen bytes and a value with that value info. */
  int cellBytes(final int klen, final int info) {
    return Pages.lenSize(klen) + klen + Pages.infoSize(info) + cellValueBytes(info);
  }

  /**
   * Value info of a new value of len bytes (overflow ones get theirs from writeOverflow); blob: a
   * large one goes to the blob log, whole.
   */
  int newInfo(final int len, final boolean blob) {
    return len <= maxInline ? len : len | OVERFLOW_BIT | (!blob && tailInCell(len) ? TAIL_BIT : 0);
  }

  /** Bytes of a new cell with a key suffix of klen bytes and a value of vlen bytes. */
  int newCellBytes(final int klen, final int vlen, final boolean blob) {
    return cellBytes(klen, newInfo(vlen, blob));
  }

  /** Frees the overflow run or the blob of a value with that value info. */
  private void freeRun(final Alloc alloc, final long first, final int info) {
    alloc.free(first, BlobLog.isBlob(first) ? info & LEN_MASK : pagesOf(info));
  }

  /**
   * Writes a large value to new overflow pages, its tail too unless it stays in the cell. Returns
   * the value info.
   */
  int writeOverflow(final byte[] v, final Alloc alloc, final long[] pidOut) {
    if (alloc.blobs()) {
      pidOut[0] = alloc.appendBlob(v);
      return v.length | OVERFLOW_BIT;
    }
    final boolean tail = tailInCell(v.length);
    final int pages = tail ? v.length >>> pageShift : overflowPages(v.length);
    final long pid = alloc.allocate(pages);
    MemorySegment.copy(
        v, 0, alloc.stage(pid, pages), BYTE, 0, tail ? pages << pageShift : v.length);
    pidOut[0] = pid;
    return v.length | OVERFLOW_BIT | (tail ? TAIL_BIT : 0);
  }

  static int commonPrefix(final byte[] a, final byte[] b) {
    final int m = Arrays.mismatch(a, b);
    return m < 0 ? a.length : m;
  }

  /** The shortest key s with prev < s <= next. */
  static byte[] separator(final byte[] prev, final byte[] next) {
    final int m = Arrays.mismatch(prev, next);
    // m < next.length since prev < next
    return Arrays.copyOf(next, m + 1);
  }

  /** Builds trees bottom up from keys added in increasing order. */
  public final class Builder {
    private final Writer w;
    private final List<Node> leaves = new ArrayList<>();
    private byte[] lastKey;

    Builder(final Alloc alloc) {
      this.w = new Writer(alloc);
    }

    /** Adds an entry; keys must increase. */
    public void add(final byte[] key, final byte[] value) {
      if (lastKey != null && Arrays.compareUnsigned(key, lastKey) <= 0) {
        throw new IllegalArgumentException("keys must be added in increasing order");
      }
      final LeafBuf b = w.leaf;
      final int size = b.entrySize(key.length, value.length);
      if (b.size > 0) {
        final int pl = Math.min(prefix, commonPrefix(b.keys[0], key));
        final long bytes = b.bytes + size - (long) (b.size + 1) * pl + pl;
        if (bytes > pageSize - HDR) {
          flushLeaf();
          prefix = key.length;
        } else {
          prefix = pl;
        }
      } else {
        prefix = key.length;
      }
      b.addNew(key, value);
      if (firstKey == null) {
        firstKey = key;
      }
      lastKey = key;
    }

    private byte[] firstKey;

    /** The smallest key added, or null. */
    public byte[] firstKey() {
      return firstKey;
    }

    /** The largest key added, or null. */
    public byte[] lastKey() {
      return lastKey;
    }

    /** The leaves written so far, in key order, the first without a separator. */
    List<Node> leaves() {
      return leaves;
    }

    private int prefix;

    private void flushLeaf() {
      final LeafBuf b = w.leaf;
      final byte[] first = b.keys[0];
      final long pid = w.writeLeaf(b, 0, b.size);
      leaves.add(new Node(leaves.isEmpty() ? null : separator(prevLast, first), pid));
      prevLast = b.keys[b.size - 1];
      b.reset();
    }

    private byte[] prevLast;

    /** Finishes the tree and returns its root (0 when empty). */
    public long finish() {
      if (w.leaf.size > 0) {
        flushLeaf();
      }
      if (leaves.isEmpty()) {
        return 0;
      }
      return w.finishRoot(leaves);
    }
  }

  public Builder builder(final Alloc alloc) {
    return new Builder(alloc);
  }

  /** Entries of a leaf being built: existing cells referenced in place, or new values. */
  private final class LeafBuf {
    static final int INLINE_PAGE = 0;
    static final int OVERFLOW = 1;
    static final int NEW = 2;

    byte[][] keys = new byte[256][];
    int[] kind = new int[256];
    MemorySegment[] vseg = new MemorySegment[256];
    long[] voff = new long[256]; // page offset of inline value, or overflow pid
    int[] vlen = new int[256];
    byte[][] vnew = new byte[256][];
    // overflow values: info (with the tail bit) and the tail kept in the cell, in a page or array
    int[] vinfo = new int[256];
    MemorySegment[] tseg = new MemorySegment[256];
    long[] toff = new long[256];
    byte[][] tarr = new byte[256][];
    int size;
    int newCount; // entries added by this write, not kept from the page
    long bytes; // slot + cell bytes

    final Alloc alloc;

    LeafBuf(final Alloc alloc) {
      this.alloc = alloc;
    }

    void reset() {
      Arrays.fill(keys, 0, size, null);
      Arrays.fill(vseg, 0, size, null);
      Arrays.fill(vnew, 0, size, null);
      Arrays.fill(tseg, 0, size, null);
      Arrays.fill(tarr, 0, size, null);
      size = 0;
      newCount = 0;
      bytes = 0;
    }

    private void grow() {
      final int n = keys.length * 2;
      keys = Arrays.copyOf(keys, n);
      kind = Arrays.copyOf(kind, n);
      vseg = Arrays.copyOf(vseg, n);
      voff = Arrays.copyOf(voff, n);
      vlen = Arrays.copyOf(vlen, n);
      vnew = Arrays.copyOf(vnew, n);
      vinfo = Arrays.copyOf(vinfo, n);
      tseg = Arrays.copyOf(tseg, n);
      toff = Arrays.copyOf(toff, n);
      tarr = Arrays.copyOf(tarr, n);
    }

    int entrySize(final int klen, final int valueLen) {
      return LEAF_SLOT + newCellBytes(klen, valueLen, alloc.blobs());
    }

    void addExisting(final MemorySegment s, final long p, final int i) {
      if (size == keys.length) {
        grow();
      }
      keys[size] = readKey(s, p, i);
      final int klen = keys[size].length;
      final long vi = infoAt(s, p, i);
      final int info = Pages.readInfo(s, vi);
      final long c = vi + Pages.infoSize(info);
      vinfo[size] = info;
      if ((info & OVERFLOW_BIT) != 0) {
        kind[size] = OVERFLOW;
        voff[size] = s.get(LONG, c);
        vlen[size] = info & LEN_MASK;
        tseg[size] = s;
        toff[size] = c + 8;
        tarr[size] = null;
      } else {
        kind[size] = INLINE_PAGE;
        vseg[size] = s;
        voff[size] = c;
        vlen[size] = info;
      }
      bytes += LEAF_SLOT + cellBytes(klen, info);
      size++;
    }

    void addNew(final byte[] key, final byte[] value) {
      if (size == keys.length) {
        grow();
      }
      newCount++;
      keys[size] = key;
      vlen[size] = value.length;
      if (value.length > maxInline) {
        final long[] pid = new long[1];
        final int info = writeOverflow(value, alloc, pid);
        kind[size] = OVERFLOW;
        voff[size] = pid[0];
        vinfo[size] = info;
        tseg[size] = null;
        tarr[size] = value;
        toff[size] = value.length - tailOf(info);
      } else {
        kind[size] = NEW;
        vnew[size] = value;
        vinfo[size] = value.length;
      }
      bytes += LEAF_SLOT + cellBytes(key.length, vinfo[size]);
      size++;
    }

    /** Slot and cell bytes of entry i with its full key (an upper bound with a prefix). */
    int sizeOf(final int i) {
      return LEAF_SLOT + cellBytes(keys[i].length, vinfo[i]);
    }

    /** Writes the value info and value of entry i at vi, just past its key. */
    void writeValue(final int i, final MemorySegment d, final long vi) {
      final long c = vi + Pages.writeInfo(d, vi, vinfo[i]);
      switch (kind[i]) {
        case OVERFLOW -> {
          d.set(LONG, c, voff[i]);
          final int tail = tailOf(vinfo[i]);
          if (tail > 0) {
            if (tarr[i] != null) {
              MemorySegment.copy(tarr[i], (int) toff[i], d, BYTE, c + 8, tail);
            } else {
              MemorySegment.copy(tseg[i], toff[i], d, c + 8, tail);
            }
          }
        }
        case INLINE_PAGE -> MemorySegment.copy(vseg[i], voff[i], d, c, vlen[i]);
        default -> MemorySegment.copy(vnew[i], 0, d, BYTE, c, vlen[i]);
      }
    }
  }

  private final class Writer {
    final Alloc alloc;
    final LeafBuf leaf;

    Writer(final Alloc alloc) {
      this.alloc = alloc;
      this.leaf = new LeafBuf(alloc);
    }

    List<Node> applyNode(final long pid, final Ops ops, final int lo, final int hi) {
      if (PREAD_LEAVES) {
        // one leaf is rewritten at a time, so one buffer serves them all
        final MemorySegment b = writeBuf.get();
        file.read(pid, b, pageSize);
        return b.get(BYTE, 0) == BRANCH
            ? applyBranch(pid, ops, lo, hi)
            : applyLeaf(pid, b, 0, ops, lo, hi);
      }
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      return s.get(BYTE, p) == BRANCH
          ? applyBranch(pid, ops, lo, hi)
          : applyLeaf(pid, s, p, ops, lo, hi);
    }

    // plan of a leaf rewrite: runs of existing entries and new entries
    private int[] planA = new int[64]; // run start, or -1 - op index for a new entry
    private int[] planB = new int[64]; // run end
    private int planSize;

    private void plan(final int a, final int b) {
      if (planSize == planA.length) {
        planA = Arrays.copyOf(planA, planSize * 2);
        planB = Arrays.copyOf(planB, planSize * 2);
      }
      planA[planSize] = a;
      planB[planSize] = b;
      planSize++;
    }

    /**
     * Rewrites a leaf by copying the runs of unchanged cells with one copy each. Falls back to the
     * general path when the result does not fit in one page.
     */
    List<Node> applyLeaf(
        final long pid,
        final MemorySegment s,
        final long p,
        final Ops ops,
        final int lo,
        final int hi) {
      if (pid == 0) {
        return applyLeafGeneral(pid, s, p, ops, lo, hi);
      }
      final int cnt = Pages.count(s, p);
      final int pl = Pages.prefixLen(s, p);
      final byte[][] keys = ops.keys();
      final byte[][] vals = ops.vals();
      planSize = 0;
      boolean changed = false;
      long bytes = pl;
      int i = 0;
      for (int j = lo; j < hi; j++) {
        final byte[] k = keys[j];
        final int pos = Pages.leafSearchFrom(s, p, k, i, cnt);
        final int ins = pos >= 0 ? pos : -pos - 1;
        if (ins > i) {
          plan(i, ins);
          bytes += runBytes(s, p, i, ins);
        }
        final byte[] v = vals[j];
        if (pos >= 0) {
          final long vi = infoAt(s, p, pos);
          final int info = Pages.readInfo(s, vi);
          final long vc = vi + Pages.infoSize(info);
          if (v != null
              && (info & OVERFLOW_BIT) == 0
              && info == v.length
              && MemorySegment.mismatch(s, vc, vc + info, MemorySegment.ofArray(v), 0, v.length)
                  == -1) {
            // same value: the cell stays, as part of the next run
            i = pos;
            continue;
          }
          changed = true;
          if (v != null) {
            plan(-1 - j, 0);
            bytes += LEAF_SLOT + newCellBytes(k.length - pl, v.length, alloc.blobs());
          }
          i = pos + 1;
        } else {
          i = ins;
          if (v != null) {
            changed = true;
            if (pl > 0 && Pages.comparePrefix(k, s, p, pl) != 0) {
              // a new key outside the page prefix: the page needs a shorter one
              return applyLeafGeneral(pid, s, p, ops, lo, hi);
            }
            plan(-1 - j, 0);
            bytes += LEAF_SLOT + newCellBytes(k.length - pl, v.length, alloc.blobs());
          }
        }
      }
      if (!changed) {
        return List.of(new Node(null, pid));
      }
      if (i < cnt) {
        plan(i, cnt);
        bytes += runBytes(s, p, i, cnt);
      }
      if (bytes > pageSize - HDR || bytes == pl) {
        return applyLeafGeneral(pid, s, p, ops, lo, hi);
      }
      // free the overflow runs of the replaced and deleted entries
      i = 0;
      for (int j = lo; j < hi; j++) {
        final int pos = Pages.leafSearchFrom(s, p, keys[j], i, cnt);
        if (pos >= 0) {
          final long vi = infoAt(s, p, pos);
          // overflow values are never kept as "same": a found one is replaced or deleted
          freeOverflow(s, vi, Pages.readInfo(s, vi));
          i = pos + 1;
        } else {
          i = -pos - 1;
        }
      }
      alloc.safePoint();
      final long npid = alloc.allocate(1);
      final MemorySegment d = alloc.stage(npid, 1);
      final long q = 0;
      int cell = pageSize - pl;
      if (pl > 0) {
        MemorySegment.copy(s, p + Pages.prefixOff(s, p), d, q + cell, pl);
      }
      final int prefixOff = cell;
      int n = 0;
      for (int e = 0; e < planSize; e++) {
        final int a = planA[e];
        if (a >= 0) {
          final int b = planB[e];
          // cells of a run are contiguous, entry a at the top
          final int top = cellEnd(s, p, a);
          final int bottom = s.get(SHORT, Pages.leafSlot(p, b - 1)) & 0xFFFF;
          final int len = top - bottom;
          cell -= len;
          MemorySegment.copy(s, p + bottom, d, q + cell, len);
          MemorySegment.copy(
              s, Pages.leafSlot(p, a), d, Pages.leafSlot(q, n), (long) (b - a) * LEAF_SLOT);
          final int delta = cell - bottom;
          for (int x = 0; x < b - a; x++) {
            final long slot = Pages.leafSlot(q, n + x);
            d.set(SHORT, slot, (short) ((d.get(SHORT, slot) & 0xFFFF) + delta));
          }
          n += b - a;
        } else {
          final int j = -1 - a;
          cell = writeNewCell(d, q, cell, n, keys[j], pl, vals[j]);
          n++;
        }
      }
      d.set(BYTE, q, LEAF);
      d.set(BYTE, q + 1, (byte) 0);
      d.set(SHORT, q + 2, (short) n);
      d.set(SHORT, q + 4, (short) pl);
      d.set(SHORT, q + 6, (short) (pl > 0 ? prefixOff : 0));
      d.set(LONG, q + 8, 0L);
      alloc.free(pid, 1);
      return List.of(new Node(null, npid));
    }

    /** Bytes of slots and cells of the entries [a, b) of a leaf. */
    private long runBytes(final MemorySegment s, final long p, final int a, final int b) {
      final int top = cellEnd(s, p, a);
      final int bottom = s.get(SHORT, Pages.leafSlot(p, b - 1)) & 0xFFFF;
      return (long) (b - a) * LEAF_SLOT + (top - bottom);
    }

    /** End offset (exclusive) of the cell of entry i. */
    private int cellEnd(final MemorySegment s, final long p, final int i) {
      final int info = Pages.readInfo(s, infoAt(s, p, i));
      return Pages.leafCellOff(s, p, i) + cellBytes(Pages.leafKeyLen(s, p, i), info);
    }

    /** Writes a new cell below the given offset and its slot n; returns the new cell offset. */
    private int writeNewCell(
        final MemorySegment d,
        final long q,
        final int below,
        final int n,
        final byte[] k,
        final int pl,
        final byte[] v) {
      final boolean ovf = v.length > maxInline;
      final int slen = k.length - pl;
      final int cell = below - newCellBytes(slen, v.length, alloc.blobs());
      final long c = q + cell;
      final long kat = c + Pages.writeLen(d, c, slen);
      MemorySegment.copy(k, pl, d, BYTE, kat, slen);
      final long vi = kat + slen;
      if (ovf) {
        final long[] opid = new long[1];
        final int info = writeOverflow(v, alloc, opid);
        final long vc = vi + Pages.writeInfo(d, vi, info);
        d.set(LONG, vc, opid[0]);
        final int tail = tailOf(info);
        if (tail > 0) {
          MemorySegment.copy(v, v.length - tail, d, BYTE, vc + 8, tail);
        }
      } else {
        final long vc = vi + Pages.writeInfo(d, vi, v.length);
        MemorySegment.copy(v, 0, d, BYTE, vc, v.length);
      }
      final long slot = Pages.leafSlot(q, n);
      d.set(SHORT, slot, (short) cell);
      d.set(SHORT, slot + 2, (short) Pages.leafHead(k, pl));
      return cell;
    }

    List<Node> applyLeafGeneral(
        final long pid,
        final MemorySegment s,
        final long p,
        final Ops ops,
        final int lo,
        final int hi) {
      final int cnt = pid != 0 ? Pages.count(s, p) : 0;
      final byte[][] keys = ops.keys();
      final byte[][] vals = ops.vals();
      final LeafBuf b = leaf;
      b.reset();
      boolean changed = false;
      int i = 0;
      int j = lo;
      while (i < cnt || j < hi) {
        if (j >= hi) {
          b.addExisting(s, p, i++);
          continue;
        }
        if (i >= cnt) {
          if (vals[j] != null) {
            b.addNew(keys[j], vals[j]);
            changed = true;
          }
          j++;
          continue;
        }
        final int c = Pages.compareLeafKey(keys[j], s, p, i);
        if (c < 0) {
          if (vals[j] != null) {
            b.addNew(keys[j], vals[j]);
            changed = true;
          }
          j++;
        } else if (c > 0) {
          b.addExisting(s, p, i++);
        } else {
          final long cell = infoAt(s, p, i);
          final int info = Pages.readInfo(s, cell);
          final long vc = cell + Pages.infoSize(info);
          final byte[] v = vals[j];
          if (v == null) {
            freeOverflow(s, cell, info);
            changed = true;
          } else if ((info & OVERFLOW_BIT) == 0
              && info == v.length
              && MemorySegment.mismatch(s, vc, vc + info, MemorySegment.ofArray(v), 0, v.length)
                  == -1) {
            // same value: keep the cell
            b.addExisting(s, p, i);
          } else {
            freeOverflow(s, cell, info);
            b.addNew(keys[j], v);
            changed = true;
          }
          i++;
          j++;
        }
      }
      if (!changed) {
        return pid == 0 ? EMPTY : List.of(new Node(null, pid));
      }
      if (pid != 0) {
        alloc.free(pid, 1);
      }
      if (b.size == 0) {
        return EMPTY;
      }
      return packLeaf(b);
    }

    /** Frees the overflow run of a value, given the offset of its value info. */
    private void freeOverflow(final MemorySegment s, final long vi, final int info) {
      if ((info & OVERFLOW_BIT) != 0) {
        freeRun(alloc, s.get(LONG, vi + 5), info);
      }
    }

    List<Node> packLeaf(final LeafBuf b) {
      final int cap = pageSize - HDR;
      // first pass: fill pages to the brim to know how many are needed
      long total = 0;
      int pages = 0;
      for (int start = 0; start < b.size; ) {
        final int end = fill(b, start, cap, Long.MAX_VALUE);
        total += pageBytes(b, start, end);
        pages++;
        start = end;
      }
      if (pages == 1) {
        return List.of(new Node(null, writeLeaf(b, 0, b.size)));
      }
      // mostly new entries, as in a bulk load into a key range: pages full, as the builder makes
      // them; otherwise split evenly, leaving room for the inserts to come
      final long target = b.newCount * 4L >= b.size ? Long.MAX_VALUE : (total + pages - 1) / pages;
      final List<Node> out = new ArrayList<>(pages + 1);
      for (int start = 0; start < b.size; ) {
        final int end = fill(b, start, cap, target);
        final long pid = writeLeaf(b, start, end);
        out.add(new Node(start == 0 ? null : separator(b.keys[start - 1], b.keys[start]), pid));
        start = end;
      }
      return out;
    }

    /** End of the page starting at start: as many entries as fit, closing once past target. */
    private int fill(final LeafBuf b, final int start, final int cap, final long target) {
      final byte[] first = b.keys[start];
      int pl = first.length;
      long raw = b.sizeOf(start);
      long bytes = raw;
      int n = 1;
      int i = start + 1;
      for (; i < b.size; i++) {
        if (bytes >= target) {
          break;
        }
        final int npl = Math.min(pl, commonPrefix(first, b.keys[i]));
        final long nraw = raw + b.sizeOf(i);
        final long nbytes = nraw - (long) (n + 1) * npl + npl;
        if (nbytes > cap) {
          break;
        }
        pl = npl;
        raw = nraw;
        bytes = nbytes;
        n++;
      }
      return i;
    }

    private long pageBytes(final LeafBuf b, final int from, final int to) {
      final int pl = commonPrefix(b.keys[from], b.keys[to - 1]);
      long raw = 0;
      for (int i = from; i < to; i++) {
        raw += b.sizeOf(i);
      }
      return raw - (long) (to - from) * pl + pl;
    }

    long writeLeaf(final LeafBuf b, final int from, final int to) {
      alloc.safePoint();
      final long pid = alloc.allocate(1);
      final MemorySegment s = alloc.stage(pid, 1);
      final long p = 0;
      final int pl = to - from == 1 ? 0 : commonPrefix(b.keys[from], b.keys[to - 1]);
      int cell = pageSize - pl;
      if (pl > 0) {
        MemorySegment.copy(b.keys[from], 0, s, BYTE, p + cell, pl);
      }
      s.set(BYTE, p, LEAF);
      s.set(BYTE, p + 1, (byte) 0);
      s.set(SHORT, p + 2, (short) (to - from));
      s.set(SHORT, p + 4, (short) pl);
      s.set(SHORT, p + 6, (short) (pl > 0 ? cell : 0));
      s.set(LONG, p + 8, 0L);
      for (int i = from; i < to; i++) {
        final byte[] k = b.keys[i];
        final int slen = k.length - pl;
        cell -= cellBytes(slen, b.vinfo[i]);
        final long c = p + cell;
        final long kat = c + Pages.writeLen(s, c, slen);
        MemorySegment.copy(k, pl, s, BYTE, kat, slen);
        b.writeValue(i, s, kat + slen);
        final long slot = Pages.leafSlot(p, i - from);
        s.set(SHORT, slot, (short) cell);
        s.set(SHORT, slot + 2, (short) Pages.leafHead(k, pl));
      }
      return pid;
    }

    List<Node> applyBranch(final long pid, final Ops ops, final int lo, final int hi) {
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      final int cnt = Pages.count(s, p);
      // replacement per child index (+1), null when unchanged
      List<Node>[] repl = null;
      int j = lo;
      final byte[][] keys = ops.keys();
      while (j < hi) {
        // the child holding the next key, then the keys up to the child after it
        final int c = Pages.branchSearch(s, p, keys[j]);
        final int end;
        if (c + 1 < cnt) {
          end = lowerBound(keys, j + 1, hi, s, p, c + 1);
        } else {
          end = hi;
        }
        final long child = Pages.branchChild(s, p, c);
        final List<Node> res = applyNode(child, ops, j, end);
        j = end;
        if (res.size() == 1 && res.get(0).pid == child) {
          continue;
        }
        if (repl == null) {
          repl = newReplacements(cnt + 1);
        }
        repl[c + 1] = res;
      }
      if (repl == null) {
        return List.of(new Node(null, pid));
      }
      boolean oneToOne = true;
      for (final List<Node> r : repl) {
        if (r != null && r.size() != 1) {
          oneToOne = false;
          break;
        }
      }
      if (oneToOne && !uncompressed(s, p, cnt)) {
        // same separators: copy the page and patch the child pointers
        alloc.safePoint();
        final long npid = alloc.allocate(1);
        final MemorySegment d = alloc.stage(npid, 1);
        final long q = 0;
        MemorySegment.copy(s, p, d, q, pageSize);
        if (repl[0] != null) {
          d.set(LONG, q + 8, repl[0].get(0).pid);
        }
        for (int c = 0; c < cnt; c++) {
          final List<Node> r = repl[c + 1];
          if (r != null) {
            d.set(LONG, Pages.branchSlot(q, c) + 8, r.get(0).pid);
          }
        }
        alloc.free(pid, 1);
        return List.of(new Node(null, npid));
      }
      final List<Node> entries = new ArrayList<>(cnt + 8);
      for (int c = -1; c < cnt; c++) {
        final byte[] sep;
        if (c < 0) {
          sep = null;
        } else {
          sep = Pages.branchKey(s, p, c);
        }
        final List<Node> r = repl[c + 1];
        if (r == null) {
          entries.add(new Node(sep, Pages.branchChild(s, p, c)));
        } else {
          for (int k = 0; k < r.size(); k++) {
            entries.add(k == 0 ? new Node(sep, r.get(0).pid) : r.get(k));
          }
        }
      }
      alloc.free(pid, 1);
      if (entries.isEmpty()) {
        return EMPTY;
      }
      return packBranch(entries);
    }

    // -----------------------------------------------------------------------------------
    // A graft descends by its first key. A separator of the branches above can lie in its
    // range although no key does: separators are the shortest keys between two neighbours.
    // Such a separator only lies at the child right after the one descended into, where it
    // is raised above the graft's last key; below, every separator is under the first key.
    // Nothing is written until the leaf is known to have no key in the range.
    // -----------------------------------------------------------------------------------

    List<Node> graftNode(final long pid, final Graft g) {
      final MemorySegment s = file.segment(pid);
      final long p = file.offset(pid);
      return s.get(BYTE, p) == BRANCH ? graftBranch(pid, s, p, g) : graftLeaf(pid, s, p, g);
    }

    private List<Node> graftBranch(
        final long pid, final MemorySegment s, final long p, final Graft g) {
      final int cnt = Pages.count(s, p);
      final int c = Pages.branchSearch(s, p, g.first());
      final int cl = Pages.branchSearch(s, p, g.last());
      byte[] raised = null;
      if (cl != c) {
        if (cl != c + 1) {
          return null; // a child lies wholly in the range
        }
        final byte[] min = minKey(Pages.branchChild(s, p, c + 1));
        if (Arrays.compareUnsigned(min, g.last()) <= 0) {
          return null;
        }
        raised = separator(g.last(), min);
      }
      final List<Node> res = graftNode(Pages.branchChild(s, p, c), g);
      if (res == null) {
        return null;
      }
      final List<Node> entries = new ArrayList<>(cnt + res.size() + 1);
      for (int i = -1; i < cnt; i++) {
        final byte[] sep;
        if (i < 0) {
          sep = null;
        } else if (i == c + 1 && raised != null) {
          sep = raised;
        } else {
          sep = Pages.branchKey(s, p, i);
        }
        if (i == c) {
          entries.add(new Node(sep, res.get(0).pid));
          for (int k = 1; k < res.size(); k++) {
            entries.add(res.get(k));
          }
        } else {
          entries.add(new Node(sep, Pages.branchChild(s, p, i)));
        }
      }
      alloc.free(pid, 1);
      return packBranch(entries);
    }

    // the leaf splits around the graft's leaves; a part that is the whole leaf stays as it is
    private List<Node> graftLeaf(
        final long pid, final MemorySegment s, final long p, final Graft g) {
      final int cnt = Pages.count(s, p);
      final int pos = Pages.leafSearch(s, p, g.first());
      if (pos >= 0) {
        return null;
      }
      final int ins = -pos - 1;
      if (ins < cnt && Pages.compareLeafKey(g.last(), s, p, ins) >= 0) {
        return null;
      }
      final List<Node> out = new ArrayList<>(g.leaves().size() + 2);
      if (ins > 0) {
        out.add(new Node(null, ins == cnt ? pid : copyLeaf(s, p, 0, ins)));
      }
      final List<Node> leaves = g.leaves();
      out.add(
          new Node(
              ins > 0 ? separator(readKey(s, p, ins - 1), g.first()) : null, leaves.get(0).pid));
      for (int k = 1; k < leaves.size(); k++) {
        out.add(leaves.get(k));
      }
      if (ins < cnt) {
        out.add(
            new Node(
                separator(g.last(), readKey(s, p, ins)),
                ins == 0 ? pid : copyLeaf(s, p, ins, cnt)));
      }
      if (ins > 0 && ins < cnt) {
        alloc.free(pid, 1);
      }
      return out;
    }

    /** Writes the entries [from, to) of a leaf to a new leaf. */
    private long copyLeaf(final MemorySegment s, final long p, final int from, final int to) {
      final LeafBuf b = leaf;
      b.reset();
      for (int i = from; i < to; i++) {
        b.addExisting(s, p, i);
      }
      final long pid = writeLeaf(b, 0, b.size);
      b.reset();
      return pid;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static List<Node>[] newReplacements(final int n) {
      return new List[n];
    }

    /** First index in [lo, hi) whose key is >= separator i of the branch. */
    private int lowerBound(
        final byte[][] keys,
        final int lo,
        final int hi,
        final MemorySegment s,
        final long p,
        final int i) {
      int a = lo;
      int b = hi;
      while (a < b) {
        final int mid = (a + b) >>> 1;
        if (Pages.compareBranchKey(keys[mid], s, p, i) < 0) {
          a = mid + 1;
        } else {
          b = mid;
        }
      }
      return a;
    }

    /**
     * A branch page written before separators had a page prefix, whose separators share one: it is
     * rewritten rather than copied, so it takes the compact form.
     */
    private static boolean uncompressed(final MemorySegment s, final long p, final int cnt) {
      if (cnt < 2 || Pages.prefixLen(s, p) > 0) {
        return false;
      }
      final long first = Pages.branchSlot(p, 0);
      final long last = Pages.branchSlot(p, cnt - 1);
      return (s.get(SHORT, first + 2) & 0xFFFF) > 0
          && (s.get(SHORT, last + 2) & 0xFFFF) > 0
          && s.get(BYTE, p + (s.get(SHORT, first) & 0xFFFF))
              == s.get(BYTE, p + (s.get(SHORT, last) & 0xFFFF));
    }

    /**
     * Packs branch entries (the first one's separator is ignored) into pages: as many pages as
     * packing them full takes, with the entries spread evenly over them.
     */
    List<Node> packBranch(final List<Node> entries) {
      final int n = entries.size();
      int pages = 0;
      for (int start = 0; start < n; pages++) {
        start = branchEnd(entries, start, n);
      }
      if (pages == 1) {
        return List.of(new Node(null, writeBranch(entries, 0, n)));
      }
      final int per = (n + pages - 1) / pages;
      final List<Node> out = new ArrayList<>(pages + 1);
      int start = 0;
      while (start < n) {
        // entry end starts the next page, its separator goes up
        final int end = branchEnd(entries, start, Math.min(n, start + per));
        out.add(
            new Node(start == 0 ? null : entries.get(start).sep, writeBranch(entries, start, end)));
        start = end;
      }
      return out;
    }

    /**
     * End of the branch page whose leftmost child is entry start: the entries before limit that
     * fit, with the separators' common prefix stored once.
     */
    private int branchEnd(final List<Node> entries, final int start, final int limit) {
      final int cap = pageSize - HDR;
      if (start + 1 >= limit) {
        return limit;
      }
      final byte[] first = entries.get(start + 1).sep;
      int pl = first.length;
      long sum = 0;
      int cnt = 0;
      int i = start + 1;
      for (; i < limit; i++) {
        final byte[] sep = entries.get(i).sep;
        final int npl = Math.min(pl, Pages.commonPrefix(first, sep));
        final long n = cnt + 1L;
        if (cnt > 0 && n * BRANCH_SLOT + sum + sep.length - n * npl + npl > cap) {
          break;
        }
        pl = npl;
        sum += sep.length;
        cnt++;
      }
      return i;
    }

    long writeBranch(final List<Node> entries, final int from, final int to) {
      alloc.safePoint();
      final long pid = alloc.allocate(1);
      final MemorySegment s = alloc.stage(pid, 1);
      final long p = 0;
      final int cnt = to - from - 1;
      // sorted separators: the first and the last share the prefix all of them share
      final int pl =
          cnt > 0 ? Pages.commonPrefix(entries.get(from + 1).sep, entries.get(to - 1).sep) : 0;
      int cell = pageSize - pl;
      s.set(BYTE, p, BRANCH);
      s.set(BYTE, p + 1, (byte) 0);
      s.set(SHORT, p + 2, (short) cnt);
      s.set(SHORT, p + 4, (short) pl);
      s.set(SHORT, p + 6, (short) (pl > 0 ? cell : 0));
      s.set(LONG, p + 8, entries.get(from).pid);
      if (pl > 0) {
        MemorySegment.copy(entries.get(from + 1).sep, 0, s, BYTE, p + cell, pl);
      }
      for (int i = from + 1; i < to; i++) {
        final Node n = entries.get(i);
        final int len = n.sep.length - pl;
        cell -= len;
        MemorySegment.copy(n.sep, pl, s, BYTE, p + cell, len);
        final long slot = Pages.branchSlot(p, i - from - 1);
        s.set(SHORT, slot, (short) cell);
        s.set(SHORT, slot + 2, (short) len);
        s.set(INT, slot + 4, Pages.head(n.sep, pl));
        s.set(LONG, slot + 8, n.pid);
      }
      return pid;
    }

    long finishRoot(final List<Node> res) {
      List<Node> level = res;
      if (level.isEmpty()) {
        return 0;
      }
      while (level.size() > 1) {
        level = packBranch(level);
      }
      long root = level.get(0).pid;
      // collapse branches with a single child
      while (true) {
        MemorySegment s = alloc.staged(root);
        long p = 0;
        if (s == null) {
          s = file.segment(root);
          p = file.offset(root);
        }
        if (s.get(BYTE, p) != BRANCH || Pages.count(s, p) > 0) {
          return root;
        }
        final long child = Pages.leftmost(s, p);
        alloc.free(root, 1);
        root = child;
      }
    }
  }
}
