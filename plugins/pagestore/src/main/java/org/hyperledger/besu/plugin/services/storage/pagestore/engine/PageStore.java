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

import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.BYTE;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.INT;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.LONG;
import static org.hyperledger.besu.plugin.services.storage.pagestore.engine.Pages.SHORT;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.zip.CRC32C;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A set of named copy-on-write B+trees in one page file, committed atomically together.
 *
 * <p>Durability: each commit is appended to a logical WAL (fsync optional) and buffered in memory:
 * sorted runs per tree that reads consult before the pages. A checkpoint applies the buffered
 * commits to the trees, so a page is rewritten once per checkpoint however many commits changed it,
 * makes the pages durable and then writes one of two alternating meta pages, after which older WAL
 * files go. On open the newest valid meta page is loaded and the WAL replayed into the buffer.
 */
public final class PageStore implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(PageStore.class);
  // staged pages a commit holds on the heap before it writes them out (64 MB of 8 KB pages)
  private static final long STAGE_FLUSH_PAGES = Long.getLong("pagestore.stageFlushPages", 8192);

  private static final long MAGIC = 0x5453_4750_5553_4542L; // "BESUPGST"
  // 2: a flags byte per tree; 3: 4-byte leaf slots, key and value lengths in the cells;
  // 4: a separator prefix per branch page (format 3 branch pages read as having none);
  // 5: a codec per tree (0 none, 1 general, 2 trie nodes) where the flag byte was 0 or 1
  private static final int FORMAT = 6;
  private static final int MIN_FORMAT = 3;
  private static final String DATA_FILE = "data.pages";

  /** Store settings. */
  public record Config(
      int pageSize, boolean fsyncWal, long checkpointBytes, long checkpointMillis) {
    public static Config defaults() {
      return new Config(8192, false, 256L << 20, 30_000);
    }
  }

  /**
   * The state of every tree at one version: its pages (the root) and the committed operations not
   * in them yet. Immutable.
   *
   * <p>The version numbers the states readers see, for the reuse of pages: every new state gets a
   * higher one. The commit sequence numbers commits, in the write-ahead log too; {@code applied} is
   * the last commit the roots hold, {@code seq} the last one this state holds.
   */
  public static final class Roots implements ReaderRegistry.Versioned {
    final long version;
    final long seq;
    final long applied;
    final long[] roots;
    // per tree, null for none: the commits since the last freeze, and those being applied
    final Runs[] active;
    final Runs[] frozen;

    Roots(
        final long version,
        final long seq,
        final long applied,
        final long[] roots,
        final Runs[] active,
        final Runs[] frozen) {
      this.version = version;
      this.seq = seq;
      this.applied = applied;
      this.roots = roots;
      this.active = active;
      this.frozen = frozen;
    }

    @Override
    public long version() {
      return version;
    }

    public long root(final int tree) {
      return roots[tree];
    }

    /** Whether tree has operations not in its pages. */
    boolean hasPending(final int tree) {
      return (tree < active.length && active[tree] != null)
          || (tree < frozen.length && frozen[tree] != null);
    }

    /** The buffered value of key: a value, null for a delete, or Runs.MISSING. */
    byte[] find(final int tree, final byte[] key) {
      if (tree < active.length && active[tree] != null) {
        final byte[] v = active[tree].find(key);
        if (v != Runs.MISSING) {
          return v;
        }
      }
      if (tree < frozen.length && frozen[tree] != null) {
        return frozen[tree].find(key);
      }
      return Runs.MISSING;
    }

    /** The graft not in the pages yet whose range holds key, or null. */
    BTree.Graft graft(final int tree, final byte[] key) {
      if (tree < active.length && active[tree] != null) {
        final BTree.Graft g = active[tree].graftFor(key);
        if (g != null) {
          return g;
        }
      }
      return tree < frozen.length && frozen[tree] != null ? frozen[tree].graftFor(key) : null;
    }

    /** The grafts of tree not in the pages yet. */
    List<BTree.Graft> grafts(final int tree) {
      final List<BTree.Graft> out = new ArrayList<>();
      for (final Runs r :
          new Runs[] {
            tree < active.length ? active[tree] : null, tree < frozen.length ? frozen[tree] : null
          }) {
        if (r != null) {
          for (int i = 0; i < r.graftCount(); i++) {
            out.add(r.graft(i));
          }
        }
      }
      return out;
    }

    /** The buffered runs of tree, newest first. */
    BTree.Ops[] runs(final int tree) {
      final Runs a = tree < active.length ? active[tree] : null;
      final Runs f = tree < frozen.length ? frozen[tree] : null;
      final int na = a == null ? 0 : a.runCount();
      final int nf = f == null ? 0 : f.runCount();
      final BTree.Ops[] out = new BTree.Ops[na + nf];
      for (int i = 0; i < na; i++) {
        out[i] = a.run(i);
      }
      for (int i = 0; i < nf; i++) {
        out[na + i] = f.run(i);
      }
      return out;
    }
  }

  private static final Runs[] NO_RUNS = new Runs[0];

  private final Path dir;
  private final Config config;
  private final PageFile file;
  private final BTree btree;
  private final ReaderRegistry readers = new ReaderRegistry();
  private final ReentrantLock writeLock = new ReentrantLock();
  private final Wal wal;
  private final FreeSpace free;
  private final List<byte[]> treeIds;
  // bloom filters of the keys of some trees (null: none): a ruled-out lookup reads no page
  private volatile KeyFilter[] filters = new KeyFilter[0];
  private final List<Thread> filterBuilders = new ArrayList<>();
  // per tree: values carry a ValueCodec header, compressed when worth it
  private byte[] encoded; // ValueCodec per tree
  // large values kept outside the page file, and per tree whether its new ones go there
  private final BlobLog blobs;
  private final boolean[] blobTree;
  private final Supplier<Roots> currentSupplier = () -> this.current;
  private final AtomicBoolean closed = new AtomicBoolean();

  private volatile Roots current;
  // guards the replacement of current: commits, and the publish of an applied buffer
  private final Object publishLock = new Object();
  // the last commit's sequence number (write lock)
  private long lastSeq;
  // bytes of the buffered commits since the last freeze (write lock)
  private long activeBytes;
  // pages of a bulk merge or a clear, written to the file before they are published (write lock)
  private final Staging staging;
  // pages of an applied buffer (checkpoint thread)
  private final Staging applyStaging;
  // batches waiting to be committed; the committer holding the write lock applies them together
  private final java.util.concurrent.ConcurrentLinkedQueue<Waiter> commitQueue =
      new java.util.concurrent.ConcurrentLinkedQueue<>();

  private static final class Waiter {
    final Batch batch;
    boolean done;
    RuntimeException error;

    Waiter(final Batch batch) {
      this.batch = batch;
    }
  }

  private long checkpointSeq;
  // checkpoints captured in this process: the epoch of frees. Guarded by the free lock.
  private long captured;
  // checkpoints made durable in this process. Guarded by the free lock.
  private long completed;
  private long lastFreelistPid;
  private int lastFreelistPages;
  private long metaWalSeq; // WAL sequence of the newest durable meta
  private long olderMetaWalSeq; // WAL sequence of the meta before it
  private final java.util.concurrent.ExecutorService checkpointer =
      java.util.concurrent.Executors.newSingleThreadExecutor(
          r -> {
            final Thread t = new Thread(r, "pagestore-checkpoint");
            t.setDaemon(true);
            return t;
          });
  // the apply of the newest checkpoint: once done, the next checkpoint may start
  private java.util.concurrent.Future<?> inflight;
  // the fsync and meta write of a checkpoint run here, while the next checkpoint applies
  private final java.util.concurrent.ExecutorService syncer =
      java.util.concurrent.Executors.newSingleThreadExecutor(
          r -> {
            final Thread t = new Thread(r, "pagestore-sync");
            t.setDaemon(true);
            return t;
          });
  // completes once the newest checkpoint started is durable
  private java.util.concurrent.CompletableFuture<Void> durable =
      java.util.concurrent.CompletableFuture.completedFuture(null);
  // threads that read the leaves an apply is about to rewrite into the page cache, ahead of it
  private static final int PREFETCH_THREADS = Integer.getInteger("pagestore.prefetchThreads", 32);
  // operations applied per step: the next step's leaves are read while this one is applied
  private static final int APPLY_CHUNK = Integer.getInteger("pagestore.applyChunk", 65536);
  private final java.util.concurrent.ExecutorService prefetcher =
      PREFETCH_THREADS <= 0
          ? null
          : java.util.concurrent.Executors.newFixedThreadPool(
              PREFETCH_THREADS,
              r -> {
                final Thread t = new Thread(r, "pagestore-prefetch");
                t.setDaemon(true);
                return t;
              });
  private long pagesSinceCheckpoint;
  private long lastCheckpointNanos = System.nanoTime();

  private PageStore(
      final Path dir,
      final Config config,
      final List<byte[]> wantedTrees,
      final List<byte[]> compressedTrees,
      final List<byte[]> trieTrees,
      final List<byte[]> blobTrees) {
    this.dir = dir;
    this.config = config;
    try {
      Files.createDirectories(dir);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    this.file = new PageFile(dir.resolve(DATA_FILE), config.pageSize());
    this.btree = new BTree(file);
    file.startFlusher(Long.getLong("pagestore.flushMillis", 0));
    this.staging = new Staging(file);
    this.applyStaging = new Staging(file);
    this.wal = new Wal(dir, config.fsyncWal());

    final Meta meta = readMeta();
    this.blobs = new BlobLog(dir, meta == null ? -1 : meta.checkpointSeq);
    btree.blobs = blobs;
    final long[] roots;
    if (meta == null) {
      treeIds = new ArrayList<>();
      encoded = new byte[0];
      roots = new long[0];
      free = new FreeSpace(file, 2);
      checkpointSeq = 0;
      metaWalSeq = 1;
      olderMetaWalSeq = 1;
      current = new Roots(0, 0, 0, roots, NO_RUNS, NO_RUNS);
    } else {
      if (meta.pageSize != config.pageSize()) {
        throw new IllegalStateException(
            "database page size "
                + meta.pageSize
                + " differs from configured "
                + config.pageSize());
      }
      treeIds = new ArrayList<>(meta.treeIds);
      encoded = meta.encoded.clone();
      free = new FreeSpace(file, meta.nextPid);
      loadFreelist(meta);
      checkpointSeq = meta.checkpointSeq;
      lastFreelistPid = meta.freelistPid;
      lastFreelistPages = meta.freelistPages;
      metaWalSeq = meta.walSeq;
      olderMetaWalSeq = meta.walSeq;
      current = new Roots(meta.version, meta.version, meta.version, meta.roots, NO_RUNS, NO_RUNS);
    }
    lastSeq = current.seq;
    // add the trees asked for that do not exist yet
    long[] r = current.roots;
    for (final byte[] id : wantedTrees) {
      if (indexOf(id) < 0) {
        treeIds.add(id);
        r = Arrays.copyOf(r, r.length + 1);
        // a tree's encoding is fixed when it is created, whatever later opens ask for
        encoded = Arrays.copyOf(encoded, encoded.length + 1);
        encoded[encoded.length - 1] =
            trieTrees.stream().anyMatch(c -> Arrays.equals(c, id))
                ? ValueCodec.TRIE
                : compressedTrees.stream().anyMatch(c -> Arrays.equals(c, id))
                    ? ValueCodec.GENERAL
                    : ValueCodec.NONE;
      }
    }
    current = new Roots(current.version, current.seq, current.applied, r, NO_RUNS, NO_RUNS);
    // unlike a tree's encoding, this may change from one open to the next: a tree may hold large
    // values of either kind
    blobTree = new boolean[treeIds.size()];
    for (int t = 0; t < blobTree.length; t++) {
      final byte[] id = treeIds.get(t);
      blobTree[t] = blobTrees.stream().anyMatch(c -> Arrays.equals(c, id));
    }
    bulkLoads = new java.util.concurrent.atomic.AtomicIntegerArray(treeIds.size());
    entryCached = new boolean[treeIds.size()];
    if (ENTRY_CACHE_BYTES > 0) {
      final String only = System.getProperty("pagestore.entryCacheTrees", "");
      final StringBuilder names = new StringBuilder();
      for (int t = 0; t < entryCached.length; t++) {
        final String hex = java.util.HexFormat.of().formatHex(treeIds.get(t));
        // by default every tree but those of large values, which the cache does not keep
        entryCached[t] =
            only.isBlank() ? !blobTree[t] : Arrays.asList(only.split(",")).contains(hex);
        if (entryCached[t]) {
          names.append(names.length() == 0 ? "" : ",").append(treeLabel(t));
        }
      }
      entryCache =
          new EntryCache(ENTRY_CACHE_BYTES, ENTRY_CACHE_ENTRY_BYTES, ENTRY_CACHE_MAX_VALUE);
      cacheStats = new java.util.concurrent.atomic.LongAdder[treeIds.size() * 3];
      for (int i = 0; i < cacheStats.length; i++) {
        cacheStats[i] = new java.util.concurrent.atomic.LongAdder();
      }
      LOG.info(
          "entry cache: {} MB for {} entries, trees {}, writes {}",
          ENTRY_CACHE_BYTES >> 20,
          entryCache.capacity(),
          names,
          ENTRY_CACHE_ONLY_KNOWN ? "update entries already cached" : "are cached");
    } else {
      entryCache = null;
      cacheStats = null;
    }
    wal.open(Math.max(metaWalSeq, lastWalSeq() + 1));
    replay();
    checkpointSync();
    buildFilters();
    startTrimmer();
    startShrinker();
    startBranchKeeper();
  }

  // seconds between passes that give the disk blocks of free pages back (0: never), the free runs
  // shorter than TRIM_MIN_PAGES are kept, and runs punched per hold of the free lock
  private static final long TRIM_SECONDS = Long.getLong("pagestore.trimSeconds", 600);
  private static final int TRIM_MIN_PAGES = Integer.getInteger("pagestore.trimMinPages", 1);
  private static final int TRIM_BATCH = 256;
  private volatile Thread trimmer;

  // ---- shrinking the file ----
  // How often the shrinker checks (0: never shrink), how many whole chunks a shrink must save, the
  // room it leaves below its target for writes meanwhile (percent of the pages in use, at least two
  // chunks), and how many pages each checkpoint moves and leaves it reads for overflow runs.
  private static final long SHRINK_CHECK_SECONDS = Long.getLong("pagestore.shrinkSeconds", 60);
  private static final long SHRINK_RETRY_SECONDS =
      Long.getLong("pagestore.shrinkRetrySeconds", 3600);
  private static final int SHRINK_MIN_CHUNKS = Integer.getInteger("pagestore.shrinkMinChunks", 4);
  private static final int SHRINK_MARGIN_PERCENT =
      Integer.getInteger("pagestore.shrinkMarginPercent", 5);
  private static final long SHRINK_MOVE_PAGES = Long.getLong("pagestore.shrinkMovePages", 4096);
  // The disk bandwidth the moves may take on average, in MB/s of pages moved and leaves read: after
  // each move the next waits until its bytes have drained at this rate, so that the moves leave
  // most of the disk to block processing even when the store looks idle (0: no cap).
  private static final long SHRINK_MAX_MBPS = Long.getLong("pagestore.shrinkMaxMBps", 16);
  // The leaves a move may read a second, looking for overflow runs: single random reads, which a
  // volume limits by their number rather than their bytes, and which block processing needs. The
  // reads are spread evenly at this rate, not made in a burst (0: no limit).
  private static final long SHRINK_MAX_READS =
      Long.getLong("pagestore.shrinkMaxReadsPerSecond", 400);
  // The moves run only while the store is not busy, in checkpoints of their own. Busy is a rate:
  // more than SHRINK_BUSY_OPS reads and commits within SHRINK_WINDOW_MILLIS, as block processing,
  // building or sync do, while a trickle (a transaction pool checking accounts, RPC) is not. A
  // move starts after SHRINK_IDLE_MILLIS without a busy window and stops in the first busy one.
  private static final long SHRINK_IDLE_MILLIS = Long.getLong("pagestore.shrinkIdleMillis", 1000);
  private static final long SHRINK_BUSY_OPS = Long.getLong("pagestore.shrinkBusyOps", 500);
  private static final long SHRINK_WINDOW_MILLIS = 100;
  private static final long SHRINK_READ_LEAVES = Long.getLong("pagestore.shrinkReadLeaves", 16384);
  // checks in a row that find every tree below the target and no fewer pages past it in use, before
  // the leaves of one more tree are read for overflow runs
  private static final int SHRINK_STALL_CHECKS = 3;
  // The most pages seen waiting for checkpoints and readers, while not shrinking: what the target
  // leaves room for, so that frees waiting meanwhile do not take the free pages below it.
  private long peakPending;
  // when the frees waiting last set a new high (0: not looked at yet)
  private long peakPendingAt;
  private static final long SHRINK_SETTLE_MINUTES =
      Long.getLong("pagestore.shrinkSettleMinutes", 15);
  private static final int BITMAP_RUNS = 3;
  private volatile Thread shrinker;
  // How often the branch pages of the trees named by -Dpagestore.keepBranchTrees are read through
  // the mapping so that the kernel keeps them in memory (0: never).
  private static final long KEEP_BRANCHES_SECONDS =
      Long.getLong("pagestore.keepBranchesSeconds", 0);
  private volatile Thread branchKeeper;
  // reads and commits from callers: what the shrink makes way for
  private final java.util.concurrent.atomic.LongAdder foregroundOps =
      new java.util.concurrent.atomic.LongAdder();
  private final java.util.concurrent.atomic.AtomicLong relocateSlices =
      new java.util.concurrent.atomic.AtomicLong();
  private final java.util.concurrent.atomic.AtomicLong relocatePreempted =
      new java.util.concurrent.atomic.AtomicLong();
  // the target of the shrink under way, in pages: checkpoints move pages past it below it (0: none)
  private volatile long relocateLimit;
  // where the file is cut: the target
  private volatile long shrinkCut;
  // per tree: whether a checkpoint reads its leaves below the target for overflow runs past it
  private volatile boolean[] scanLeaves;
  // bumped when what the walk covers changes; a pass that finds every tree below the target
  // publishes the generation it started with
  private volatile int scanGen;
  private volatile int cleanGen = -1;
  // leaves per tree, as far as a pass walked (checkpoint thread)
  private long[] treeLeaves;
  // the tree the next pass starts with, so that a budget spent early does not favour one tree
  private int relocateFrom;
  private final java.util.concurrent.atomic.AtomicLong relocatedPages =
      new java.util.concurrent.atomic.AtomicLong();
  private final java.util.concurrent.atomic.AtomicLong relocateLeavesRead =
      new java.util.concurrent.atomic.AtomicLong();
  // pages of overflow runs the last pass left past the target, finding no room below it
  private volatile long relocateStuck;
  private long shrinkStarted;
  private long nextShrinkAttempt;
  private int shrinkStalls;
  private long stallInUse;
  // when the next move may start, after the bytes of the last one drained at SHRINK_MAX_MBPS
  private volatile long relocateNotBefore = System.nanoTime();
  private long lastShrinkLog;
  private long lastShrinkLogOps;

  /**
   * Starts the thread that shrinks the page file when much of it is free: it picks a target length,
   * a whole number of chunks that holds the pages in use with room to spare, and fences the pages
   * past it off from writers. Each checkpoint then moves some pages from past the target below it
   * (see {@link #relocateStep}); once every page past it is free, and no reader or meta page
   * reaches one, the shrinker cuts the chunk files off.
   */
  private void startShrinker() {
    if (SHRINK_CHECK_SECONDS <= 0) {
      return;
    }
    final Thread t =
        new Thread(
            () -> {
              try {
                Thread.sleep(60_000);
                long nextCheck = System.nanoTime();
                long quietSince = System.nanoTime();
                long opsAt = foregroundOps.sum();
                while (!closed.get()) {
                  final long now = System.nanoTime();
                  if (now - nextCheck >= 0) {
                    shrinkStep();
                    nextCheck = now + SHRINK_CHECK_SECONDS * 1_000_000_000L;
                  }
                  final long ops = foregroundOps.sum();
                  if (ops - opsAt > SHRINK_BUSY_OPS) {
                    quietSince = now;
                  } else if (relocateLimit > 0
                      && cleanGen != scanGen
                      && now - quietSince >= SHRINK_IDLE_MILLIS * 1_000_000L
                      && now - relocateNotBefore >= 0) {
                    // one move after the other while it stays quiet, at the rate the cap allows,
                    // until a walk finds every tree below the target
                    relocateSlice();
                  }
                  opsAt = ops;
                  Thread.sleep(SHRINK_WINDOW_MILLIS);
                }
              } catch (final InterruptedException e) {
                // closing
              } catch (final RuntimeException e) {
                if (!closed.get()) {
                  LOG.warn("page file shrinking stopped: {}", e.toString(), e);
                  synchronized (free) {
                    free.liftFence();
                  }
                  relocateLimit = 0;
                }
              }
            },
            "pagestore-shrink");
    t.setDaemon(true);
    shrinker = t;
    t.start();
  }

  /** Pages of a free-page bitmap over nextPid pages. */
  private int bitmapPages(final long nextPid) {
    final int ps = config.pageSize();
    return (int) (((nextPid + 63) / 64 * 8 + ps - 1) / ps);
  }

  /** Pages of a run for free-page bitmaps: room for the file to grow by an eighth. */
  private int bitmapCapacity(final long nextPid) {
    final long n = bitmapPages(nextPid);
    return (int) (n + n / 8 + 1);
  }

  private static double gib(final long pages, final int pageSize) {
    return pages * (double) pageSize / (1L << 30);
  }

  /** One check of the shrinker: starts, follows, cuts or gives up a shrink. */
  void shrinkStep() {
    final int ps = config.pageSize();
    if (bulkLoadsOpen.get() > 0) {
      if (relocateLimit > 0) {
        cancelShrink("a bulk load started");
      }
      // what waits for readers during a load says nothing about the head: look again after it
      peakPending = 0;
      peakPendingAt = 0;
      return;
    }
    final long limit = relocateLimit;
    if (limit == 0) {
      maybeStartShrink();
      return;
    }
    final long cut = shrinkCut;
    final long tail;
    final long fenced;
    final long pendingPast;
    final long reusable;
    final long spilled;
    synchronized (free) {
      if (free.tailFreeFrom(cut)) {
        final long before = free.nextPid();
        free.truncateAt(cut);
        file.shrinkTo(cut);
        relocateLimit = 0;
        LOG.info(
            "shrank the page file from {} to {} GiB in {} min: moved {} pages ({} leaves read)",
            String.format("%.1f", gib(before, ps)),
            String.format("%.1f", gib(cut, ps)),
            (System.nanoTime() - shrinkStarted) / 60_000_000_000L,
            relocatedPages.get(),
            relocateLeavesRead.get());
        nextShrinkAttempt = System.nanoTime() + SHRINK_RETRY_SECONDS * 1_000_000_000L;
        return;
      }
      // past the cut: the pages between the target and the cut hold the free-page bitmaps
      tail = Math.max(0, free.nextPid() - cut);
      fenced = free.fencedFrom(cut);
      pendingPast = free.pendingFrom(cut);
      reusable = free.reusablePages();
      spilled = free.spilledPages();
    }
    final long inUse = tail - fenced - pendingPast;
    if (reusable < Math.min(file.pagesPerChunk() / 2, limit / 20)) {
      cancelShrink(String.format("only %.1f GiB left free below the target", gib(reusable, ps)));
      return;
    }
    if (System.nanoTime() - lastShrinkLog > 600_000_000_000L) {
      final long now = System.nanoTime();
      final long ops = foregroundOps.sum();
      final long rate =
          (ops - lastShrinkLogOps) * 1_000_000_000L / Math.max(1, now - lastShrinkLog);
      lastShrinkLog = now;
      lastShrinkLogOps = ops;
      LOG.info(
          "shrinking the page file to {} GiB: {} GiB past it still in use, {} GiB freed and waiting"
              + " for readers, {} GiB free; moved {} pages so far in {} idle slices ({} cut short"
              + " by reads or commits), {} handed out past it, {} in overflow runs waiting for room"
              + " below it, {} GiB free below it; {} reads and commits a second",
          String.format("%.1f", gib(cut, ps)),
          String.format("%.2f", gib(inUse, ps)),
          String.format("%.2f", gib(pendingPast, ps)),
          String.format("%.1f", gib(fenced, ps)),
          relocatedPages.get(),
          relocateSlices.get(),
          relocatePreempted.get(),
          spilled,
          relocateStuck,
          String.format("%.1f", gib(reusable, ps)),
          rate);
    }
    if (inUse > 0 && cleanGen == scanGen && relocateStuck > 0) {
      // runs of overflow pages wait for room below the target: walk again once a minute, as frees
      // that wait for readers make room
      shrinkStalls = 0;
      scanGen++;
    } else if (inUse > 0 && cleanGen == scanGen) {
      // every tree lies below the target, as far as the walk reads them, yet pages past it are in
      // use: pages handed out past it since the walk, overflow runs of a tree whose leaves are not
      // read, or pages not in a tree yet. The moves stopped with the walk; walk again, which skips
      // the subtrees known to lie below the target, and read more leaves if that does not help.
      if (inUse < stallInUse) {
        shrinkStalls = 0;
      }
      stallInUse = inUse;
      if (++shrinkStalls < SHRINK_STALL_CHECKS) {
        scanGen++;
        return;
      }
      shrinkStalls = 0;
      final boolean[] scan = scanLeaves.clone();
      int pick = -1;
      for (int t = 0; t < scan.length; t++) {
        if (!scan[t] && current.roots[t] != 0 && (pick < 0 || treeLeaves[t] < treeLeaves[pick])) {
          pick = t;
        }
      }
      if (pick < 0) {
        cancelShrink(
            String.format("%.2f GiB past the target are in use but in no tree", gib(inUse, ps)));
        return;
      }
      scan[pick] = true;
      LOG.info(
          "shrink: {} GiB past the target are not found yet; reading the leaves of tree {} ({}"
              + " leaves) for overflow runs",
          String.format("%.2f", gib(inUse, ps)),
          treeLabel(pick),
          treeLeaves[pick]);
      synchronized (free) {
        free.resetClean();
      }
      scanLeaves = scan;
      scanGen++;
    } else {
      shrinkStalls = 0;
      stallInUse = Long.MAX_VALUE;
    }
  }

  private void maybeStartShrink() {
    final int ps = config.pageSize();
    final long ppc = file.pagesPerChunk();
    final long next;
    final long live;
    final long pending;
    synchronized (free) {
      next = free.nextPid();
      pending = free.pendingPages();
      live = next - free.reusablePages() - pending - free.reservedPages();
    }
    // After the store opens or a sync ends, the frees waiting for readers build up for as long as
    // readers keep versions (some hundred blocks with Besu), and only then level off: a target
    // sized before that leaves them too little room. They have levelled off once their number has
    // set no new high, by more than a fiftieth, for SHRINK_SETTLE_MINUTES.
    final long now = System.nanoTime();
    if (pending > peakPending + peakPending / 50 || peakPendingAt == 0) {
      peakPending = Math.max(peakPending, pending);
      peakPendingAt = now;
    }
    if (now - peakPendingAt < SHRINK_SETTLE_MINUTES * 60_000_000_000L
        || now - nextShrinkAttempt < 0) {
      return;
    }
    final long margin = Math.max(2 * ppc, live * SHRINK_MARGIN_PERCENT / 100);
    final long target = (live + peakPending + margin + ppc - 1) / ppc * ppc;
    final long chunksNow = (next + ppc - 1) / ppc;
    if (chunksNow - target / ppc < SHRINK_MIN_CHUNKS) {
      nextShrinkAttempt = System.nanoTime() + SHRINK_CHECK_SECONDS * 5_000_000_000L;
      return;
    }
    startShrink(target);
  }

  /**
   * Starts a shrink of the file to target pages (see {@link #startShrinker}); false if it cannot
   * start. Tests call it with any target, the shrinker with a whole number of chunks.
   */
  boolean startShrink(final long target) {
    final int ps = config.pageSize();
    final long next;
    synchronized (free) {
      next = free.nextPid();
    }
    // the trees that keep values in overflow pages: their leaves are read for runs past the target
    final boolean[] scan = new boolean[treeIds.size()];
    final java.util.Random rnd = new java.util.Random(next);
    try (View v = view()) {
      for (int t = 0; t < scan.length; t++) {
        scan[t] = btree.sampleOverflow(v.roots.roots[t], 64, rnd);
      }
    }
    final long bitmapPages = bitmapCapacity(next);
    // The pages just below the cut, past the fence, are kept for what needs contiguous pages the
    // scattered free pages below cannot give: the free-page bitmaps the checkpoints write, and
    // runs of overflow pages. Pages there stay; only pages past the cut are moved. Without room
    // enough, such runs land past the cut faster than the moves and the readers let them go.
    // Just below the cut, pages are kept for the bitmaps alone: each is one run of pages, and
    // they must not end up past the cut, where the last one written would hold the cut off for
    // good. The pages in use there are moved away like the ones past the cut.
    final long bitmapArea = Math.min(target / 16, (BITMAP_RUNS + 1) * bitmapPages);
    final long limit = target - bitmapArea;
    final long zone = Math.min(target / 16, file.pagesPerChunk());
    final long fenceAt = limit - zone;
    final long toMove;
    synchronized (free) {
      if (!free.setFence((int) fenceAt, (int) bitmapPages, BITMAP_RUNS)) {
        nextShrinkAttempt = System.nanoTime() + SHRINK_RETRY_SECONDS * 1_000_000_000L;
        return false;
      }
      free.setBitmapArea((int) limit, (int) target);
      toMove =
          Math.max(0, free.nextPid() - limit) - free.fencedFrom(limit) - free.pendingFrom(limit);
    }
    if (treeLeaves == null) {
      treeLeaves = new long[scan.length];
    }
    relocatedPages.set(0);
    relocateLeavesRead.set(0);
    shrinkStalls = 0;
    stallInUse = Long.MAX_VALUE;
    shrinkStarted = System.nanoTime();
    lastShrinkLog = shrinkStarted;
    lastShrinkLogOps = foregroundOps.sum();
    scanLeaves = scan;
    scanGen++;
    shrinkCut = target;
    relocateLimit = limit;
    final StringBuilder scanned = new StringBuilder();
    for (int t = 0; t < scan.length; t++) {
      if (scan[t]) {
        scanned.append(scanned.length() == 0 ? "" : ", ").append(treeLabel(t));
      }
    }
    LOG.info(
        "shrinking the page file from {} to {} GiB: {} GiB in use past the target to move at up to"
            + " {} MB/s, with room for {} GiB of frees waiting for readers; leaves read for"
            + " overflow runs in trees [{}]",
        String.format("%.1f", gib(next, ps)),
        String.format("%.1f", gib(target, ps)),
        String.format("%.2f", gib(toMove, ps)),
        SHRINK_MAX_MBPS > 0 ? SHRINK_MAX_MBPS : "unlimited",
        String.format("%.1f", gib(peakPending, ps)),
        scanned);
    return true;
  }

  /** Shrink checkpoints cut short by reads or commits. */
  long relocatePreemptedCount() {
    return relocatePreempted.get();
  }

  /** Where the shrink under way cuts the file, in pages, or 0. */
  long shrinkTarget() {
    return relocateLimit == 0 ? 0 : shrinkCut;
  }

  private void cancelShrink(final String why) {
    synchronized (free) {
      free.liftFence();
    }
    relocateLimit = 0;
    nextShrinkAttempt = System.nanoTime() + SHRINK_RETRY_SECONDS * 1_000_000_000L;
    LOG.info("gave up shrinking the page file for now: {}", why);
  }

  /**
   * Starts a checkpoint that moves pages for the shrink, unless a checkpoint is applying or a
   * commit holds the write lock: the store was idle, so it carries few commits if any.
   */
  private void relocateSlice() {
    if (closed.get() || !writeLock.tryLock()) {
      return;
    }
    try {
      if (closed.get() || (inflight != null && !inflight.isDone())) {
        return;
      }
      awaitApplied();
      startCheckpoint(true);
    } finally {
      writeLock.unlock();
    }
  }

  /** Makes everything committed so far durable, moving pages for the shrink. For tests. */
  void checkpointSyncRelocating() {
    writeLock.lock();
    try {
      awaitInflight();
      startCheckpoint(true);
      awaitInflight();
    } finally {
      writeLock.unlock();
    }
  }

  /**
   * Moves pages past the shrink target below it, within this checkpoint's budget, on the checkpoint
   * thread: the only one that writes the trees' pages, after the frozen commits are applied and
   * before the roots are published. The old pages are freed with the commits' frees.
   */
  private void relocateStep(final long[] roots, final long limit, final VersionAlloc alloc) {
    final boolean[] scan = scanLeaves;
    final int gen = scanGen;
    if (treeLeaves == null || treeLeaves.length != roots.length) {
      treeLeaves = new long[roots.length];
    }
    final BTree.Relocation r =
        new BTree.Relocation(
            limit,
            SHRINK_MOVE_PAGES,
            SHRINK_READ_LEAVES,
            pid -> {
              synchronized (free) {
                return free.isClean(pid);
              }
            },
            pid -> {
              synchronized (free) {
                free.markClean(pid);
              }
            });
    final long[] window = {System.nanoTime(), foregroundOps.sum()};
    final long[] paced = {System.nanoTime(), 0};
    r.preempt =
        () -> {
          if (SHRINK_MAX_READS > 0) {
            // asked every few pages: wait until the leaves read since are due at the rate
            final long due =
                paced[0] + (r.leavesRead - paced[1]) * 1_000_000_000L / SHRINK_MAX_READS;
            final long wait = due - System.nanoTime();
            if (wait > 0) {
              try {
                Thread.sleep(wait / 1_000_000L, (int) (wait % 1_000_000L));
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
              }
            }
            paced[0] = System.nanoTime();
            paced[1] = r.leavesRead;
          }
          final long ops = foregroundOps.sum();
          if (ops - window[1] > SHRINK_BUSY_OPS) {
            return true;
          }
          final long now = System.nanoTime();
          if (now - window[0] >= SHRINK_WINDOW_MILLIS * 1_000_000L) {
            window[0] = now;
            window[1] = ops;
          }
          return false;
        };
    boolean all = true;
    final int n = roots.length;
    for (int k = 0; k < n; k++) {
      final int t = (relocateFrom + k) % n;
      r.scanLeaves = scan[t];
      final long seen = r.leavesSeen;
      roots[t] = btree.relocate(roots[t], r, alloc);
      all &= BTree.relocatedClean(r);
      treeLeaves[t] = Math.max(treeLeaves[t], r.leavesSeen - seen);
    }
    relocateFrom = (relocateFrom + 1) % n;
    relocateSlices.incrementAndGet();
    if (r.preempted) {
      relocatePreempted.incrementAndGet();
    }
    relocatedPages.addAndGet(r.moved);
    relocateLeavesRead.addAndGet(r.leavesRead);
    relocateStuck = r.stuck;
    if (SHRINK_MAX_MBPS > 0) {
      // the pages moved and the free-page bitmap the checkpoint writes; the leaves read were
      // paced as they were read
      final long pages = r.moved + (SHRINK_MAX_READS > 0 ? 0 : r.leavesRead) + lastFreelistPages;
      final long bytes = pages * config.pageSize();
      relocateNotBefore = System.nanoTime() + bytes * 1_000L / SHRINK_MAX_MBPS;
    }
    if (all || (!r.cutShort && r.stuck > 0)) {
      // nothing left to move but runs with no room below the target yet: the moves pause until
      // the shrinker walks again, once frees waiting for readers may have made room
      cleanGen = gen;
    }
  }

  /**
   * Starts the thread that reads the branch pages of the trees named by -Dpagestore.keepBranchTrees
   * (comma separated hex ids, default 06,08,09: the flat accounts, the flat storage and the trie
   * nodes) every -Dpagestore.keepBranchesSeconds. Branches are read through the mapping, and the
   * kernel drops mapped pages nothing read for a while when leaves read since fill the memory; a
   * point read then waits for the disk at a branch as well as at its leaf. A pass over branches in
   * memory takes milliseconds.
   */
  private void startBranchKeeper() {
    if (KEEP_BRANCHES_SECONDS <= 0) {
      return;
    }
    final List<Integer> trees = new ArrayList<>();
    for (final String hex :
        System.getProperty("pagestore.keepBranchTrees", "06,08,09").split(",")) {
      if (!hex.isBlank()) {
        final int t = indexOf(java.util.HexFormat.of().parseHex(hex.trim()));
        if (t >= 0) {
          trees.add(t);
        }
      }
    }
    if (trees.isEmpty()) {
      return;
    }
    final Thread t =
        new Thread(
            () -> {
              try {
                long passes = 0;
                long slowestMs = 0;
                long reported = System.nanoTime();
                while (!closed.get()) {
                  final long t0 = System.nanoTime();
                  long pages = 0;
                  for (final int tree : trees) {
                    pages += touchBranches(tree);
                  }
                  final long ms = (System.nanoTime() - t0) / 1_000_000;
                  slowestMs = Math.max(slowestMs, ms);
                  if (passes++ == 0 || System.nanoTime() - reported >= 600_000_000_000L) {
                    LOG.info(
                        "branch pages kept in memory: {} pages ({} MB) read in {} ms; {} passes so"
                            + " far, the slowest since the last report took {} ms",
                        pages,
                        pages * file.pageSize() >> 20,
                        ms,
                        passes,
                        slowestMs);
                    slowestMs = 0;
                    reported = System.nanoTime();
                  }
                  Thread.sleep(KEEP_BRANCHES_SECONDS * 1000);
                }
              } catch (final InterruptedException e) {
                // closing
              } catch (final RuntimeException e) {
                if (!closed.get()) {
                  LOG.warn("keeping branch pages in memory stopped: {}", e.toString());
                }
              }
            },
            "pagestore-branches");
    t.setDaemon(true);
    branchKeeper = t;
    t.start();
  }

  /** Reads the branch pages of a tree through the mapping; returns how many it has. */
  long touchBranches(final int tree) {
    try (View v = view()) {
      return btree.touchBranches(v.roots.roots[tree], closed::get);
    }
  }

  /**
   * Starts the thread that punches holes in the page file where pages are free, so that free space
   * a sync left scattered over the file stops taking disk space. A punched page reads as zeros and
   * gets its blocks back when it is written again; only reusable pages, which no reader or durable
   * meta reaches, are punched, under the free lock so none is allocated meanwhile.
   */
  private void startTrimmer() {
    if (TRIM_SECONDS <= 0 || !file.canPunch()) {
      return;
    }
    final Thread t =
        new Thread(
            () -> {
              try {
                // the first pass soon after opening, the next ones once a while
                Thread.sleep(60_000);
                while (!closed.get()) {
                  trimPass();
                  Thread.sleep(TRIM_SECONDS * 1000);
                }
              } catch (final InterruptedException e) {
                // closing
              } catch (final RuntimeException e) {
                if (!closed.get()) {
                  LOG.warn("free page trimming stopped: {}", e.toString());
                }
              }
            },
            "pagestore-trim");
    t.setDaemon(true);
    trimmer = t;
    t.start();
  }

  /** Punches holes where reusable pages were not punched yet. */
  void trimPass() {
    final int[] from = {0};
    final int[] starts = new int[TRIM_BATCH];
    final int[] lens = new int[TRIM_BATCH];
    long runs = 0;
    long pages = 0;
    final long t0 = System.nanoTime();
    while (from[0] >= 0 && !closed.get()) {
      synchronized (free) {
        final int n = free.untrimmedRuns(from, TRIM_MIN_PAGES, starts, lens);
        for (int i = 0; i < n; i++) {
          if (!file.punch(starts[i], lens[i])) {
            LOG.info("free pages cannot be given back to this file system");
            return;
          }
          free.markTrimmed(starts[i], lens[i]);
          runs++;
          pages += lens[i];
        }
      }
    }
    if (runs > 0) {
      LOG.info(
          "gave the disk space of {} free pages ({} MB, {} runs) back in {} ms",
          pages,
          pages * config.pageSize() >> 20,
          runs,
          (System.nanoTime() - t0) / 1_000_000);
    }
  }

  /**
   * Sets up the key filters of the trees named by -Dpagestore.filterTrees: comma separated hex tree
   * ids, default 07 (code, which a sync probes for mostly absent keys), each optionally followed by
   * the number of keys to size its filter for, as in 08:1200M (default -Dpagestore.filterKeys,
   * 32M), and by the bits to spend on each, as in 08:1200M:5 (default -Dpagestore.filterBitsPerKey,
   * 10). A filter takes that many bits a key of heap, rounded up to a power of two: 10 let about 1
   * in 100 lookups of absent keys through to the pages, 5 about 1 in 10. Give the number of keys
   * the tree really has: the filter is tuned for it.
   *
   * <p>A filter saved by a clean close at the current version is loaded, if it has the size asked
   * for now. Otherwise an empty filter is installed right away, so every later commit adds its keys
   * to it, and a background thread adds the keys the tree holds now, from a view pinned here; the
   * filter is consulted once that is done. Opening never waits for a scan of a big tree.
   */
  private void buildFilters() {
    final KeyFilter[] f = new KeyFilter[treeIds.size()];
    final String spec = System.getProperty("pagestore.filterTrees", "07");
    final long expected = Long.getLong("pagestore.filterKeys", 32L << 20);
    for (final String item : spec.split(",")) {
      if (item.isBlank()) {
        continue;
      }
      final String[] parts = item.trim().split(":", 3);
      final String hex = parts[0];
      final long expectedKeys = parts.length > 1 ? parseCount(parts[1]) : expected;
      final int bitsPerKey =
          parts.length > 2
              ? Integer.parseInt(parts[2].trim())
              : Integer.getInteger("pagestore.filterBitsPerKey", 10);
      final long wantedBits = KeyFilter.bitsFor(expectedKeys, bitsPerKey);
      final int t = indexOf(java.util.HexFormat.of().parseHex(hex));
      if (t < 0) {
        continue;
      }
      final KeyFilter saved = KeyFilter.load(filterFile(t), current.applied);
      if (saved != null
          && saved.bitCount() == wantedBits
          && saved.hashes() == KeyFilter.hashesFor(wantedBits, expectedKeys)) {
        f[t] = saved;
        LOG.info(
            "key filter for tree {}: loaded, {} MB, {} hashes",
            hex,
            saved.bytes() >> 20,
            saved.hashes());
        continue;
      }
      final KeyFilter kf = new KeyFilter(expectedKeys, bitsPerKey);
      f[t] = kf;
      if (current.roots[t] == 0) {
        kf.markReady();
        continue;
      }
      final View v = view();
      final Thread builder =
          new Thread(
              () -> {
                final long t0 = System.nanoTime();
                long n = 0;
                // a scan in key order, which is mostly file order after a sync: read ahead
                scanOpened();
                try (v) {
                  for (final KeyCursor c = v.cursor(t).first(); c.isValid(); c.next()) {
                    if (closed.get()) {
                      return;
                    }
                    kf.add(c.key());
                    n++;
                  }
                  kf.markReady();
                  LOG.info(
                      "key filter for tree {}: {} keys, {} MB, {} hashes, built in {} ms",
                      hex,
                      n,
                      kf.bytes() >> 20,
                      kf.hashes(),
                      (System.nanoTime() - t0) / 1_000_000);
                } catch (final RuntimeException e) {
                  if (!closed.get()) {
                    LOG.warn("key filter for tree {} not built: {}", hex, e.toString());
                  }
                } finally {
                  scanClosed();
                }
              },
              "pagestore-keyfilter-" + hex);
      builder.setDaemon(true);
      filterBuilders.add(builder);
      builder.start();
    }
    filters = f;
  }

  // a count such as 1200000, 1200K, 1200M or 2G
  static long parseCount(final String s) {
    final String t = s.trim().toUpperCase(java.util.Locale.ROOT);
    final char last = t.charAt(t.length() - 1);
    final long unit =
        last == 'K' ? 1_000L : last == 'M' ? 1_000_000L : last == 'G' ? 1_000_000_000L : 1;
    return Long.parseLong(unit == 1 ? t : t.substring(0, t.length() - 1)) * unit;
  }

  private Path filterFile(final int tree) {
    return dir.resolve(
        "keyfilter-" + java.util.HexFormat.of().formatHex(treeIds.get(tree)) + ".bin");
  }

  /** Saves the ready key filters as of the last applied commit; at close, with nothing buffered. */
  private void saveFilters() {
    final KeyFilter[] f = filters;
    for (int t = 0; t < f.length; t++) {
      final Path file = filterFile(t);
      try {
        if (f[t] != null && f[t].ready()) {
          f[t].save(file, current.applied);
        } else {
          java.nio.file.Files.deleteIfExists(file);
        }
      } catch (final java.io.IOException e) {
        LOG.warn("key filter for tree {} not saved: {}", t, e.toString());
      }
    }
  }

  // point reads per tree and outcome: the share of absent keys says whether a key filter pays
  public static final int READ_FOUND = 0;
  public static final int READ_ABSENT = 1; // descended to a leaf, not there
  public static final int READ_FILTERED = 2; // ruled out by the key filter, no page read
  private static final int TREE_SLOTS = 256;
  private final java.util.concurrent.atomic.LongAdder[] reads = newReadCounters();

  private static java.util.concurrent.atomic.LongAdder[] newReadCounters() {
    final java.util.concurrent.atomic.LongAdder[] a =
        new java.util.concurrent.atomic.LongAdder[TREE_SLOTS * 3];
    for (int i = 0; i < a.length; i++) {
      a[i] = new java.util.concurrent.atomic.LongAdder();
    }
    return a;
  }

  private void countRead(final int tree, final int outcome) {
    if (tree < TREE_SLOTS) {
      reads[tree * 3 + outcome].increment();
    }
  }

  private byte[] counted(final int tree, final byte[] value) {
    countRead(tree, value == null ? READ_ABSENT : READ_FOUND);
    return value;
  }

  private boolean counted(final int tree, final boolean found) {
    countRead(tree, found ? READ_FOUND : READ_ABSENT);
    return found;
  }

  /** Point reads of a tree with the given outcome (READ_*) since the store was opened. */
  public long readCount(final int tree, final int outcome) {
    return tree < TREE_SLOTS ? reads[tree * 3 + outcome].sum() : 0;
  }

  /** A printable name of tree: its id as text when printable, else as hex. */
  public String treeLabel(final int tree) {
    return treeName(treeIds.get(tree));
  }

  private boolean ruledOut(final int tree, final byte[] key) {
    final KeyFilter[] f = filters;
    if (tree < f.length && f[tree] != null && f[tree].ready() && !f[tree].mightContain(key)) {
      countRead(tree, READ_FILTERED);
      return true;
    }
    return false;
  }

  private void addToFilter(final int tree, final byte[] key) {
    final KeyFilter[] f = filters;
    if (tree < f.length && f[tree] != null) {
      f[tree].add(key);
    }
  }

  public static PageStore open(final Path dir, final Config config, final List<byte[]> trees) {
    return new PageStore(dir, config, trees, List.of(), List.of(), List.of());
  }

  /** Opens the store; values of new trees listed in compressedTrees are compressed. */
  public static PageStore open(
      final Path dir,
      final Config config,
      final List<byte[]> trees,
      final List<byte[]> compressedTrees) {
    return open(dir, config, trees, compressedTrees, List.of());
  }

  /** Opens the store; values of new trees listed in trieTrees use the trie-node codec. */
  public static PageStore open(
      final Path dir,
      final Config config,
      final List<byte[]> trees,
      final List<byte[]> compressedTrees,
      final List<byte[]> trieTrees) {
    return new PageStore(dir, config, trees, compressedTrees, trieTrees, List.of());
  }

  /**
   * Opens the store; large values written to the trees listed in blobTrees from now on are kept in
   * the blob log (see {@link BlobLog}) instead of overflow pages.
   */
  public static PageStore open(
      final Path dir,
      final Config config,
      final List<byte[]> trees,
      final List<byte[]> compressedTrees,
      final List<byte[]> trieTrees,
      final List<byte[]> blobTrees) {
    return new PageStore(dir, config, trees, compressedTrees, trieTrees, blobTrees);
  }

  /** Bytes of the values in the blob log, and the files they are in. For tests and gauges. */
  long blobBytes() {
    return blobs.liveBytes();
  }

  int blobFiles() {
    return blobs.fileCount();
  }

  public boolean isCompressed(final int tree) {
    return encoded[tree] != ValueCodec.NONE;
  }

  private byte[] decode(final int tree, final byte[] stored) {
    return ValueCodec.decode(encoded[tree], stored);
  }

  public int indexOf(final byte[] treeId) {
    for (int i = 0; i < treeIds.size(); i++) {
      if (Arrays.equals(treeIds.get(i), treeId)) {
        return i;
      }
    }
    return -1;
  }

  public int treeCount() {
    return treeIds.size();
  }

  public BTree btree() {
    return btree;
  }

  public ReaderRegistry readers() {
    return readers;
  }

  public Config config() {
    return config;
  }

  public boolean isClosed() {
    return closed.get();
  }

  // =====================================================================================
  // reads
  // =====================================================================================

  public byte[] get(final int tree, final byte[] key) {
    foregroundOps.increment();
    if (ruledOut(tree, key)) {
      return null;
    }
    final Roots r = readers.enterShort(currentSupplier);
    try {
      return counted(tree, read(r, tree, key));
    } finally {
      readers.exitShort(r);
    }
  }

  public boolean contains(final int tree, final byte[] key) {
    foregroundOps.increment();
    if (ruledOut(tree, key)) {
      return false;
    }
    final Roots r = readers.enterShort(currentSupplier);
    try {
      return counted(tree, has(r, tree, key));
    } finally {
      readers.exitShort(r);
    }
  }

  /** The value of key in state r: the buffered one if any, else the tree's; decoded. */
  private byte[] read(final Roots r, final int tree, final byte[] key) {
    final byte[] b = r.find(tree, key);
    if (b != Runs.MISSING) {
      return b == null ? null : decode(tree, b);
    }
    final EntryCache c = entryCache;
    if (c == null || !entryCached[tree]) {
      return decode(tree, readPages(tree, pagesOf(r, tree, key), key));
    }
    // a graft's entries are not in the pages the cache stands for yet
    final BTree.Graft g = r.hasPending(tree) ? r.graft(tree, key) : null;
    if (g != null || !c.usableAt(r.version)) {
      cacheStats[tree * 3 + CACHE_BYPASSED].increment();
      return decode(tree, readPages(tree, g != null ? g.root() : r.roots[tree], key));
    }
    final long hash = EntryCache.hash(tree, key);
    final byte[] cached = c.get(tree, key, hash, r.version);
    if (cached != null) {
      cacheStats[tree * 3 + CACHE_HIT].increment();
      if (cached == EntryCache.ABSENT) {
        return null;
      }
      final byte[] value = decode(tree, cached);
      // the cached array stays the cache's own
      return value == cached ? cached.clone() : value;
    }
    cacheStats[tree * 3 + CACHE_MISS].increment();
    final byte[] stored = readPages(tree, r.roots[tree], key);
    c.add(tree, key, hash, stored, r.version);
    final byte[] value = decode(tree, stored);
    return value == stored && stored != null ? stored.clone() : value;
  }

  private byte[] readPages(final int tree, final long root, final byte[] key) {
    if (!READ_STATS) {
      return btree.get(root, key);
    }
    final long t0 = System.nanoTime();
    final byte[] stored = btree.get(root, key);
    countRead(tree, System.nanoTime() - t0);
    return stored;
  }

  // ---- the entry cache: see EntryCache ----
  private static final long ENTRY_CACHE_BYTES = Long.getLong("pagestore.entryCacheMB", 0) << 20;
  // the size expected of a key and its value together, which sizes the table
  private static final int ENTRY_CACHE_ENTRY_BYTES =
      Integer.getInteger("pagestore.entryCacheEntryBytes", 128);
  private static final int ENTRY_CACHE_MAX_VALUE =
      Integer.getInteger("pagestore.entryCacheMaxValue", 1024);
  // whether a checkpoint's entries only replace those cached already, or are all cached
  private static final boolean ENTRY_CACHE_ONLY_KNOWN =
      "update".equals(System.getProperty("pagestore.entryCacheWrites"));
  private static final int CACHE_HIT = 0;
  private static final int CACHE_MISS = 1;
  private static final int CACHE_BYPASSED = 2;
  private final EntryCache entryCache; // null: none
  private final boolean[] entryCached; // per tree
  private final java.util.concurrent.atomic.LongAdder[] cacheStats; // per tree: CACHE_*

  /**
   * Puts the entries a checkpoint applied to the pages into the entry cache, before its roots are
   * published: from then on readers find these keys in the pages, not in the buffer. Readers of
   * states older than the frozen one do not hold all of these commits and stop using the cache.
   */
  private void cacheApplied(final Roots frozen, final BTree.Ops[] applied) {
    final EntryCache c = entryCache;
    c.raise(frozen.version);
    // a bulk load writes more than is worth caching, and grafts put whole ranges into the pages
    boolean clear = bulkLoadsOpen.get() > 0;
    for (int t = 0; t < frozen.frozen.length && !clear; t++) {
      clear = frozen.frozen[t] != null && frozen.frozen[t].graftCount() > 0;
    }
    if (clear) {
      c.clear();
      return;
    }
    for (int t = 0; t < applied.length; t++) {
      final BTree.Ops o = applied[t];
      if (o != null && entryCached[t]) {
        for (int k = 0; k < o.size(); k++) {
          c.written(t, o.keys()[k], o.vals()[k], ENTRY_CACHE_ONLY_KNOWN);
        }
      }
    }
  }

  /** Reads answered by the entry cache since its statistics were last logged. */
  public long entryCacheHits() {
    long n = 0;
    for (int t = 0; cacheStats != null && t < entryCached.length; t++) {
      n += cacheStats[t * 3 + CACHE_HIT].sum();
    }
    return n;
  }

  /** Logs and resets the entry cache's statistics. On the syncer thread. */
  private void logCacheStats(final double seconds) {
    final EntryCache c = entryCache;
    if (c == null) {
      return;
    }
    final StringBuilder b = new StringBuilder();
    for (int t = 0; t < entryCached.length; t++) {
      final long hit = cacheStats[t * 3 + CACHE_HIT].sumThenReset();
      final long miss = cacheStats[t * 3 + CACHE_MISS].sumThenReset();
      final long bypassed = cacheStats[t * 3 + CACHE_BYPASSED].sumThenReset();
      if (hit + miss + bypassed == 0) {
        continue;
      }
      b.append(
          String.format(
              "%s tree %s: %d hits (%.0f/s, %.1f%%), %d misses, %d not allowed",
              b.length() == 0 ? "" : " |",
              treeLabel(t),
              hit,
              hit / seconds,
              100.0 * hit / (hit + miss + bypassed),
              miss,
              bypassed));
    }
    LOG.info(
        "entry cache in the last {} s: {} entries of {}, {} MB, {} dropped for room;{}",
        Math.round(seconds),
        c.entries(),
        c.capacity(),
        c.bytes() >> 20,
        c.evictedThenReset(),
        b);
  }

  // ---- read statistics per tree: where the reads that wait for the disk go ----
  private static final boolean READ_STATS =
      !"false".equals(System.getProperty("pagestore.readStats"));
  // a read of the tree's pages that took longer waited for the disk, or nearly always did
  private static final long SLOW_READ_NANOS = Long.getLong("pagestore.slowReadMicros", 150) * 1000;
  private static final long READ_STATS_SECONDS = Long.getLong("pagestore.readStatsSeconds", 600);
  // per tree: reads of its pages, their time, the slow ones and theirs
  private volatile java.util.concurrent.atomic.LongAdder[][] readStats;
  private long readStatsAt = System.nanoTime();

  private void countRead(final int tree, final long nanos) {
    java.util.concurrent.atomic.LongAdder[][] s = readStats;
    if (s == null || tree >= s.length) {
      synchronized (this) {
        s = readStats;
        if (s == null || tree >= s.length) {
          final java.util.concurrent.atomic.LongAdder[][] grown =
              new java.util.concurrent.atomic.LongAdder[treeIds.size()][4];
          for (int t = 0; t < grown.length; t++) {
            for (int k = 0; k < 4; k++) {
              grown[t][k] =
                  s != null && t < s.length ? s[t][k] : new java.util.concurrent.atomic.LongAdder();
            }
          }
          readStats = s = grown;
        }
      }
      if (tree >= s.length) {
        return;
      }
    }
    s[tree][0].increment();
    s[tree][1].add(nanos);
    if (nanos >= SLOW_READ_NANOS) {
      s[tree][2].increment();
      s[tree][3].add(nanos);
    }
  }

  // the point reads counted at the last log, per tree and outcome
  private final long[] readsLogged = new long[TREE_SLOTS * 3];

  /** Logs how the point reads since the last log ended: found, absent, ruled out by a filter. */
  private void logReadOutcomes(final double seconds) {
    final StringBuilder b = new StringBuilder();
    for (int t = 0; t < treeIds.size() && t < TREE_SLOTS; t++) {
      final long[] d = new long[3];
      for (int k = 0; k < 3; k++) {
        final long now = reads[t * 3 + k].sum();
        d[k] = now - readsLogged[t * 3 + k];
        readsLogged[t * 3 + k] = now;
      }
      final long all = d[0] + d[1] + d[2];
      if (all == 0) {
        continue;
      }
      b.append(
          String.format(
              "%s tree %s: %d found, %d absent after a lookup (%.1f%%), %d ruled out by the key"
                  + " filter (%.1f%%)",
              b.length() == 0 ? "" : " |",
              treeLabel(t),
              d[READ_FOUND],
              d[READ_ABSENT],
              100.0 * d[READ_ABSENT] / all,
              d[READ_FILTERED],
              100.0 * d[READ_FILTERED] / all));
    }
    if (b.length() > 0) {
      LOG.info("point reads in the last {} s:{}", Math.round(seconds), b);
    }
  }

  /** Logs and resets the read statistics, every READ_STATS_SECONDS. On the syncer thread. */
  private void logReadStats() {
    final java.util.concurrent.atomic.LongAdder[][] s = readStats;
    final long now = System.nanoTime();
    if (s == null || now - readStatsAt < READ_STATS_SECONDS * 1_000_000_000L) {
      return;
    }
    final double seconds = (now - readStatsAt) / 1e9;
    readStatsAt = now;
    logCacheStats(seconds);
    logReadOutcomes(seconds);
    final StringBuilder b = new StringBuilder();
    for (int t = 0; t < s.length; t++) {
      final long n = s[t][0].sumThenReset();
      final long ns = s[t][1].sumThenReset();
      final long slow = s[t][2].sumThenReset();
      final long slowNs = s[t][3].sumThenReset();
      if (n == 0) {
        continue;
      }
      b.append(
          String.format(
              "%s tree %s: %d reads (%.0f/s), %.1f s in all; %d slow (%.0f/s, %.2f%%), %.1f s,"
                  + " %.2f ms each",
              b.length() == 0 ? "" : " |",
              treeLabel(t),
              n,
              n / seconds,
              ns / 1e9,
              slow,
              slow / seconds,
              100.0 * slow / n,
              slowNs / 1e9,
              slow == 0 ? 0 : slowNs / 1e6 / slow));
    }
    if (b.length() > 0) {
      LOG.info(
          "reads of tree pages in the last {} s (slow: {} µs or more):{}",
          Math.round(seconds),
          SLOW_READ_NANOS / 1000,
          b);
    }
  }

  private boolean has(final Roots r, final int tree, final byte[] key) {
    final byte[] b = r.find(tree, key);
    if (b != Runs.MISSING) {
      return b != null;
    }
    final EntryCache c = entryCache;
    if (c != null
        && entryCached[tree]
        && c.usableAt(r.version)
        && !(r.hasPending(tree) && r.graft(tree, key) != null)) {
      final byte[] cached = c.get(tree, key, EntryCache.hash(tree, key), r.version);
      if (cached != null) {
        cacheStats[tree * 3 + CACHE_HIT].increment();
        return cached != EntryCache.ABSENT;
      }
    }
    if (!READ_STATS) {
      return btree.contains(pagesOf(r, tree, key), key);
    }
    final long t0 = System.nanoTime();
    final boolean found = btree.contains(pagesOf(r, tree, key), key);
    countRead(tree, System.nanoTime() - t0);
    return found;
  }

  /** The root of the pages that hold key in state r: a graft's, if its range holds key. */
  private static long pagesOf(final Roots r, final int tree, final byte[] key) {
    final BTree.Graft g = r.hasPending(tree) ? r.graft(tree, key) : null;
    return g != null ? g.root() : r.roots[tree];
  }

  public byte[][] multiGet(final int tree, final List<byte[]> keys) {
    foregroundOps.add(keys.size());
    final byte[][] out = new byte[keys.size()][];
    final Roots r = readers.enterShort(currentSupplier);
    try {
      for (int i = 0; i < out.length; i++) {
        out[i] = ruledOut(tree, keys.get(i)) ? null : counted(tree, read(r, tree, keys.get(i)));
      }
    } finally {
      readers.exitShort(r);
    }
    return out;
  }

  /** A pinned, consistent view of every tree. Close it to let its pages be reused. */
  public View view() {
    return new View(readers.pinLatest(currentSupplier));
  }

  /** A consistent view of the store at one version. */
  public final class View implements AutoCloseable {
    private final Roots roots;
    private final AtomicBoolean released = new AtomicBoolean();

    private View(final Roots roots) {
      this.roots = roots;
    }

    public long version() {
      return roots.version;
    }

    public byte[] get(final int tree, final byte[] key) {
      foregroundOps.increment();
      return ruledOut(tree, key) ? null : counted(tree, read(roots, tree, key));
    }

    public boolean contains(final int tree, final byte[] key) {
      foregroundOps.increment();
      return !ruledOut(tree, key) && counted(tree, has(roots, tree, key));
    }

    public KeyCursor cursor(final int tree) {
      foregroundOps.increment();
      final Cursor c = new Cursor(btree, roots.roots[tree], encoded[tree]);
      if (!roots.hasPending(tree)) {
        return c;
      }
      final List<BTree.Graft> grafts = roots.grafts(tree);
      final Cursor[] trees = new Cursor[1 + grafts.size()];
      trees[0] = c;
      for (int i = 0; i < grafts.size(); i++) {
        trees[i + 1] = new Cursor(btree, grafts.get(i).root(), encoded[tree]);
      }
      return new MergedCursor(roots.runs(tree), trees, encoded[tree]);
    }

    @Override
    public void close() {
      if (released.compareAndSet(false, true)) {
        readers.unpin(roots.version);
      }
    }
  }

  // =====================================================================================
  // writes
  // =====================================================================================

  /**
   * Pages freed by an apply, handed to the free space once the version that drops them is known.
   */
  private static final class Frees {
    private long[] pids = new long[1024];
    private int[] counts = new int[1024];
    private int n;

    void add(final long pid, final int pages) {
      if (n == pids.length) {
        pids = Arrays.copyOf(pids, n * 2);
        counts = Arrays.copyOf(counts, n * 2);
      }
      pids[n] = pid;
      counts[n++] = pages;
    }
  }

  // a writer fills one run of contiguous pages at a time, so that its pages go out in large writes
  private static final int EXTENT_PAGES = Integer.getInteger("pagestore.extentPages", 256);
  private static final int EXTENT_MIN_PAGES = 32;
  // free pages, as a share of the file in percent, left scattered while runs come from the end of
  // the file; past it, the free pages are used one by one. A bulk load leaves any number scattered:
  // a sync writes fast first and the head reuses them afterwards, a few pages per block
  private static final int SPARE_PERCENT = Integer.getInteger("pagestore.sparePercent", 5);

  /** A run of allocated pages handed out in order. Its methods run under the free lock. */
  private final class Extent {
    private long next;
    private long end;
    private final int[] length = new int[1];
    // no run was found: this writer takes free pages one by one, rather than search for every page
    private boolean scattered;

    long allocate(final int pages) {
      if (EXTENT_PAGES <= 1 || pages > EXTENT_MIN_PAGES || scattered) {
        return free.allocate(pages);
      }
      if (end - next < pages) {
        release();
        final long spare =
            bulkLoadsOpen.get() > 0 ? Long.MAX_VALUE : free.nextPid() * SPARE_PERCENT / 100;
        final long run =
            free.allocateRun(
                EXTENT_MIN_PAGES, Math.max(EXTENT_PAGES, EXTENT_MIN_PAGES), spare, length);
        if (run < 0) {
          scattered = true;
          return free.allocate(pages);
        }
        next = run;
        end = next + length[0];
      }
      final long pid = next;
      next += pages;
      return pid;
    }

    /** Gives back the pages not handed out. */
    void release() {
      free.unallocate(next, (int) (end - next));
      next = 0;
      end = 0;
      scattered = false;
    }
  }

  private final class VersionAlloc implements BTree.Alloc {
    private final Extent extent = new Extent();
    private final long version;
    private final Staging stage;
    // non-null: frees are collected, for a version not known yet
    private final Frees deferred;
    // the tree being written, where its large values go to the blob log; else -1
    private int blobsOf = -1;

    /** Before the writes to a tree: where its large values go. */
    void writing(final int tree) {
      blobsOf = tree >= 0 && blobTree[tree] ? tree : -1;
    }

    @Override
    public boolean blobs() {
      return blobsOf >= 0;
    }

    @Override
    public long appendBlob(final byte[] value) {
      return blobs.append(value);
    }

    @Override
    public boolean hasBlobLog() {
      return true;
    }

    VersionAlloc(final long version) {
      this(version, staging);
    }

    VersionAlloc(final long version, final Staging stage) {
      this.version = version;
      this.stage = stage;
      this.deferred = null;
    }

    VersionAlloc(final Staging stage, final Frees deferred) {
      this.version = -1;
      this.stage = stage;
      this.deferred = deferred;
    }

    @Override
    public MemorySegment stage(final long pid, final int pages) {
      return stage.stage(pid, pages);
    }

    @Override
    public void safePoint() {
      // A large commit (a group of many queued batches, or a merge chunk) writes its pages out as
      // they fill up instead of holding them all on the heap: at a safe point every staged page
      // is complete, and until the commit is published nothing reachable points at them.
      // finishRoot() reads a page that is no longer staged from the file.
      if (stage.stagedPages() >= STAGE_FLUSH_PAGES) {
        stage.flush(false);
      }
    }

    @Override
    public MemorySegment staged(final long pid) {
      return stage.staged(pid);
    }

    @Override
    public long allocate(final int pages) {
      synchronized (free) {
        pagesSinceCheckpoint += pages;
        return extent.allocate(pages);
      }
    }

    @Override
    public long allocateBelow(final int pages, final long limit) {
      synchronized (free) {
        final long pid = free.allocateBelow(pages, limit);
        if (pid >= 0) {
          pagesSinceCheckpoint += pages;
        }
        return pid;
      }
    }

    /** The write is over: the pages of its run it did not use are free again. */
    void done() {
      synchronized (free) {
        extent.release();
      }
    }

    @Override
    public void free(final long pid, final int pages) {
      if (deferred != null) {
        deferred.add(pid, pages);
        return;
      }
      synchronized (free) {
        freeAt(pid, pages, version);
      }
    }
  }

  // a bulk load writes and scans trees in key order, where read-ahead pays; at the head it does not
  private void bulkLoadOpened() {
    bulkLoadsOpen.incrementAndGet();
    scanOpened();
  }

  private void bulkLoadClosed() {
    bulkLoadsOpen.decrementAndGet();
    scanClosed();
  }

  // work that reads trees in key order: bulk loads, and the scans that build key filters
  private final java.util.concurrent.atomic.AtomicInteger scansOpen =
      new java.util.concurrent.atomic.AtomicInteger();

  private void scanOpened() {
    if (scansOpen.incrementAndGet() == 1) {
      file.readAhead(true);
    }
  }

  private void scanClosed() {
    if (scansOpen.decrementAndGet() == 0) {
      file.readAhead(false);
    }
  }

  // whether the pages a checkpoint frees are dropped from the kernel's page cache
  private static final boolean DROP_FREED =
      !"false".equals(System.getProperty("pagestore.dropFreed"));

  /** Drops the pages freed by a checkpoint from the page cache, run by run. */
  private void dropFreed(final Frees frees) {
    final long[] pids = new long[frees.n];
    int n = 0;
    for (int i = 0; i < frees.n; i++) {
      if (!BlobLog.isBlob(frees.pids[i])) {
        // the count fits below: a run of pages is far shorter than 2^20
        pids[n++] = frees.pids[i] << 20 | frees.counts[i];
      }
    }
    Arrays.sort(pids, 0, n);
    long start = -1;
    long end = -1;
    for (int i = 0; i < n; i++) {
      final long pid = pids[i] >>> 20;
      final long count = pids[i] & 0xFFFFF;
      if (pid != end) {
        if (end > start) {
          file.dropFromCache(start, end - start);
        }
        start = pid;
      }
      end = pid + count;
    }
    if (end > start) {
      file.dropFromCache(start, end - start);
    }
  }

  /** Frees pages, or a value in the blob log, at the current epoch. Under the free lock. */
  private void freeAt(final long pid, final int count, final long version) {
    if (BlobLog.isBlob(pid)) {
      blobs.free(pid, count, captured, version);
    } else {
      free.free(pid, count, captured, version);
    }
  }

  /**
   * Commits the batch atomically. Batches committed concurrently are applied together, as one
   * version: the committer that gets the write lock applies every batch queued by then.
   */
  public void commit(final Batch batch) {
    if (batch.isEmpty()) {
      return;
    }
    throwIfClosed();
    // compress on the committing thread, outside the write lock
    batch.encode(encoded);
    final Waiter w = new Waiter(batch);
    commitQueue.add(w);
    writeLock.lock();
    try {
      if (!w.done) {
        commitQueued();
      }
    } finally {
      writeLock.unlock();
    }
    if (w.error != null) {
      throw w.error;
    }
  }

  /** Commits the batch only if no other commit is in progress. */
  public boolean tryCommit(final Batch batch) {
    if (batch.isEmpty()) {
      return true;
    }
    if (!writeLock.tryLock()) {
      return false;
    }
    batch.encode(encoded);
    final Waiter w = new Waiter(batch);
    try {
      commitQueue.add(w);
      commitQueued();
    } finally {
      writeLock.unlock();
    }
    if (w.error != null) {
      throw w.error;
    }
    return true;
  }

  /** Applies every queued batch as one commit. Under the write lock. */
  private void commitQueued() {
    final List<Waiter> group = new ArrayList<>();
    Waiter next;
    while ((next = commitQueue.poll()) != null) {
      group.add(next);
    }
    if (group.isEmpty()) {
      return;
    }
    try {
      final Batch merged;
      if (group.size() == 1) {
        merged = group.get(0).batch;
      } else {
        merged = new Batch(treeIds.size());
        for (final Waiter g : group) {
          merged.addAll(g.batch);
        }
      }
      applyBatch(merged);
    } catch (final RuntimeException e) {
      for (final Waiter g : group) {
        g.error = e;
      }
    } finally {
      for (final Waiter g : group) {
        g.done = true;
      }
    }
  }

  private void applyBatch(final Batch batch) {
    foregroundOps.increment();
    final int n = batch.trees();
    int used = 0;
    final int[] trees = new int[n];
    final BTree.Ops[] ops = new BTree.Ops[n];
    for (int t = 0; t < n; t++) {
      final BTree.Ops o = batch.sorted(t);
      if (o != null) {
        trees[used] = t;
        ops[used] = o;
        used++;
      }
    }
    final int[] usedTrees = Arrays.copyOf(trees, used);
    final BTree.Ops[] usedOps = Arrays.copyOf(ops, used);
    final long seq = lastSeq + 1;
    logged(seq, usedTrees, usedOps);
    buffer(seq, usedTrees, usedOps);
    maybeCheckpoint();
  }

  /**
   * Appends a commit to the write-ahead log, without its operations on trees being bulk loaded:
   * like a bulk writer's entries, those are durable at the next checkpoint, and a crash before it
   * loses them while it keeps the rest of the commit.
   */
  private void logged(final long seq, final int[] trees, final BTree.Ops[] ops) {
    int keep = 0;
    for (final int t : trees) {
      if (!bulkLoading(t)) {
        keep++;
      }
    }
    if (keep == trees.length) {
      wal.append(seq, trees, ops);
      return;
    }
    final int[] walTrees = new int[keep];
    final BTree.Ops[] walOps = new BTree.Ops[keep];
    int n = 0;
    for (int i = 0; i < trees.length; i++) {
      if (!bulkLoading(trees[i])) {
        walTrees[n] = trees[i];
        walOps[n++] = ops[i];
      }
    }
    // an empty record still moves the sequence on for the replay
    wal.append(seq, walTrees, walOps);
  }

  /**
   * Publishes a commit's operations on top of the buffered ones; its pages are written by the next
   * checkpoint. Under the write lock (or while opening).
   */
  private void buffer(final long seq, final int[] trees, final BTree.Ops[] ops) {
    // only commits and freezes change the active runs, both under the write lock
    final Runs[] active = Arrays.copyOf(current.active, treeIds.size());
    for (int i = 0; i < trees.length; i++) {
      final BTree.Ops o = ops[i];
      // before the publish below: a reader that sees the new state sees the bits
      for (int k = 0; k < o.size(); k++) {
        if (o.vals()[k] != null) {
          addToFilter(trees[i], o.keys()[k]);
        }
      }
      final long bytes = Runs.bytesOf(o);
      final Runs prior = active[trees[i]] == null ? Runs.EMPTY : active[trees[i]];
      active[trees[i]] = prior.add(o, bytes);
      activeBytes += bytes;
    }
    synchronized (publishLock) {
      final Roots c = current;
      current = new Roots(c.version + 1, seq, c.applied, c.roots, active, c.frozen);
    }
    lastSeq = seq;
  }

  /**
   * Publishes a bulk writer's entries on top of the buffered operations, which its keys are in the
   * filter for already. Not in the write-ahead log: durable at the next checkpoint. Under the write
   * lock.
   */
  private void bufferRun(final int tree, final BTree.Ops ops) {
    final Runs[] active = Arrays.copyOf(current.active, treeIds.size());
    final long bytes = Runs.bytesOf(ops);
    final Runs prior = active[tree] == null ? Runs.EMPTY : active[tree];
    active[tree] = prior.add(ops, bytes);
    activeBytes += bytes;
    synchronized (publishLock) {
      final Roots c = current;
      current = new Roots(c.version + 1, c.seq, c.applied, c.roots, active, c.frozen);
    }
  }

  /**
   * Publishes a tree built by a bulk writer, to be put into the pages by the next checkpoint as it
   * is, if nothing buffered nor the pages hold a key of its range; returns whether it did. Not in
   * the write-ahead log. Under the write lock.
   */
  private boolean bufferGraft(final int tree, final BTree.Graft g) {
    final Roots r = readers.enterShort(currentSupplier);
    try {
      for (final Runs runs :
          new Runs[] {
            tree < r.active.length ? r.active[tree] : null,
            tree < r.frozen.length ? r.frozen[tree] : null
          }) {
        if (runs != null && runs.overlaps(g.first(), g.last())) {
          return false;
        }
      }
      if (r.roots[tree] != 0) {
        final Cursor c = new Cursor(btree, r.roots[tree]).seekGE(g.first());
        if (c.isValid() && c.compareKeyTo(g.last()) <= 0) {
          return false;
        }
      }
    } finally {
      readers.exitShort(r);
    }
    final Runs[] active = Arrays.copyOf(current.active, treeIds.size());
    // the heap it holds: its leaves' page ids and separators
    final long bytes = (long) g.leaves().size() * 64;
    final Runs prior = active[tree] == null ? Runs.EMPTY : active[tree];
    active[tree] = prior.addGraft(g, bytes);
    activeBytes += bytes;
    synchronized (publishLock) {
      final Roots c = current;
      current = new Roots(c.version + 1, c.seq, c.applied, c.roots, active, c.frozen);
    }
    return true;
  }

  private void promote() {
    synchronized (free) {
      final long minReader = readers.minVersion();
      free.promote(completed, minReader);
      blobs.promote(completed, minReader);
    }
  }

  /**
   * Before a change to the pages of tree outside the buffer (a clear, a bulk load): the commits
   * buffered for it go into its pages first, as they are older, and no apply is running. Under the
   * write lock.
   */
  private void quiesce(final int tree) {
    awaitInflight();
    if (current.hasPending(tree)) {
      startCheckpoint();
      awaitInflight();
    }
  }

  /** Publishes new roots, keeping the buffered commits. Under the write lock, no apply running. */
  private void publishRoots(final long version, final long[] roots) {
    if (entryCache != null) {
      // pages changed outside a checkpoint: nothing cached is known to hold
      entryCache.raise(version);
      entryCache.clear();
    }
    synchronized (publishLock) {
      final Roots c = current;
      current = new Roots(version, c.seq, c.applied, roots, c.active, c.frozen);
    }
  }

  /** Empties a tree. Durable when it returns. */
  public void clear(final int tree) {
    throwIfClosed();
    final java.util.concurrent.Future<?> durable;
    writeLock.lock();
    try {
      quiesce(tree);
      final Roots r = current;
      final long version = r.version + 1;
      btree.freeTree(r.roots[tree], new VersionAlloc(version));
      final long[] roots = r.roots.clone();
      roots[tree] = 0;
      publishRoots(version, roots);
      durable = captureCheckpoint();
    } finally {
      writeLock.unlock();
    }
    awaitUninterruptibly(durable);
  }

  /**
   * Heap the bulk writers may hold between them before they write their entries to pages instead:
   * held entries go into the buffer at commit, without building a tree of their own first.
   */
  private static final long BULK_HEAP_BYTES = Long.getLong("pagestore.bulkHeapMB", 1024) << 20;

  /**
   * During a bulk load of its tree, a bulk writer holding more than this builds a tree of its own
   * in pages, which goes into the tree as it is if no other entry lies in its range: written once.
   */
  private static final long BULK_GRAFT_BYTES = Long.getLong("pagestore.bulkGraftKB", 512) << 10;

  // bulk writers' trees: put into the pages as they are, merged by a checkpoint after all, and
  // read back at commit as something held a key of their range
  private final java.util.concurrent.atomic.AtomicLong grafted =
      new java.util.concurrent.atomic.AtomicLong();
  private final java.util.concurrent.atomic.AtomicLong graftsMerged =
      new java.util.concurrent.atomic.AtomicLong();
  private final java.util.concurrent.atomic.AtomicLong graftsRefused =
      new java.util.concurrent.atomic.AtomicLong();

  /** Bulk writers' trees put into the pages as they are, merged instead, and read back instead. */
  public long[] graftCounts() {
    return new long[] {grafted.get(), graftsMerged.get(), graftsRefused.get()};
  }

  private final java.util.concurrent.atomic.AtomicLong bulkHeld =
      new java.util.concurrent.atomic.AtomicLong();

  // per tree, the bulk loads open on it
  private final java.util.concurrent.atomic.AtomicIntegerArray bulkLoads;

  // the trees bulk loading, counted once per load of each
  private final java.util.concurrent.atomic.AtomicInteger bulkLoadsOpen =
      new java.util.concurrent.atomic.AtomicInteger();

  private boolean bulkLoading(final int tree) {
    return bulkLoads.get(tree) > 0;
  }

  /**
   * A bulk load of some trees, such as a sync that starts them over and starts over again if it
   * fails: until it ends for a tree, the bulk writers and the commits of that tree do not make
   * their entries durable, which the next checkpoint does (the commits log only their other trees),
   * and a crash can lose them while it keeps commits that came after. Ending the load makes
   * everything committed so far durable.
   */
  public final class BulkLoad implements AutoCloseable {
    private final boolean[] open;

    private BulkLoad(final int[] trees) {
      this.open = new boolean[treeIds.size()];
      for (final int t : trees) {
        if (!open[t]) {
          open[t] = true;
          bulkLoads.incrementAndGet(t);
          bulkLoadOpened();
        }
      }
    }

    /** Ends the load of one tree: its bulk writers commit durably again. */
    public synchronized void end(final int tree) {
      if (tree < 0 || tree >= open.length || !open[tree]) {
        throw new IllegalArgumentException("the load was not started with tree " + tree);
      }
      open[tree] = false;
      bulkLoads.decrementAndGet(tree);
      bulkLoadClosed();
    }

    /** Ends the load of every tree, then makes everything committed so far durable. */
    @Override
    public void close() {
      boolean any = false;
      synchronized (this) {
        for (int t = 0; t < open.length; t++) {
          if (open[t]) {
            open[t] = false;
            bulkLoads.decrementAndGet(t);
            bulkLoadClosed();
            any = true;
          }
        }
      }
      if (any && !closed.get()) {
        checkpointSync();
        LOG.info(
            "bulk load ended: {} bulk trees went into the pages as they were, {} merged, {} read"
                + " back",
            grafted.get(),
            graftsMerged.get(),
            graftsRefused.get());
      }
    }
  }

  public BulkLoad startBulkLoad(final int... trees) {
    throwIfClosed();
    return new BulkLoad(trees);
  }

  /**
   * Loads sorted entries into a tree. The entries stay in memory while the bulk writers hold less
   * than {@link #BULK_HEAP_BYTES} between them, and are committed as a run of the buffer, like a
   * commit's operations. Past that, the writer builds a tree of its own in pages: during a bulk
   * load its entries are read back into the buffer at commit, otherwise the built tree is merged
   * into the tree directly. Outside a bulk load of the tree, the entries are durable when commit
   * returns.
   */
  public final class BulkWriter implements AutoCloseable {
    private final int tree;
    private final List<byte[]> keys = new ArrayList<>();
    private final List<byte[]> vals = new ArrayList<>();
    private byte[] lastKey;
    private long held;
    private BTree.Builder builder; // once spilled to pages
    private final Extent extent = new Extent();
    private final List<long[]> allocated = new ArrayList<>();
    private Staging bulkStaging;
    private boolean done;

    private BulkWriter(final int tree) {
      this.tree = tree;
    }

    private BTree.Builder newBuilder() {
      final Staging stage = new Staging(file);
      bulkStaging = stage;
      return btree.builder(
          new BTree.Alloc() {
            @Override
            public long allocate(final int pages) {
              synchronized (free) {
                final long pid = extent.allocate(pages);
                allocated.add(new long[] {pid, pages});
                return pid;
              }
            }

            @Override
            public void free(final long pid, final int pages) {
              synchronized (free) {
                freeAt(pid, pages, 0);
              }
            }

            @Override
            public MemorySegment stage(final long pid, final int pages) {
              return stage.stage(pid, pages);
            }

            @Override
            public void safePoint() {
              // the built pages go out as they fill up, not all at the end (only where no
              // staged page is still being filled)
              if (stage.stagedPages() >= STAGE_FLUSH_PAGES) {
                stage.flush(false);
              }
            }

            @Override
            public MemorySegment staged(final long pid) {
              return stage.staged(pid);
            }
          });
    }

    public void put(final byte[] key, final byte[] value) {
      if (done) {
        throw new IllegalStateException("the bulk writer is committed or rolled back");
      }
      final byte[] stored = ValueCodec.encode(encoded[tree], value);
      addToFilter(tree, key); // before the commit publishes it
      if (builder == null) {
        if (lastKey != null && Arrays.compareUnsigned(key, lastKey) <= 0) {
          throw new IllegalArgumentException("keys must be added in increasing order");
        }
        final long size = key.length + stored.length + Runs.ENTRY_OVERHEAD;
        if (held + size > BULK_GRAFT_BYTES && bulkLoading(tree)) {
          spill();
        } else if (bulkHeld.addAndGet(size) <= BULK_HEAP_BYTES) {
          keys.add(key);
          vals.add(stored);
          lastKey = key;
          held += size;
          return;
        } else {
          bulkHeld.addAndGet(-size);
          spill();
        }
      }
      builder.add(key, stored);
    }

    // from here on the entries go to pages
    private void spill() {
      builder = newBuilder();
      for (int i = 0; i < keys.size(); i++) {
        builder.add(keys.get(i), vals.get(i));
      }
      release();
    }

    private void release() {
      keys.clear();
      vals.clear();
      lastKey = null;
      bulkHeld.addAndGet(-held);
      held = 0;
    }

    public void commit() {
      if (done) {
        return;
      }
      done = true;
      final BTree.Ops ops;
      if (builder == null) {
        final int n = keys.size();
        ops = new BTree.Ops(keys.toArray(new byte[n][]), vals.toArray(new byte[n][]), n);
        release();
      } else {
        final long built = builder.finish();
        bulkStaging.flush();
        synchronized (free) {
          extent.release();
        }
        if (!bulkLoading(tree)) {
          mergeBuilt(built);
          return;
        }
        if (built != 0 && graft(built)) {
          return;
        }
        ops = readBack(built);
      }
      java.util.concurrent.Future<?> durable = null;
      writeLock.lock();
      try {
        throwIfClosed();
        if (ops.size() > 0) {
          bufferRun(tree, ops);
        }
        if (bulkLoading(tree)) {
          maybeCheckpoint();
        } else {
          durable = captureCheckpoint();
        }
      } finally {
        writeLock.unlock();
      }
      if (durable != null) {
        awaitUninterruptibly(durable);
      }
    }

    // the built tree goes into the tree as it is at the next checkpoint, its pages with it
    private boolean graft(final long built) {
      final BTree.Graft g =
          new BTree.Graft(builder.firstKey(), builder.lastKey(), built, builder.leaves());
      writeLock.lock();
      try {
        throwIfClosed();
        if (!bufferGraft(tree, g)) {
          graftsRefused.incrementAndGet();
          return false;
        }
        allocated.clear();
        maybeCheckpoint();
        return true;
      } finally {
        writeLock.unlock();
      }
    }

    // the entries of the built tree, whose pages are free again: no one else ever saw them
    private BTree.Ops readBack(final long built) {
      final List<byte[]> ks = new ArrayList<>();
      final List<byte[]> vs = new ArrayList<>();
      if (built != 0) {
        final Cursor c = new Cursor(btree, built).first();
        while (c.isValid()) {
          ks.add(c.key());
          vs.add(c.value());
          c.next();
        }
      }
      freeAllocated();
      final int n = ks.size();
      return new BTree.Ops(ks.toArray(new byte[n][]), vs.toArray(new byte[n][]), n);
    }

    // merges the built tree into the existing one in chunks, publishes once, made durable
    private void mergeBuilt(final long built) {
      final java.util.concurrent.Future<?> durable;
      writeLock.lock();
      try {
        quiesce(tree);
        final Roots r = current;
        final long version = r.version + 1;
        final long[] roots = r.roots.clone();
        if (roots[tree] == 0) {
          roots[tree] = built;
          publishRoots(version, roots);
        } else if (built != 0) {
          final VersionAlloc alloc = new VersionAlloc(version);
          final Cursor c = new Cursor(btree, built).first();
          long root = roots[tree];
          final int chunk = 65536;
          final byte[][] ks = new byte[chunk][];
          final byte[][] vs = new byte[chunk][];
          while (c.isValid()) {
            int n = 0;
            while (c.isValid() && n < chunk) {
              ks[n] = c.key();
              vs[n] = c.value();
              n++;
              c.next();
            }
            root = btree.apply(root, new BTree.Ops(ks, vs, n), alloc);
            // the next chunk reads the pages this one wrote: they must be in the file first.
            // They stay unreachable from the published root until the merge is published.
            staging.flush();
          }
          btree.freeTree(built, alloc);
          alloc.done();
          staging.flush();
          roots[tree] = root;
          publishRoots(version, roots);
        }
        durable = captureCheckpoint();
      } finally {
        writeLock.unlock();
      }
      // made durable without holding up the other commits meanwhile
      awaitUninterruptibly(durable);
    }

    private void freeAllocated() {
      synchronized (free) {
        for (final long[] a : allocated) {
          free.free(a[0], (int) a[1], captured, 0);
        }
      }
      allocated.clear();
    }

    public void rollback() {
      if (done) {
        return;
      }
      done = true;
      release();
      synchronized (free) {
        extent.release();
      }
      freeAllocated();
    }

    @Override
    public void close() {
      rollback();
    }
  }

  public BulkWriter bulkWriter(final int tree) {
    throwIfClosed();
    return new BulkWriter(tree);
  }

  // =====================================================================================
  // checkpoints and recovery
  // =====================================================================================

  /**
   * Starts a checkpoint once the buffered commits reach the checkpoint size or age. While one is
   * running, the commits buffer on; once they reach twice the size, the committer waits for it, so
   * that the buffer stays bounded when the pages cannot keep up. Under the write lock.
   */
  private void maybeCheckpoint() {
    if (activeBytes == 0) {
      return;
    }
    final boolean big =
        activeBytes >= config.checkpointBytes() || wal.bytesSinceRoll() >= config.checkpointBytes();
    if (!big
        && System.nanoTime() - lastCheckpointNanos
            < TimeUnit.MILLISECONDS.toNanos(config.checkpointMillis())) {
      return;
    }
    if (inflight != null && !inflight.isDone()) {
      if (activeBytes < 2 * config.checkpointBytes()) {
        return;
      }
      awaitApplied();
    }
    startCheckpoint();
  }

  /** Makes everything committed so far durable, and waits for it. */
  public void checkpointSync() {
    writeLock.lock();
    try {
      awaitInflight();
      startCheckpoint();
      awaitInflight();
    } finally {
      writeLock.unlock();
    }
  }

  /**
   * Captures a checkpoint of everything published so far and returns the background work that makes
   * it durable. Under the write lock.
   */
  private java.util.concurrent.Future<?> captureCheckpoint() {
    awaitInflight();
    startCheckpoint();
    return durable;
  }

  private static void awaitUninterruptibly(final java.util.concurrent.Future<?> f) {
    boolean interrupted = false;
    try {
      while (true) {
        try {
          f.get();
          return;
        } catch (final InterruptedException e) {
          interrupted = true;
        } catch (final java.util.concurrent.ExecutionException e) {
          throw new IllegalStateException("checkpoint failed", e.getCause());
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Waits until no checkpoint is applying or being made durable. */
  private void awaitInflight() {
    awaitApplied();
    awaitUninterruptibly(durable);
  }

  /** Waits until no checkpoint is applying; the newest may still be being made durable. */
  private void awaitApplied() {
    if (inflight != null) {
      // an interrupted caller still waits: the checkpoint it asked for must be durable
      boolean interrupted = false;
      try {
        while (true) {
          try {
            inflight.get();
            break;
          } catch (final InterruptedException e) {
            interrupted = true;
          } catch (final java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException("checkpoint failed", e.getCause());
          }
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
      inflight = null;
    }
  }

  /**
   * Starts a checkpoint of everything committed so far. Under the write lock, with no checkpoint
   * running: the buffered commits are frozen and the write-ahead log moves to a new file, so that
   * the commits from here on go to that file and to a new buffer. The rest runs in the background:
   * the frozen commits are applied to the trees, once per page however many commits changed it, the
   * new roots are published, then the pages are forced and the meta page written.
   */
  private void startCheckpoint() {
    startCheckpoint(false);
  }

  /** As {@link #startCheckpoint()}; with relocate, it also moves pages for the shrink. */
  private void startCheckpoint(final boolean relocate) {
    final long walSeq = wal.seq() + 1;
    wal.open(walSeq);
    final Roots frozen;
    synchronized (publishLock) {
      final Roots c = current;
      if (c.frozen.length != 0) {
        throw new IllegalStateException("a checkpoint is already applying commits");
      }
      // the same content for readers: no new version
      frozen = new Roots(c.version, c.seq, c.applied, c.roots, NO_RUNS, c.active);
      current = frozen;
    }
    final long frozenBytes = activeBytes;
    activeBytes = 0;
    lastCheckpointNanos = System.nanoTime();
    final java.util.concurrent.CompletableFuture<Void> previous = durable;
    final java.util.concurrent.CompletableFuture<Void> made =
        new java.util.concurrent.CompletableFuture<>();
    durable = made;
    inflight =
        checkpointer.submit(
            () -> {
              try {
                applyAndCheckpoint(frozen, frozenBytes, walSeq, previous, made, relocate);
              } catch (final Throwable e) {
                made.completeExceptionally(e);
                throw e;
              }
            });
  }

  /**
   * Applies ops to the tree at root in steps of APPLY_CHUNK operations, while threads read the
   * leaves of the next step into the page cache: the apply rewrites leaves one after the other, and
   * a leaf not in memory would otherwise keep a single read in flight at a time. The leaves read
   * are those of the tree before the apply, which stays intact until the new roots are published.
   */
  private long applyWithReadAhead(final long root, final BTree.Ops ops, final VersionAlloc alloc) {
    final int n = ops.size();
    if (prefetcher == null || n <= APPLY_CHUNK / 4) {
      return btree.apply(root, ops, alloc);
    }
    long r = root;
    java.util.concurrent.CompletableFuture<Void> ahead =
        readAhead(root, ops, 0, Math.min(n, APPLY_CHUNK));
    for (int lo = 0; lo < n; lo += APPLY_CHUNK) {
      final int hi = Math.min(n, lo + APPLY_CHUNK);
      ahead.join();
      if (hi < n) {
        ahead = readAhead(root, ops, hi, Math.min(n, hi + APPLY_CHUNK));
      }
      final BTree.Ops step =
          lo == 0 && hi == n
              ? ops
              : new BTree.Ops(
                  Arrays.copyOfRange(ops.keys(), lo, hi),
                  Arrays.copyOfRange(ops.vals(), lo, hi),
                  hi - lo);
      r = btree.apply(r, step, alloc);
      // the next step descends through the pages this one wrote: they must be in the file
      applyStaging.flush();
    }
    return r;
  }

  /**
   * Puts a graft into the tree at root as it is; should the tree hold a key of its range after all,
   * its entries are applied like a commit's and its pages freed.
   */
  private long applyGraft(
      final long root, final BTree.Graft g, final VersionAlloc alloc, final long[] stats) {
    // the graft descends through pages the apply wrote: they must be in the file
    applyStaging.flush();
    final long grafted = btree.graft(root, g, alloc);
    if (grafted >= 0) {
      this.grafted.incrementAndGet();
      stats[0]++;
      stats[1] += g.leaves().size();
      // what comes next descends through the pages written here
      applyStaging.flush();
      return grafted;
    }
    stats[2]++;
    graftsMerged.incrementAndGet();
    long r = root;
    final Cursor c = new Cursor(btree, g.root()).first();
    final int chunk = 65536;
    final byte[][] ks = new byte[chunk][];
    final byte[][] vs = new byte[chunk][];
    while (c.isValid()) {
      int n = 0;
      while (c.isValid() && n < chunk) {
        ks[n] = c.key();
        vs[n] = c.value();
        n++;
        c.next();
      }
      r = btree.apply(r, new BTree.Ops(ks, vs, n), alloc);
      applyStaging.flush();
    }
    btree.freeTree(g.root(), alloc);
    return r;
  }

  /**
   * Reads the leaves of ops [lo, hi) of the tree at root into the page cache, on several threads.
   */
  private java.util.concurrent.CompletableFuture<Void> readAhead(
      final long root, final BTree.Ops ops, final int lo, final int hi) {
    if (root == 0 || hi <= lo) {
      return java.util.concurrent.CompletableFuture.completedFuture(null);
    }
    final int parts = Math.min(PREFETCH_THREADS, Math.max(1, (hi - lo) / 64));
    final java.util.concurrent.CompletableFuture<?>[] fs =
        new java.util.concurrent.CompletableFuture<?>[parts];
    for (int i = 0; i < parts; i++) {
      final int from = lo + (int) ((long) (hi - lo) * i / parts);
      final int to = lo + (int) ((long) (hi - lo) * (i + 1) / parts);
      fs[i] =
          java.util.concurrent.CompletableFuture.runAsync(
              () -> {
                long last = -1;
                for (int k = from; k < to && !closed.get(); k++) {
                  last = btree.prefetch(root, ops.keys()[k], last);
                }
              },
              prefetcher);
    }
    // a failed read ahead only costs time: the apply reads what it needs anyway
    return java.util.concurrent.CompletableFuture.allOf(fs).exceptionally(e -> null);
  }

  /** The background part of a checkpoint (see {@link #startCheckpoint}). */
  /**
   * Applies a checkpoint's frozen commits and publishes them, then hands the fsync and the meta
   * write to the sync thread once the previous checkpoint is durable: the next checkpoint applies
   * while this one is forced, one of each at a time. Pages freed here become reusable only once
   * later checkpoints are durable, so the next apply writes no page a durable meta refers to.
   */
  private void applyAndCheckpoint(
      final Roots frozen,
      final long frozenBytes,
      final long walSeq,
      final java.util.concurrent.CompletableFuture<Void> previous,
      final java.util.concurrent.CompletableFuture<Void> made,
      final boolean relocate) {
    final long t0 = System.nanoTime();
    // apply the frozen commits; nothing reachable points at the new pages until the publish
    final long[] roots = frozen.roots.clone();
    final Frees frees = new Frees();
    final VersionAlloc alloc = new VersionAlloc(applyStaging, frees);
    long ops = 0;
    final long[] grafts = new long[3]; // grafted, their leaves, merged instead
    final BTree.Ops[] appliedOps = new BTree.Ops[frozen.frozen.length];
    promote();
    try {
      for (int t = 0; t < frozen.frozen.length; t++) {
        if (frozen.frozen[t] != null) {
          // the grafts first: the runs hold no key of theirs but newer ones
          alloc.writing(t);
          for (int i = 0; i < frozen.frozen[t].graftCount(); i++) {
            roots[t] = applyGraft(roots[t], frozen.frozen[t].graft(i), alloc, grafts);
          }
          final BTree.Ops merged = frozen.frozen[t].merged();
          ops += merged.size();
          appliedOps[t] = merged;
          roots[t] = applyWithReadAhead(roots[t], merged, alloc);
        }
      }
      alloc.writing(-1);
      final long limit = relocateLimit;
      if (relocate && limit > 0 && bulkLoadsOpen.get() == 0) {
        // the walk reads the pages the apply wrote
        applyStaging.flush();
        relocateStep(roots, limit, alloc);
      }
    } finally {
      applyStaging.flush();
      // before the roots that refer to them are published
      blobs.flush();
      // before the free pages are persisted below
      alloc.done();
    }
    if (entryCache != null) {
      cacheApplied(frozen, appliedOps);
    }
    // publish: a new version, as readers of the earlier ones may visit the pages this drops
    final long version;
    synchronized (publishLock) {
      final Roots c = current;
      version = c.version + 1;
      current = new Roots(version, c.seq, frozen.seq, roots, c.active, NO_RUNS);
    }
    final long t1 = System.nanoTime();
    final long flPid;
    final int flPages;
    final long[] words;
    final long nextPid;
    final long seq;
    final long pages;
    final BlobLog.State blobState;
    synchronized (free) {
      for (int i = 0; i < frees.n; i++) {
        freeAt(frees.pids[i], frees.counts[i], version);
      }
      // with the values this checkpoint's trees refer to, and without the ones just freed
      blobState = blobs.inUse() ? blobs.snapshot() : null;
      if (lastFreelistPid != 0) {
        free.freeReserved(lastFreelistPid, lastFreelistPages, captured);
      }
      // Sized for a bitmap over every page there is now. The pages come from the free space
      // before the snapshot below, so they are not among the free pages they describe; taking
      // them at the end of the file instead would grow it by the whole bitmap every checkpoint.
      // An earlier bitmap's run, kept for this once it may be reused, is taken whole; a new run
      // has room for the file to grow, so that the runs go on fitting the bitmaps after it,
      // which matters while a shrink fences off the free pages they would otherwise take.
      final int need = bitmapPages(free.nextPid());
      final int roomy = bitmapCapacity(free.nextPid());
      final int[] got = new int[1];
      long flAt = free.allocateReserved(need, roomy, got);
      int fl = got[0];
      if (flAt < 0) {
        fl = roomy;
        flAt = free.allocateBitmap(fl);
      }
      words = free.snapshotAllFree();
      if (words.length == 0) {
        free.unallocate(flAt, fl);
        flPages = 0;
        flPid = 0;
      } else {
        flPages = fl;
        flPid = flAt;
      }
      nextPid = free.nextPid();
      captured++;
      free.captured();
      seq = checkpointSeq + captured;
      pages = pagesSinceCheckpoint;
      pagesSinceCheckpoint = 0;
    }
    writeLongs(flPid, words);
    lastFreelistPid = flPid;
    lastFreelistPages = flPages;
    final long applied = frozen.seq;
    final long applyMs = (t1 - t0) / 1_000_000;
    final long frozenOps = ops;
    final String graftNote =
        grafts[0] + grafts[2] == 0
            ? ""
            : String.format(
                ", grafted %d trees (%d leaves), merged %d", grafts[0], grafts[1], grafts[2]);
    // one fsync at a time, in order: this checkpoint's meta must follow the previous one's
    final long t2 = System.nanoTime();
    previous.join();
    final long waitMs = (System.nanoTime() - t2) / 1_000_000;
    syncer.execute(
        () -> {
          try {
            final long t3 = System.nanoTime();
            final int chunks = file.sync();
            if (blobState != null) {
              // the values first, then what the meta page relies on to find them
              blobs.sync();
              blobs.writeState(seq, blobState);
            }
            final long t4 = System.nanoTime();
            writeMeta(seq, applied, roots, nextPid, flPid, flPages, words.length, walSeq);
            LOG.info(
                "checkpoint {}: {} ops ({} MB buffered{}) applied in {} ms, {} pages in {} chunk"
                    + " files, waited {} ms for the previous fsync, fsync {} ms, meta {} ms",
                seq,
                frozenOps,
                frozenBytes >> 20,
                graftNote,
                applyMs,
                pages,
                chunks,
                waitMs,
                (t4 - t3) / 1_000_000,
                (System.nanoTime() - t4) / 1_000_000);
            synchronized (free) {
              completed++;
            }
            logReadStats();
            if (DROP_FREED) {
              // the trees this checkpoint replaced them in are durable now
              dropFreed(frees);
            }
            // the older meta page still refers to its WAL files
            wal.deleteBefore(olderMetaWalSeq);
            olderMetaWalSeq = metaWalSeq;
            metaWalSeq = walSeq;
            made.complete(null);
          } catch (final Throwable e) {
            made.completeExceptionally(e);
          }
        });
  }

  private void writeLongs(final long pid, final long[] values) {
    if (values.length == 0) {
      return;
    }
    final byte[] bytes = new byte[values.length * 8];
    MemorySegment.copy(values, 0, MemorySegment.ofArray(bytes), LONG, 0, values.length);
    file.write(pid, bytes, 0, bytes.length);
  }

  private void writeMeta(
      final long seq,
      final long applied,
      final long[] roots,
      final long nextPid,
      final long flPid,
      final int flPages,
      final int flWords,
      final long walSeq) {
    final long pid = seq & 1;
    final byte[] page = new byte[config.pageSize()];
    final MemorySegment s = MemorySegment.ofArray(page);
    final long p = 0;
    final int ps = config.pageSize();
    s.set(LONG, p, MAGIC);
    s.set(INT, p + 8, FORMAT);
    s.set(INT, p + 12, ps);
    s.set(LONG, p + 16, seq);
    s.set(LONG, p + 24, applied);
    s.set(LONG, p + 32, nextPid);
    s.set(LONG, p + 40, flPid);
    s.set(INT, p + 48, flPages);
    s.set(INT, p + 52, flWords);
    s.set(LONG, p + 56, walSeq);
    s.set(INT, p + 64, treeIds.size());
    long at = p + 68;
    for (int i = 0; i < treeIds.size(); i++) {
      final byte[] id = treeIds.get(i);
      s.set(SHORT, at, (short) id.length);
      MemorySegment.copy(id, 0, s, BYTE, at + 2, id.length);
      s.set(LONG, at + 2 + id.length, roots[i]);
      s.set(BYTE, at + 10 + id.length, encoded[i]);
      at += 11 + id.length;
    }
    if (at > p + ps - 4) {
      throw new IllegalStateException("too many trees for the meta page");
    }
    final CRC32C crc = new CRC32C();
    crc.update(s.asSlice(p, ps - 4).asByteBuffer());
    s.set(INT, p + ps - 4, (int) crc.getValue());
    file.write(pid, page, 0, ps);
    file.sync();
  }

  private record Meta(
      int pageSize,
      long checkpointSeq,
      long version,
      long nextPid,
      long freelistPid,
      int freelistPages,
      int freelistEntries,
      long walSeq,
      List<byte[]> treeIds,
      long[] roots,
      byte[] encoded) {}

  private Meta readMeta() {
    if (file.fileSize() < 2L * config.pageSize()) {
      return null;
    }
    file.ensureMapped(2);
    Meta best = null;
    for (long pid = 0; pid < 2; pid++) {
      final Meta m = parseMeta(pid);
      if (m != null && (best == null || m.checkpointSeq > best.checkpointSeq)) {
        best = m;
      }
    }
    return best;
  }

  private Meta parseMeta(final long pid) {
    final MemorySegment s = file.segment(pid);
    final long p = file.offset(pid);
    // the page size the file was written with is in the page itself
    if (s.get(LONG, p) != MAGIC) {
      return null;
    }
    final int ps = s.get(INT, p + 12);
    if (ps != config.pageSize()) {
      return new Meta(ps, 0, 0, 0, 0, 0, 0, 0, List.of(), new long[0], new byte[0]);
    }
    final CRC32C crc = new CRC32C();
    crc.update(s.asSlice(p, ps - 4).asByteBuffer());
    if ((int) crc.getValue() != s.get(INT, p + ps - 4)) {
      LOG.warn("meta page {} has a bad checksum", pid);
      return null;
    }
    final int format = s.get(INT, p + 8);
    if (format > FORMAT) {
      // an older engine must not open, and then checkpoint over, a newer layout
      throw new IllegalStateException(
          "page store format " + format + " is newer than this engine supports (" + FORMAT + ")");
    }
    if (format < MIN_FORMAT) {
      throw new IllegalStateException(
          "page store format "
              + format
              + " predates this engine's leaf layout ("
              + FORMAT
              + "): resync into an empty directory");
    }
    final int trees = s.get(INT, p + 64);
    final List<byte[]> ids = new ArrayList<>(trees);
    final long[] roots = new long[trees];
    final byte[] enc = new byte[trees];
    long at = p + 68;
    for (int i = 0; i < trees; i++) {
      final int len = s.get(SHORT, at) & 0xFFFF;
      ids.add(Pages.copyBytes(s, at + 2, len));
      roots[i] = s.get(LONG, at + 2 + len);
      if (format >= 2) {
        enc[i] = s.get(BYTE, at + 10 + len);
        at += 11 + len;
      } else {
        at += 10 + len;
      }
    }
    return new Meta(
        ps,
        s.get(LONG, p + 16),
        s.get(LONG, p + 24),
        s.get(LONG, p + 32),
        s.get(LONG, p + 40),
        s.get(INT, p + 48),
        s.get(INT, p + 52),
        s.get(LONG, p + 56),
        ids,
        roots,
        enc);
  }

  private void loadFreelist(final Meta meta) {
    final int perPage = config.pageSize() / 8;
    final long[] words = new long[meta.freelistEntries];
    for (int i = 0; i < words.length; i += perPage) {
      final long p = meta.freelistPid + i / perPage;
      final int n = Math.min(perPage, words.length - i);
      MemorySegment.copy(file.segment(p), LONG, file.offset(p), words, i, n);
    }
    free.loadReusable(words);
  }

  private long lastWalSeq() {
    final List<Long> seqs = Wal.existing(dir);
    return seqs.isEmpty() ? 0 : seqs.get(seqs.size() - 1);
  }

  private void replay() {
    final long[] replayed = {0};
    for (final long seq : Wal.existing(dir)) {
      if (seq < metaWalSeq || seq == wal.seq()) {
        continue;
      }
      Wal.read(
          Wal.file(dir, seq),
          rec -> {
            if (rec.version() <= lastSeq) {
              return;
            }
            final Batch b = new Batch(treeIds.size());
            for (int i = 0; i < rec.keys().length; i++) {
              if (rec.vals()[i] == null) {
                b.delete(rec.trees()[i], rec.keys()[i]);
              } else {
                b.put(rec.trees()[i], rec.keys()[i], rec.vals()[i]);
              }
            }
            final int n = b.trees();
            final List<Integer> ts = new ArrayList<>();
            final List<BTree.Ops> os = new ArrayList<>();
            for (int t = 0; t < n; t++) {
              final BTree.Ops o = b.sorted(t);
              if (o != null) {
                ts.add(t);
                os.add(o);
              }
            }
            buffer(
                rec.version(),
                ts.stream().mapToInt(Integer::intValue).toArray(),
                os.toArray(new BTree.Ops[0]));
            replayed[0]++;
          });
    }
    if (replayed[0] > 0) {
      LOG.info("Replayed {} commits from the write-ahead log", replayed[0]);
    }
  }

  // =====================================================================================

  /** Statistics for monitoring and benchmarks. */
  public String stats() {
    synchronized (free) {
      return String.format(
          "version=%d pages=%d (%.1f MiB) reusable=%d pending=%d checkpoints=%d",
          current.version,
          free.nextPid(),
          free.nextPid() * (double) config.pageSize() / (1 << 20),
          free.reusablePages(),
          free.pendingPages(),
          completed);
    }
  }

  /** Walks every tree: page counts and fill per tree, then the free pages. Slow on big stores. */
  public String analyze() {
    final StringBuilder sb = new StringBuilder();
    try (View v = view()) {
      for (int t = 0; t < treeIds.size(); t++) {
        final BTree.TreeStats st = btree.analyze(v.roots.roots[t]);
        if (st.entries > 0) {
          sb.append(
              String.format(
                  "  tree %-28s %s%s%n",
                  treeName(treeIds.get(t)),
                  st,
                  encoded[t] == ValueCodec.GENERAL
                      ? " [lz4]"
                      : encoded[t] == ValueCodec.TRIE ? " [trie]" : ""));
        }
      }
    }
    sb.append("  ").append(stats());
    return sb.toString();
  }

  private static String treeName(final byte[] id) {
    for (final byte b : id) {
      if (b < 32 || b > 126) {
        return java.util.HexFormat.of().formatHex(id);
      }
    }
    return new String(id, java.nio.charset.StandardCharsets.US_ASCII);
  }

  /** Pages in use or free up to the end of the file. */
  public long pageCount() {
    synchronized (free) {
      return free.nextPid();
    }
  }

  public long reusablePageCount() {
    synchronized (free) {
      return free.reusablePages();
    }
  }

  /** Freed pages waiting for checkpoints or readers before they may be reused. */
  public long pendingPageCount() {
    synchronized (free) {
      return free.pendingPages();
    }
  }

  public long completedCheckpoints() {
    synchronized (free) {
      return completed;
    }
  }

  /** Bytes of all write-ahead log files on disk. */
  public long walBytes() {
    long total = 0;
    for (final long seq : Wal.existing(dir)) {
      total += Wal.file(dir, seq).toFile().length();
    }
    return total;
  }

  public long fileBytes() {
    synchronized (free) {
      return free.nextPid() * (long) config.pageSize();
    }
  }

  private void throwIfClosed() {
    if (closed.get()) {
      throw new IllegalStateException("store is closed");
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    for (final Thread tr : new Thread[] {trimmer, shrinker, branchKeeper}) {
      if (tr != null) {
        tr.interrupt();
        try {
          tr.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }
    writeLock.lock();
    try {
      // builders stop at their next key once closed is set; they must not outlive the mapping
      boolean interrupted = false;
      for (final Thread b : filterBuilders) {
        while (b.isAlive()) {
          try {
            b.join();
          } catch (final InterruptedException e) {
            interrupted = true;
          }
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
      checkpointSync();
      saveFilters();
      checkpointer.shutdown();
      syncer.shutdown();
      if (prefetcher != null) {
        prefetcher.shutdown();
      }
      wal.close();
      blobs.close();
      file.close();
    } finally {
      writeLock.unlock();
    }
  }
}
