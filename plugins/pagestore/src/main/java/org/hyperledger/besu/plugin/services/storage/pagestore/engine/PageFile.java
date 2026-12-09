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

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.BitSet;

/**
 * A file of fixed size pages, stored as one file per {@link #CHUNK_SIZE} bytes ("name.00000",
 * "name.00001", ...). Reads go through a memory mapping of each chunk file (a page never straddles
 * two chunks); writes go through positional file writes, which never read a page from disk before
 * overwriting it the way a store to a mapped page does.
 *
 * <p>Why one file per chunk: on macOS an fsync of a file walks every cached page of that file and,
 * while it runs, blocks writes to the file and page faults in mappings of it. With a single file of
 * hundreds of GB, mostly cached, each checkpoint stalled all readers for seconds. A checkpoint now
 * syncs only the chunk files written since the previous one, and readers of the others never wait.
 *
 * <p>All file I/O uses {@link RandomAccessFile} streams: unlike a {@link FileChannel} they are not
 * closed for everyone when a thread doing I/O on them is interrupted. Channels are used only to map
 * chunks, with the interrupt status held back meanwhile.
 *
 * <p>The chunk arrays are copied when they grow and published through a volatile field, so readers
 * never lock.
 */
public final class PageFile implements AutoCloseable {

  /** Bytes per chunk file and mapping. */
  public static final long CHUNK_SIZE = 1L << 30;

  private final Path base;
  // one arena per chunk mapping, so that a chunk cut off the end can be unmapped on its own
  private volatile Arena[] arenas = new Arena[0];
  private final int pageSize;
  private final int pageShift;
  private final int chunkShift; // pid >>> chunkShift = chunk index
  private final long pageInChunkMask;
  private volatile MemorySegment[] chunks;
  private volatile RandomAccessFile[] files;
  // raw read-only descriptors per chunk, for pread (no Java lock, not closed by interrupts)
  private volatile int[] fds = new int[0];
  // chunks written since the last sync, and whether chunk files were created since then
  private final BitSet dirty = new BitSet();
  private boolean created;
  // held while fsyncing: sync() waits for a background flush of a chunk it no longer sees dirty
  private final Object syncLock = new Object();
  private volatile Thread flusher;

  public PageFile(final Path base, final int pageSize) {
    if (Integer.bitCount(pageSize) != 1 || pageSize < 4096 || pageSize > 65536) {
      throw new IllegalArgumentException("page size must be a power of two in [4096, 65536]");
    }
    this.base = base;
    this.pageSize = pageSize;
    this.pageShift = Integer.numberOfTrailingZeros(pageSize);
    this.chunkShift = 30 - pageShift;
    this.pageInChunkMask = (1L << chunkShift) - 1;
    this.chunks = new MemorySegment[0];
    this.files = new RandomAccessFile[0];
    try {
      splitLegacy();
      int n = 0;
      while (Files.exists(chunkPath(n))) {
        n++;
      }
      if (n > 0) {
        ensureMapped((long) n << chunkShift);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Path chunkPath(final int i) {
    return base.resolveSibling(base.getFileName() + String.format(".%05d", i));
  }

  /**
   * Splits a single-file store (the earlier layout) into chunk files, from the end, truncating the
   * single file as it goes so the split needs only one chunk of free space. Resumable: a chunk file
   * is written to a temporary name and renamed once complete, before the single file is truncated.
   */
  private void splitLegacy() throws IOException {
    if (!Files.exists(base)) {
      return;
    }
    final long t0 = System.nanoTime();
    final byte[] buf = new byte[8 << 20];
    try (RandomAccessFile legacy = new RandomAccessFile(base.toFile(), "rw")) {
      final long length = legacy.length();
      final int n = (int) ((length + CHUNK_SIZE - 1) / CHUNK_SIZE);
      for (int i = n - 1; i >= 0; i--) {
        final long start = (long) i * CHUNK_SIZE;
        final Path tmp = chunkPath(i).resolveSibling(chunkPath(i).getFileName() + ".tmp");
        if (!Files.exists(chunkPath(i))) {
          try (RandomAccessFile out = new RandomAccessFile(tmp.toFile(), "rw")) {
            out.setLength(CHUNK_SIZE);
            final long end = Math.min(length, start + CHUNK_SIZE);
            for (long pos = start; pos < end; pos += buf.length) {
              final int len = (int) Math.min(buf.length, end - pos);
              legacy.seek(pos);
              legacy.readFully(buf, 0, len);
              if (!allZero(buf, len)) { // keep holes sparse
                out.seek(pos - start);
                out.write(buf, 0, len);
              }
            }
            out.getFD().sync();
          }
          Files.move(tmp, chunkPath(i));
        }
        legacy.setLength(start);
      }
    }
    Files.delete(base);
    syncDirectory();
    System.err.printf(
        "pagestore: split %s into chunk files in %.1fs%n", base, (System.nanoTime() - t0) / 1e9);
  }

  private static boolean allZero(final byte[] b, final int len) {
    for (int i = 0; i < len; i++) {
      if (b[i] != 0) {
        return false;
      }
    }
    return true;
  }

  public int pageSize() {
    return pageSize;
  }

  public int pageShift() {
    return pageShift;
  }

  public long fileSize() {
    return (long) files.length * CHUNK_SIZE;
  }

  /** Makes sure pages [0, pageCount) are mapped, creating (sparse) chunk files as needed. */
  public synchronized void ensureMapped(final long pageCount) {
    final long needChunks = (pageCount + pageInChunkMask) >>> chunkShift;
    final MemorySegment[] current = chunks;
    if (needChunks <= current.length) {
      return;
    }
    final MemorySegment[] grown = Arrays.copyOf(current, (int) needChunks);
    final RandomAccessFile[] grownFiles = Arrays.copyOf(files, (int) needChunks);
    final int[] grownFds = Arrays.copyOf(fds, (int) needChunks);
    final Arena[] grownArenas = Arrays.copyOf(arenas, (int) needChunks);
    try {
      for (int i = current.length; i < needChunks; i++) {
        final Path p = chunkPath(i);
        final boolean exists = Files.exists(p);
        final RandomAccessFile raf = new RandomAccessFile(p.toFile(), "rw");
        if (raf.length() < CHUNK_SIZE) {
          // reads of a mapping beyond the end of the file fault: extend first
          raf.setLength(CHUNK_SIZE);
        }
        if (!exists) {
          synchronized (dirty) {
            created = true;
          }
        }
        grownFiles[i] = raf;
        grownArenas[i] = Arena.ofShared();
        grown[i] = map(raf, grownArenas[i]);
        grownFds[i] = openReadOnly(p);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    files = grownFiles;
    fds = grownFds;
    arenas = grownArenas;
    chunks = grown;
  }

  /**
   * Cuts the file to the chunks that hold its first pageCount pages: the chunk files past them are
   * unmapped, closed and deleted. No thread may read, write or punch a page in those chunks, now or
   * while this runs; {@link #ensureMapped} creates them again when needed.
   */
  public synchronized void shrinkTo(final long pageCount) {
    final int keep = (int) ((pageCount + pageInChunkMask) >>> chunkShift);
    final MemorySegment[] current = chunks;
    if (keep >= current.length) {
      return;
    }
    synchronized (syncLock) {
      final RandomAccessFile[] oldFiles = files;
      final int[] oldFds = fds;
      final Arena[] oldArenas = arenas;
      chunks = Arrays.copyOf(current, keep);
      files = Arrays.copyOf(oldFiles, keep);
      fds = Arrays.copyOf(oldFds, keep);
      arenas = Arrays.copyOf(oldArenas, keep);
      synchronized (dirty) {
        dirty.clear(keep, Math.max(keep, dirty.length()));
        created = true; // the directory changed: synced with the next checkpoint
      }
      try {
        for (int i = keep; i < current.length; i++) {
          oldArenas[i].close();
          oldFiles[i].close();
          final int rc = (int) CLOSE.invokeExact(oldFds[i]);
        }
        synchronized (punchLock) {
          for (int i = keep; i < rwFds.length; i++) {
            if (rwFds[i] >= 0) {
              final int rc = (int) CLOSE.invokeExact(rwFds[i]);
            }
          }
          if (rwFds.length > keep) {
            rwFds = Arrays.copyOf(rwFds, keep);
          }
        }
        for (int i = current.length - 1; i >= keep; i--) {
          Files.deleteIfExists(chunkPath(i));
        }
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      } catch (final Throwable t) {
        throw new IllegalStateException(t);
      }
    }
  }

  // madvise advice for the mappings, from -Dpagestore.madvise=auto|random|normal|none. The pages
  // of a store at the head lie where copy-on-write put them, so the pages next to one a reader
  // misses are unrelated: reading them ahead costs disk reads and fills the page cache with them.
  // auto (the default) turns read-ahead off, except while a bulk load is open, when trees are
  // written and scanned in key order; random and normal fix it, none leaves the kernel's default.
  private static final String ADVICE_MODE = System.getProperty("pagestore.madvise", "auto");
  private static final int MADV_NORMAL = 0;
  private static final int MADV_RANDOM = 1; // on both macOS and Linux
  private static final java.lang.invoke.MethodHandle MADVISE = madviseHandle();
  // the advice given to the mappings now, or -1 for none
  private volatile int advice =
      switch (ADVICE_MODE) {
        case "auto", "random" -> MADV_RANDOM;
        case "normal" -> MADV_NORMAL;
        default -> -1;
      };

  private static java.lang.invoke.MethodHandle madviseHandle() {
    if (!java.util.Set.of("auto", "random", "normal").contains(ADVICE_MODE)) {
      return null;
    }
    final java.lang.foreign.Linker linker = java.lang.foreign.Linker.nativeLinker();
    return linker
        .defaultLookup()
        .find("madvise")
        .map(
            f ->
                linker.downcallHandle(
                    f,
                    java.lang.foreign.FunctionDescriptor.of(
                        java.lang.foreign.ValueLayout.JAVA_INT,
                        java.lang.foreign.ValueLayout.ADDRESS,
                        java.lang.foreign.ValueLayout.JAVA_LONG,
                        java.lang.foreign.ValueLayout.JAVA_INT)))
        .orElse(null);
  }

  /**
   * Turns read-ahead through the mappings on, for work that reads pages in file order, or off
   * again. Only with -Dpagestore.madvise=auto.
   */
  public synchronized void readAhead(final boolean on) {
    if (!"auto".equals(ADVICE_MODE) || MADVISE == null) {
      return;
    }
    final int wanted = on ? MADV_NORMAL : MADV_RANDOM;
    if (wanted != advice) {
      advice = wanted;
      for (final MemorySegment m : chunks) {
        advise(m);
      }
    }
  }

  // posix_fadvise(fd, offset, len, advice): absent on macOS, where freed pages stay cached
  private static final java.lang.invoke.MethodHandle FADVISE =
      java.lang.foreign.Linker.nativeLinker()
          .defaultLookup()
          .find("posix_fadvise")
          .map(
              f ->
                  java.lang.foreign.Linker.nativeLinker()
                      .downcallHandle(
                          f,
                          java.lang.foreign.FunctionDescriptor.of(
                              java.lang.foreign.ValueLayout.JAVA_INT,
                              java.lang.foreign.ValueLayout.JAVA_INT,
                              java.lang.foreign.ValueLayout.JAVA_LONG,
                              java.lang.foreign.ValueLayout.JAVA_LONG,
                              java.lang.foreign.ValueLayout.JAVA_INT)))
          .orElse(null);
  private static final int POSIX_FADV_DONTNEED = 4;

  /**
   * Tells the kernel that pages [pid, pid + pages) need not stay in its page cache: pages no
   * current tree refers to, which would otherwise take the place of pages in use there until they
   * age out. A reader of an older version that still wants one reads it from the disk again. Pages
   * mapped into the process stay; leaves and overflow pages are read with pread and are not.
   */
  public void dropFromCache(final long pid, final long pages) {
    if (FADVISE == null) {
      return;
    }
    final int[] f = fds;
    long at = pid;
    long left = pages;
    try {
      while (left > 0) {
        final int chunk = (int) (at >>> chunkShift);
        if (chunk >= f.length) {
          return;
        }
        final long inChunk = Math.min(left, pagesPerChunk() - (at & pageInChunkMask));
        final int ignored =
            (int)
                FADVISE.invokeExact(
                    f[chunk], offset(at), inChunk << pageShift, POSIX_FADV_DONTNEED);
        at += inChunk;
        left -= inChunk;
      }
    } catch (final Throwable t) {
      // advice only
    }
  }

  private void advise(final MemorySegment m) {
    final int advice = this.advice;
    if (MADVISE == null || advice < 0 || m == null) {
      return;
    }
    try {
      final int rc = (int) MADVISE.invokeExact(m, m.byteSize(), advice);
      if (rc != 0) {
        System.err.println("pagestore: madvise failed: " + rc);
      }
    } catch (final Throwable t) {
      System.err.println("pagestore: madvise failed: " + t);
    }
  }

  private static final java.lang.foreign.Linker LINKER = java.lang.foreign.Linker.nativeLinker();
  static final java.lang.invoke.MethodHandle OPEN =
      LINKER.downcallHandle(
          LINKER.defaultLookup().find("open").orElseThrow(),
          java.lang.foreign.FunctionDescriptor.of(
              java.lang.foreign.ValueLayout.JAVA_INT,
              java.lang.foreign.ValueLayout.ADDRESS,
              java.lang.foreign.ValueLayout.JAVA_INT));
  static final java.lang.invoke.MethodHandle CLOSE =
      LINKER.downcallHandle(
          LINKER.defaultLookup().find("close").orElseThrow(),
          java.lang.foreign.FunctionDescriptor.of(
              java.lang.foreign.ValueLayout.JAVA_INT, java.lang.foreign.ValueLayout.JAVA_INT));
  static final java.lang.invoke.MethodHandle PREAD =
      LINKER.downcallHandle(
          LINKER.defaultLookup().find("pread").orElseThrow(),
          java.lang.foreign.FunctionDescriptor.of(
              java.lang.foreign.ValueLayout.JAVA_LONG,
              java.lang.foreign.ValueLayout.JAVA_INT,
              java.lang.foreign.ValueLayout.ADDRESS,
              java.lang.foreign.ValueLayout.JAVA_LONG,
              java.lang.foreign.ValueLayout.JAVA_LONG));

  // fallocate(fd, mode, offset, len): Linux only; absent elsewhere, where free pages stay allocated
  static final java.lang.invoke.MethodHandle FALLOCATE =
      LINKER
          .defaultLookup()
          .find("fallocate")
          .map(
              f ->
                  LINKER.downcallHandle(
                      f,
                      java.lang.foreign.FunctionDescriptor.of(
                          java.lang.foreign.ValueLayout.JAVA_INT,
                          java.lang.foreign.ValueLayout.JAVA_INT,
                          java.lang.foreign.ValueLayout.JAVA_INT,
                          java.lang.foreign.ValueLayout.JAVA_LONG,
                          java.lang.foreign.ValueLayout.JAVA_LONG)))
          .orElse(null);
  static final int FALLOC_FL_KEEP_SIZE = 0x01;
  static final int FALLOC_FL_PUNCH_HOLE = 0x02;
  static final int O_RDWR = 2;

  // read-write descriptors per chunk, opened for punching holes. Guarded by punchLock.
  private final Object punchLock = new Object();
  private int[] rwFds = new int[0];
  private boolean punchFailed;

  /** Whether {@link #punch} can give pages back to the file system here. */
  public boolean canPunch() {
    return FALLOCATE != null;
  }

  /**
   * Gives the disk blocks of pages [pid, pid + pages) back to the file system: they read as zeros
   * until written again. For free pages only; returns false when holes cannot be punched here.
   */
  public boolean punch(final long pid, final long pages) {
    if (FALLOCATE == null) {
      return false;
    }
    synchronized (punchLock) {
      if (punchFailed) {
        return false;
      }
      long at = pid;
      long left = pages;
      while (left > 0) {
        final int chunk = (int) (at >>> chunkShift);
        final long inChunk = Math.min(left, pagesPerChunk() - (at & pageInChunkMask));
        try {
          final int rc =
              (int)
                  FALLOCATE.invokeExact(
                      rwFd(chunk),
                      FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                      offset(at),
                      inChunk << pageShift);
          if (rc != 0) {
            // not supported by this file system: stop trying
            punchFailed = true;
            return false;
          }
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        } catch (final Throwable t) {
          throw new IllegalStateException(t);
        }
        at += inChunk;
        left -= inChunk;
      }
      return true;
    }
  }

  private int rwFd(final int chunk) throws Throwable {
    if (chunk >= rwFds.length) {
      final int old = rwFds.length;
      final int[] grown = Arrays.copyOf(rwFds, chunk + 1);
      Arrays.fill(grown, old, grown.length, -1);
      rwFds = grown;
    }
    if (rwFds[chunk] < 0) {
      final Path p = chunkPath(chunk);
      try (Arena a = Arena.ofConfined()) {
        final int fd =
            (int) OPEN.invokeExact(a.allocateFrom(p.toAbsolutePath().toString()), O_RDWR);
        if (fd < 0) {
          throw new IOException("open failed: " + p);
        }
        rwFds[chunk] = fd;
      }
    }
    return rwFds[chunk];
  }

  private static int openReadOnly(final Path p) throws IOException {
    try (Arena a = Arena.ofConfined()) {
      final int fd = (int) OPEN.invokeExact(a.allocateFrom(p.toAbsolutePath().toString()), 0);
      if (fd < 0) {
        throw new IOException("open failed: " + p);
      }
      return fd;
    } catch (final IOException e) {
      throw e;
    } catch (final Throwable t) {
      throw new IOException(t);
    }
  }

  /**
   * Reads len bytes from page pid on into dst (native memory) with pread: a cold page costs a
   * device read, where a page fault through the mapping costs several times more on macOS. The
   * range must not span chunks.
   */
  public void read(final long pid, final MemorySegment dst, final long len) {
    final int fd = fds[(int) (pid >>> chunkShift)];
    long done = 0;
    long pos = offset(pid);
    int retries = 0;
    try {
      while (done < len) {
        final long n = (long) PREAD.invokeExact(fd, dst.asSlice(done), len - done, pos);
        if (n > 0) {
          done += n;
          pos += n;
        } else if (n == 0 || ++retries > 8) { // EOF or repeated errors (EINTR is retried)
          throw new UncheckedIOException(new IOException("pread failed at page " + pid));
        }
      }
    } catch (final UncheckedIOException e) {
      throw e;
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  /** Pages per chunk. */
  public long pagesPerChunk() {
    return pageInChunkMask + 1;
  }

  private MemorySegment map(final RandomAccessFile raf, final Arena arena) throws IOException {
    // map() is interruptible: hold the interrupt status back while it runs
    final boolean interrupted = Thread.interrupted();
    try {
      final MemorySegment m =
          raf.getChannel().map(FileChannel.MapMode.READ_ONLY, 0, CHUNK_SIZE, arena);
      advise(m);
      return m;
    } catch (final ClosedChannelException e) {
      throw new IOException("chunk channel closed while mapping", e);
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** The chunk that holds the page. */
  public MemorySegment segment(final long pid) {
    return chunks[(int) (pid >>> chunkShift)];
  }

  /** Byte offset of the page within its chunk. */
  public long offset(final long pid) {
    return (pid & pageInChunkMask) << pageShift;
  }

  /** Writes bytes [off, off + len) of an array at page pid; the run may span chunks. */
  public void write(final long pid, final byte[] src, final int off, final int len) {
    long pos = pid << pageShift;
    int at = off;
    int left = len;
    try {
      while (left > 0) {
        final int chunk = (int) (pos / CHUNK_SIZE);
        final long inChunk = pos % CHUNK_SIZE;
        final int n = (int) Math.min(left, CHUNK_SIZE - inChunk);
        // marked before the write: a sync called after the write returns covers it
        synchronized (dirty) {
          dirty.set(chunk);
          if (SYNC_PAGES_PER_SECOND > 0) {
            if (writtenCount == written.length) {
              written = Arrays.copyOf(written, written.length * 2);
            }
            // the first page and the number of pages, which is far below 2^20
            written[writtenCount++] = (pos >>> pageShift) << 20 | (n + pageSize - 1) >>> pageShift;
          }
        }
        final RandomAccessFile raf = files[chunk];
        synchronized (raf) {
          raf.seek(inChunk);
          raf.write(src, at, n);
        }
        pos += n;
        at += n;
        left -= n;
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Makes everything written so far durable: syncs only the chunk files written since.
   *
   * @return the number of chunk files synced
   */
  public int sync() {
    synchronized (syncLock) {
      final BitSet toSync;
      final boolean dir;
      final long[] ranges;
      synchronized (dirty) {
        toSync = (BitSet) dirty.clone();
        dirty.clear();
        dir = created;
        created = false;
        ranges = Arrays.copyOf(written, writtenCount);
        writtenCount = 0;
      }
      if (ranges.length > 0) {
        writeBackPaced(ranges);
      }
      final RandomAccessFile[] fs = files;
      try {
        for (int i = toSync.nextSetBit(0); i >= 0; i = toSync.nextSetBit(i + 1)) {
          fs[i].getFD().sync();
        }
        if (dir) {
          syncDirectory();
        }
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
      return toSync.cardinality();
    }
  }

  // Pages a second that a sync hands to the device, from -Dpagestore.syncPagesPerSecond (0: all at
  // once, with the fsync). A checkpoint's pages are thousands of single pages all over the file:
  // written at once they take every operation the volume allows for seconds, and the reads of a
  // block running then wait behind them. Paced, they take a share of it for longer.
  private static final long SYNC_PAGES_PER_SECOND = Long.getLong("pagestore.syncPagesPerSecond", 0);
  // sync_file_range(fd, offset, nbytes, flags): Linux only
  private static final java.lang.invoke.MethodHandle SYNC_FILE_RANGE =
      LINKER
          .defaultLookup()
          .find("sync_file_range")
          .map(
              f ->
                  LINKER.downcallHandle(
                      f,
                      java.lang.foreign.FunctionDescriptor.of(
                          java.lang.foreign.ValueLayout.JAVA_INT,
                          java.lang.foreign.ValueLayout.JAVA_INT,
                          java.lang.foreign.ValueLayout.JAVA_LONG,
                          java.lang.foreign.ValueLayout.JAVA_LONG,
                          java.lang.foreign.ValueLayout.JAVA_INT)))
          .orElse(null);
  private static final int SYNC_FILE_RANGE_WRITE = 2;
  // the runs of pages written since the last sync: first page << 20 | pages. Guarded by dirty.
  private long[] written = new long[1024];
  private int writtenCount;

  /**
   * Starts the write-back of the pages written since the last sync, in file order and no faster
   * than SYNC_PAGES_PER_SECOND; the fsync that follows waits for it and finds little left to do.
   */
  private void writeBackPaced(final long[] ranges) {
    if (SYNC_FILE_RANGE == null) {
      return;
    }
    Arrays.sort(ranges);
    final long start = System.nanoTime();
    long issued = 0;
    long sinceCheck = 0;
    try {
      for (final long r : ranges) {
        long at = r >>> 20;
        long left = r & 0xFFFFF;
        while (left > 0) {
          final int chunk = (int) (at >>> chunkShift);
          final long inChunk = Math.min(left, pagesPerChunk() - (at & pageInChunkMask));
          final int fd;
          synchronized (punchLock) {
            fd = rwFd(chunk);
          }
          final int rc =
              (int)
                  SYNC_FILE_RANGE.invokeExact(
                      fd, offset(at), inChunk << pageShift, SYNC_FILE_RANGE_WRITE);
          if (rc != 0) {
            // not supported by this file system: the fsync writes them
            return;
          }
          at += inChunk;
          left -= inChunk;
          issued += inChunk;
          sinceCheck += inChunk;
        }
        if (sinceCheck >= 64) {
          sinceCheck = 0;
          final long due = start + issued * 1_000_000_000L / SYNC_PAGES_PER_SECOND;
          final long wait = due - System.nanoTime();
          if (wait > 0) {
            Thread.sleep(wait / 1_000_000L, (int) (wait % 1_000_000L));
          }
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final Throwable t) {
      // the fsync writes what is left
    }
  }

  /**
   * Starts a background thread that fsyncs written chunks one at a time every intervalMillis, so
   * dirty data never piles up: on macOS an fsync blocks writes and reads of its file while it
   * flushes, and many small flushes stall readers far less than one large one at a checkpoint.
   */
  public void startFlusher(final long intervalMillis) {
    if (intervalMillis <= 0 || flusher != null) {
      return;
    }
    final Thread t =
        new Thread(
            () -> {
              while (flusher == Thread.currentThread()) {
                try {
                  Thread.sleep(intervalMillis);
                  flushOneByOne();
                } catch (final InterruptedException e) {
                  return;
                } catch (final RuntimeException e) {
                  System.err.println("pagestore: background flush failed: " + e);
                }
              }
            },
            "pagestore-flusher");
    t.setDaemon(true);
    flusher = t;
    t.start();
  }

  private void flushOneByOne() {
    while (true) {
      synchronized (syncLock) {
        final int chunk;
        synchronized (dirty) {
          chunk = dirty.nextSetBit(0);
          if (chunk < 0) {
            return;
          }
          dirty.clear(chunk);
        }
        try {
          files[chunk].getFD().sync();
        } catch (final IOException e) {
          // put it back for the checkpoint to retry
          synchronized (dirty) {
            dirty.set(chunk);
          }
          throw new UncheckedIOException(e);
        }
      }
    }
  }

  private void syncDirectory() {
    try (FileChannel d =
        FileChannel.open(base.toAbsolutePath().getParent(), StandardOpenOption.READ)) {
      d.force(true);
    } catch (final IOException e) {
      // not supported everywhere; the chunk files themselves are synced
    }
  }

  @Override
  public synchronized void close() {
    final Thread ft = flusher;
    flusher = null;
    if (ft != null) {
      ft.interrupt();
      try {
        ft.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    chunks = new MemorySegment[0];
    for (final Arena a : arenas) {
      a.close();
    }
    arenas = new Arena[0];
    try {
      for (final RandomAccessFile raf : files) {
        raf.close();
      }
      for (final int fd : fds) {
        final int rc = (int) CLOSE.invokeExact(fd);
      }
      synchronized (punchLock) {
        for (final int fd : rwFds) {
          if (fd >= 0) {
            final int rc = (int) CLOSE.invokeExact(fd);
          }
        }
        punchFailed = true;
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
    files = new RandomAccessFile[0];
    fds = new int[0];
  }
}
