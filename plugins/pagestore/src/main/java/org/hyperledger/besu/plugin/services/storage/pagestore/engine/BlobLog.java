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
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.CRC32;

/**
 * Large values of the trees that are written once, kept outside the page file: each is appended,
 * byte for byte, to the last of a series of files, and its leaf cell holds where it lies (see
 * {@link #BLOB_BIT}) in place of the first page of an overflow run. Nothing is rewritten, no page
 * is allocated, and a value takes its own length rather than whole pages.
 *
 * <p>A value freed by a commit stays readable as long as a page freed by it would: until two
 * checkpoints made the commit durable and no reader is older (see {@link #promote}). Then the file
 * system gets the blocks its bytes cover back, and a file whose values are all gone is deleted, so
 * values that age out in the order they came, as trie logs do, give their files back whole.
 *
 * <p>The bytes each file still holds and the end of the log are saved with each checkpoint, in one
 * of two small files written in turn like the meta pages (see {@link #writeState}). Opening the
 * store cuts off what was appended after the checkpoint it recovers to; the WAL replay appends it
 * again.
 */
final class BlobLog implements AutoCloseable {
  /** Set in the 8-byte place of a value kept here: the file number above, the offset below. */
  static final long BLOB_BIT = 1L << 62;

  private static final long FILE_BYTES =
      Math.min(Long.getLong("pagestore.blobFileMB", 256), 2048) << 20;
  private static final int BUFFER_BYTES = 1 << 20;
  private static final String PREFIX = "data.blobs.";
  private static final String STATE = "data.blobs.meta.";
  private static final long MAGIC = 0x424C4F42_4C4F4731L; // "BLOBLOG1"
  private static final int BLOCK = 4096;

  static boolean isBlob(final long place) {
    return (place & BLOB_BIT) != 0;
  }

  /** What a checkpoint saves: the end of the log and the bytes in use per file. */
  record State(int tailFile, long tailOffset, int[] files, long[] live) {}

  private static final class BlobFile {
    final int number;
    final Path path;
    final RandomAccessFile raf;
    final int fd;
    long live;
    // frees of its values that wait in the pending queue
    int waiting;
    boolean dirty;

    BlobFile(final int number, final Path path, final RandomAccessFile raf, final int fd) {
      this.number = number;
      this.path = path;
      this.raf = raf;
      this.fd = fd;
    }
  }

  private final Path dir;
  private final ConcurrentHashMap<Integer, BlobFile> files = new ConcurrentHashMap<>();
  private BlobFile tail;
  // the end of the log in the tail file, the buffered bytes included
  private long tailOffset;
  private int nextNumber;
  private final byte[] buffer = new byte[BUFFER_BYTES];
  private int buffered;
  // file number and offset, as in a place, from where the log is only in the buffer
  private volatile long bufferedFrom = Long.MAX_VALUE;
  // frees that wait for checkpoints and readers: {epoch, version, place, length}
  private final ArrayDeque<long[]> pending = new ArrayDeque<>();
  private boolean created;
  private boolean everSaved;

  /**
   * Opens the log in dir as the checkpoint with that sequence number left it, or empty if the store
   * is new (seq &lt; 0).
   */
  BlobLog(final Path dir, final long seq) {
    this.dir = dir;
    try {
      final List<Path> found = new ArrayList<>();
      try (var s = Files.list(dir)) {
        s.filter(
                p -> {
                  final String n = p.getFileName().toString();
                  return n.startsWith(PREFIX) && !n.startsWith(STATE);
                })
            .forEach(found::add);
      }
      State state = null;
      int states = 0;
      boolean onlyNewer = true;
      for (int i = 0; i < 2; i++) {
        final Path p = dir.resolve(STATE + i);
        if (Files.exists(p)) {
          states++;
          final State s = seq < 0 ? null : readState(p, seq);
          if (s != null) {
            state = s;
          }
          // a whole state of the next checkpoint: written before its meta page, which never was
          onlyNewer &= seq >= 0 && readState(p, seq + 1) != null;
        }
      }
      everSaved = states > 0;
      if (state == null) {
        if (seq >= 0 && states > 0 && !(states == 1 && onlyNewer)) {
          // (one state alone, of the next checkpoint, is the first ever saved: the log was empty)
          throw new IllegalStateException(
              "no saved state of the blob log for checkpoint " + seq + " in " + dir);
        }
        // never saved: what there is was appended before any checkpoint, and is replayed
        for (final Path p : found) {
          Files.delete(p);
        }
        for (int i = 0; i < 2; i++) {
          Files.deleteIfExists(dir.resolve(STATE + i));
        }
        everSaved = false;
        return;
      }
      final java.util.Set<Integer> known = new java.util.HashSet<>();
      for (int i = 0; i < state.files.length; i++) {
        final int number = state.files[i];
        final Path p = path(number);
        final boolean isTail = number == state.tailFile;
        if (!Files.exists(p)) {
          if (state.live[i] != 0) {
            throw new IllegalStateException("blob file " + p + " is missing");
          }
          continue;
        }
        if (state.live[i] == 0 && !isTail) {
          // every value in it was freed by a durable checkpoint, and no reader is left
          Files.delete(p);
          continue;
        }
        known.add(number);
        final BlobFile f = open(number, false);
        f.live = state.live[i];
        if (isTail) {
          // what was appended after the checkpoint is replayed
          f.raf.setLength(state.tailOffset);
          tail = f;
          tailOffset = state.tailOffset;
        }
      }
      for (final Path p : found) {
        if (!known.contains(numberOf(p))) {
          Files.deleteIfExists(p);
        }
      }
      nextNumber = state.tailFile + 1;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Path path(final int number) {
    return dir.resolve(PREFIX + String.format("%05d", number));
  }

  private static int numberOf(final Path p) {
    try {
      return Integer.parseInt(p.getFileName().toString().substring(PREFIX.length()));
    } catch (final NumberFormatException e) {
      return -1;
    }
  }

  private BlobFile open(final int number, final boolean create) throws IOException {
    final Path p = path(number);
    final RandomAccessFile raf = new RandomAccessFile(p.toFile(), "rw");
    if (create) {
      raf.setLength(0);
    }
    final int fd;
    try (Arena a = Arena.ofConfined()) {
      fd =
          (int)
              PageFile.OPEN.invokeExact(
                  a.allocateFrom(p.toAbsolutePath().toString()), PageFile.O_RDWR);
    } catch (final Throwable t) {
      raf.close();
      throw new IOException(t);
    }
    if (fd < 0) {
      raf.close();
      throw new IOException("open failed: " + p);
    }
    final BlobFile f = new BlobFile(number, p, raf, fd);
    files.put(number, f);
    return f;
  }

  private static long key(final int number, final long offset) {
    return (long) number << 32 | offset;
  }

  /** Appends a value and returns its place. */
  synchronized long append(final byte[] v) {
    try {
      if (tail == null || (tailOffset > 0 && tailOffset + v.length > FILE_BYTES)) {
        flushBuffer();
        final BlobFile old = tail;
        tail = null;
        if (old != null && old.live <= 0 && old.waiting == 0) {
          // every value in it is gone and no reader reaches one
          delete(old);
        }
        tail = open(nextNumber++, true);
        tailOffset = 0;
        created = true;
      }
      final long offset = tailOffset;
      if (v.length > BUFFER_BYTES / 2) {
        flushBuffer();
        tail.raf.seek(offset);
        tail.raf.write(v);
      } else {
        if (buffered + v.length > BUFFER_BYTES) {
          flushBuffer();
        }
        if (buffered == 0) {
          bufferedFrom = key(tail.number, offset);
        }
        System.arraycopy(v, 0, buffer, buffered, v.length);
        buffered += v.length;
      }
      tailOffset += v.length;
      tail.live += v.length;
      tail.dirty = true;
      return BLOB_BIT | key(tail.number, offset);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Writes the buffered values to the tail file. */
  synchronized void flush() {
    try {
      flushBuffer();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void flushBuffer() throws IOException {
    if (buffered > 0) {
      tail.raf.seek(tailOffset - buffered);
      tail.raf.write(buffer, 0, buffered);
      buffered = 0;
      bufferedFrom = Long.MAX_VALUE;
    }
  }

  /** The value of len bytes at a place. */
  byte[] read(final long place, final int len) {
    final long k = place & ~BLOB_BIT;
    if (k + len > bufferedFrom) {
      flush();
    }
    final BlobFile f = files.get((int) (k >>> 32));
    if (f == null) {
      throw new IllegalStateException("no blob file for place " + Long.toHexString(k));
    }
    final byte[] out = new byte[len];
    long pos = k & 0xFFFF_FFFFL;
    int done = 0;
    int retries = 0;
    try (Arena a = Arena.ofConfined()) {
      final MemorySegment buf = a.allocate(Math.max(len, 1));
      while (done < len) {
        final long n =
            (long) PageFile.PREAD.invokeExact(f.fd, buf.asSlice(done), (long) (len - done), pos);
        if (n > 0) {
          done += n;
          pos += n;
        } else if (n == 0 || ++retries > 8) {
          throw new UncheckedIOException(
              new IOException("blob read failed at " + f.path + " offset " + pos));
        }
      }
      MemorySegment.copy(buf, ValueLayout.JAVA_BYTE, 0, out, 0, len);
    } catch (final UncheckedIOException e) {
      throw e;
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
    return out;
  }

  /**
   * Frees the value at a place: it no longer counts as in use, and its bytes are given back by a
   * later {@link #promote}, as the pages freed by the same commit are.
   */
  synchronized void free(final long place, final int len, final long epoch, final long version) {
    final BlobFile f = files.get((int) ((place & ~BLOB_BIT) >>> 32));
    if (f != null) {
      f.live -= len;
      f.waiting++;
    }
    pending.addLast(new long[] {epoch, version, place, len});
  }

  /** Gives back the bytes of the freed values no checkpoint in use and no reader reaches. */
  synchronized void promote(final long completedCheckpoints, final long minReaderVersion) {
    while (!pending.isEmpty()) {
      final long[] p = pending.peekFirst();
      if (p[0] + 2 > completedCheckpoints || p[1] > minReaderVersion) {
        return;
      }
      pending.pollFirst();
      final long k = p[2] & ~BLOB_BIT;
      final BlobFile f = files.get((int) (k >>> 32));
      if (f == null) {
        continue;
      }
      f.waiting--;
      if (f.live <= 0 && f.waiting == 0 && f != tail) {
        delete(f);
      } else {
        punch(f, k & 0xFFFF_FFFFL, p[3]);
      }
    }
  }

  private void delete(final BlobFile f) {
    files.remove(f.number);
    try {
      f.raf.close();
      final int ignored = (int) PageFile.CLOSE.invokeExact(f.fd);
      Files.deleteIfExists(f.path);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  /** Gives the whole file system blocks inside [offset, offset + len) back. */
  private static void punch(final BlobFile f, final long offset, final long len) {
    if (PageFile.FALLOCATE == null) {
      return;
    }
    final long from = (offset + BLOCK - 1) / BLOCK * BLOCK;
    final long to = (offset + len) / BLOCK * BLOCK;
    if (to <= from) {
      return;
    }
    try {
      final int ignored =
          (int)
              PageFile.FALLOCATE.invokeExact(
                  f.fd,
                  PageFile.FALLOC_FL_PUNCH_HOLE | PageFile.FALLOC_FL_KEEP_SIZE,
                  from,
                  to - from);
    } catch (final Throwable t) {
      // not supported here: the bytes go with the file
    }
  }

  /** The state a checkpoint saves, with every value of it written to its file. */
  synchronized State snapshot() {
    flush();
    final int[] numbers = files.keySet().stream().mapToInt(Integer::intValue).sorted().toArray();
    final long[] live = new long[numbers.length];
    for (int i = 0; i < numbers.length; i++) {
      live[i] = files.get(numbers[i]).live;
    }
    return new State(tail == null ? -1 : tail.number, tailOffset, numbers, live);
  }

  /** Whether the log holds or ever held values, so that checkpoints save its state. */
  synchronized boolean inUse() {
    return everSaved || !files.isEmpty();
  }

  /** Makes the values written so far durable. */
  void sync() {
    final List<BlobFile> toSync = new ArrayList<>();
    final boolean dirSync;
    synchronized (this) {
      for (final BlobFile f : files.values()) {
        if (f.dirty) {
          f.dirty = false;
          toSync.add(f);
        }
      }
      dirSync = created;
      created = false;
    }
    try {
      for (final BlobFile f : toSync) {
        try {
          f.raf.getFD().sync();
        } catch (final IOException e) {
          if (files.containsKey(f.number)) {
            throw e;
          }
          // deleted meanwhile
        }
      }
      if (dirSync) {
        syncDirectory();
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void syncDirectory() {
    try (FileChannel c = FileChannel.open(dir, StandardOpenOption.READ)) {
      c.force(true);
    } catch (final IOException e) {
      // not supported on this platform
    }
  }

  /**
   * Saves the state of the checkpoint with that sequence number, before its meta page is written:
   * in the file the checkpoint before the last wrote, so that the last one's stays whole.
   */
  void writeState(final long seq, final State s) {
    final ByteBuffer b =
        ByteBuffer.allocate(8 + 8 + 4 + 8 + 4 + s.files.length * 12 + 8)
            .order(ByteOrder.LITTLE_ENDIAN);
    b.putLong(MAGIC).putLong(seq).putInt(s.tailFile).putLong(s.tailOffset).putInt(s.files.length);
    for (int i = 0; i < s.files.length; i++) {
      b.putInt(s.files[i]).putLong(s.live[i]);
    }
    final CRC32 crc = new CRC32();
    crc.update(b.array(), 0, b.position());
    b.putLong(crc.getValue());
    final Path p = dir.resolve(STATE + (seq & 1));
    try (RandomAccessFile raf = new RandomAccessFile(p.toFile(), "rw")) {
      raf.write(b.array(), 0, b.position());
      raf.setLength(b.position());
      raf.getFD().sync();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    synchronized (this) {
      if (!everSaved) {
        everSaved = true;
        syncDirectory();
      }
    }
  }

  private static State readState(final Path p, final long seq) throws IOException {
    final byte[] bytes = Files.readAllBytes(p);
    if (bytes.length < 40) {
      return null;
    }
    final ByteBuffer b = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    if (b.getLong() != MAGIC || b.getLong() != seq) {
      return null;
    }
    final int tailFile = b.getInt();
    final long tailOffset = b.getLong();
    final int n = b.getInt();
    if (n < 0 || bytes.length != 32 + n * 12 + 8) {
      return null;
    }
    final int[] numbers = new int[n];
    final long[] live = new long[n];
    for (int i = 0; i < n; i++) {
      numbers[i] = b.getInt();
      live[i] = b.getLong();
    }
    final CRC32 crc = new CRC32();
    crc.update(bytes, 0, b.position());
    return crc.getValue() == b.getLong() ? new State(tailFile, tailOffset, numbers, live) : null;
  }

  /** Bytes of the values in use. */
  synchronized long liveBytes() {
    long n = 0;
    for (final BlobFile f : files.values()) {
      n += f.live;
    }
    return n;
  }

  synchronized int fileCount() {
    return files.size();
  }

  @Override
  public synchronized void close() {
    try {
      flushBuffer();
      for (final BlobFile f : files.values()) {
        f.raf.close();
        final int ignored = (int) PageFile.CLOSE.invokeExact(f.fd);
      }
      files.clear();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
  }
}
