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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/**
 * Logical write-ahead log: one record per commit, holding the sorted operations per tree.
 *
 * <pre>
 * record: u32 payload length, u32 crc32c(payload), payload
 * payload: u64 version, u32 op count, ops
 * op: u16 tree index, u8 kind (0 put, 1 delete), u32 key length, key, [u32 value length, value]
 * </pre>
 *
 * Files are named wal-NNNNNNNNNNNN.log; a checkpoint rolls to a new file.
 */
final class Wal implements AutoCloseable {

  /** One decoded commit. */
  record Record(long version, int[] trees, byte[][] keys, byte[][] vals) {}

  private final Path dir;
  private final boolean fsync;
  // a stream, not a FileChannel: an interrupted writer must not close the log for everyone
  private RandomAccessFile out;
  private long seq;
  private ByteBuffer buf = ByteBuffer.allocate(1 << 20).order(ByteOrder.LITTLE_ENDIAN);
  private long bytesSinceRoll;

  Wal(final Path dir, final boolean fsync) {
    this.dir = dir;
    this.fsync = fsync;
  }

  static Path file(final Path dir, final long seq) {
    return dir.resolve(String.format("wal-%012d.log", seq));
  }

  static List<Long> existing(final Path dir) {
    final List<Long> out = new ArrayList<>();
    try (Stream<Path> files = Files.list(dir)) {
      files
          .map(p -> p.getFileName().toString())
          .filter(n -> n.startsWith("wal-") && n.endsWith(".log"))
          .forEach(n -> out.add(Long.parseLong(n.substring(4, n.length() - 4))));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    out.sort(Long::compare);
    return out;
  }

  long seq() {
    return seq;
  }

  long bytesSinceRoll() {
    return bytesSinceRoll;
  }

  /** Starts writing to a new file with the given sequence. */
  void open(final long newSeq) {
    closeChannel();
    try {
      out = new RandomAccessFile(file(dir, newSeq).toFile(), "rw");
      out.setLength(0);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    seq = newSeq;
    bytesSinceRoll = 0;
  }

  /** Deletes the files with a sequence below the given one. */
  void deleteBefore(final long keepFrom) {
    for (final long s : existing(dir)) {
      if (s < keepFrom) {
        try {
          Files.deleteIfExists(file(dir, s));
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }
  }

  private void ensure(final int more) {
    if (buf.remaining() < more) {
      final int need = buf.position() + more;
      int cap = buf.capacity();
      while (cap < need) {
        cap *= 2;
      }
      final ByteBuffer grown = ByteBuffer.allocate(cap).order(ByteOrder.LITTLE_ENDIAN);
      buf.flip();
      grown.put(buf);
      buf = grown;
    }
  }

  /** Appends one commit. */
  void append(final long version, final int[] trees, final BTree.Ops[] ops) {
    buf.clear();
    ensure(16);
    buf.position(8);
    buf.putLong(version);
    int count = 0;
    for (final BTree.Ops o : ops) {
      count += o.size();
    }
    buf.putInt(count);
    for (int t = 0; t < trees.length; t++) {
      final BTree.Ops o = ops[t];
      for (int i = 0; i < o.size(); i++) {
        final byte[] k = o.keys()[i];
        final byte[] v = o.vals()[i];
        ensure(11 + k.length + (v == null ? 0 : v.length));
        buf.putShort((short) trees[t]);
        buf.put(v == null ? (byte) 1 : (byte) 0);
        buf.putInt(k.length);
        buf.put(k);
        if (v != null) {
          buf.putInt(v.length);
          buf.put(v);
        }
      }
    }
    final int end = buf.position();
    final CRC32C crc = new CRC32C();
    crc.update(buf.array(), 8, end - 8);
    buf.putInt(0, end - 8);
    buf.putInt(4, (int) crc.getValue());
    try {
      out.write(buf.array(), 0, end);
      if (fsync) {
        out.getFD().sync();
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    bytesSinceRoll += end;
  }

  /** Reads the records of a file up to the first incomplete or corrupt one. */
  static void read(final Path file, final Consumer<Record> consumer) {
    final byte[] all;
    try {
      all = Files.readAllBytes(file);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    final ByteBuffer b = ByteBuffer.wrap(all).order(ByteOrder.LITTLE_ENDIAN);
    while (b.remaining() >= 8) {
      final int len = b.getInt();
      final int crcValue = b.getInt();
      if (len < 12 || len > b.remaining()) {
        return;
      }
      final CRC32C crc = new CRC32C();
      crc.update(all, b.position(), len);
      if ((int) crc.getValue() != crcValue) {
        return;
      }
      final long version = b.getLong();
      final int count = b.getInt();
      final int[] trees = new int[count];
      final byte[][] keys = new byte[count][];
      final byte[][] vals = new byte[count][];
      for (int i = 0; i < count; i++) {
        trees[i] = b.getShort() & 0xFFFF;
        final boolean delete = b.get() == 1;
        keys[i] = new byte[b.getInt()];
        b.get(keys[i]);
        if (!delete) {
          vals[i] = new byte[b.getInt()];
          b.get(vals[i]);
        }
      }
      consumer.accept(new Record(version, trees, keys, vals));
    }
  }

  private void closeChannel() {
    if (out != null) {
      try {
        out.close();
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
      out = null;
    }
  }

  @Override
  public void close() {
    closeChannel();
  }
}
