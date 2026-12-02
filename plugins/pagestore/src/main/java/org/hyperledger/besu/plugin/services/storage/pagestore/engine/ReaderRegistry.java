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

import java.lang.ref.WeakReference;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Supplier;

/**
 * Tracks the versions readers use so that the writer never reuses a page a reader may still visit.
 *
 * <p>Short reads (a get) publish their version in a per-thread slot, padded against false sharing.
 * The protocol: the reader stores its version in its slot, then re-reads the current version and
 * retries if it moved; the writer publishes a version before it scans the slots. With volatile
 * accesses on both sides, a reader the writer's scan misses has seen the newer version.
 *
 * <p>Long-lived readers (snapshots, iterators) pin a version in a counted map.
 */
public final class ReaderRegistry {
  private static final int STRIDE = 16; // longs, 128 bytes
  private static final int MAX_SLOTS = 2048;
  private static final long IDLE = Long.MAX_VALUE;

  private final AtomicLongArray slots = new AtomicLongArray(MAX_SLOTS * STRIDE);
  private final WeakReference<Thread>[] owners = newOwners();

  private int usedSlots;

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static WeakReference<Thread>[] newOwners() {
    return new WeakReference[MAX_SLOTS];
  }

  private final TreeMap<Long, Integer> pins = new TreeMap<>();

  private final ThreadLocal<int[]> threadSlot = ThreadLocal.withInitial(this::assignSlot);

  public ReaderRegistry() {
    for (int i = 0; i < MAX_SLOTS; i++) {
      slots.set(i * STRIDE, IDLE);
    }
  }

  // [slot index or -1, nesting depth]
  private synchronized int[] assignSlot() {
    final Thread me = Thread.currentThread();
    for (int i = 0; i < usedSlots; i++) {
      final Thread t = owners[i] == null ? null : owners[i].get();
      if (t == null || !t.isAlive()) {
        if (slots.get(i * STRIDE) == IDLE) {
          owners[i] = new WeakReference<>(me);
          return new int[] {i, 0};
        }
      }
    }
    if (usedSlots < MAX_SLOTS && !me.isVirtual()) {
      owners[usedSlots] = new WeakReference<>(me);
      return new int[] {usedSlots++, 0};
    }
    return new int[] {-1, 0};
  }

  /**
   * Starts a short read on the latest version and returns that version's state. Must be paired with
   * {@link #exitShort(Object)} on the same thread.
   */
  public <T extends Versioned> T enterShort(final Supplier<T> current) {
    final int[] slot = threadSlot.get();
    if (slot[0] < 0) {
      return pinLatest(current);
    }
    if (slot[1]++ > 0) {
      // nested: the outer read already protects every newer version
      return current.get();
    }
    final int at = slot[0] * STRIDE;
    while (true) {
      final T v = current.get();
      slots.set(at, v.version());
      if (current.get() == v) {
        return v;
      }
    }
  }

  public void exitShort(final Versioned v) {
    final int[] slot = threadSlot.get();
    if (slot[0] < 0) {
      unpin(v.version());
      return;
    }
    if (--slot[1] == 0) {
      slots.set(slot[0] * STRIDE, IDLE);
    }
  }

  /** Pins the latest version for a long-lived reader, unpin with {@link #unpin(long)}. */
  public <T extends Versioned> T pinLatest(final Supplier<T> current) {
    while (true) {
      final T v = current.get();
      pin(v.version());
      if (current.get() == v) {
        return v;
      }
      unpin(v.version());
    }
  }

  private synchronized void pin(final long version) {
    pins.merge(version, 1, Integer::sum);
  }

  public synchronized void unpin(final long version) {
    pins.computeIfPresent(version, (k, n) -> n == 1 ? null : n - 1);
  }

  /** The oldest version any reader uses, or Long.MAX_VALUE. */
  public long minVersion() {
    long min = IDLE;
    final int n;
    synchronized (this) {
      n = usedSlots;
      if (!pins.isEmpty()) {
        min = pins.firstKey();
      }
    }
    for (int i = 0; i < n; i++) {
      min = Math.min(min, slots.get(i * STRIDE));
    }
    return min;
  }

  /** Something that carries the version it reads. */
  public interface Versioned {
    long version();
  }
}
