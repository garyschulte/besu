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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FreeSpaceTest {

  @TempDir Path dir;

  private static List<String> runs(final FreeSpace f, final int minPages, final int batch) {
    final List<String> out = new ArrayList<>();
    final int[] from = {0};
    final int[] starts = new int[batch];
    final int[] lens = new int[batch];
    while (from[0] >= 0) {
      final int n = f.untrimmedRuns(from, minPages, starts, lens);
      for (int i = 0; i < n; i++) {
        out.add(starts[i] + "+" + lens[i]);
      }
    }
    return out;
  }

  @Test
  void trimFindsReusableRunsOnceUntilFreedAgain() {
    try (PageFile file = new PageFile(dir.resolve("p"), 4096)) {
      final FreeSpace f = new FreeSpace(file, 2);
      final long first = f.allocateFresh(100);
      assertThat(first).isEqualTo(2);
      f.unallocate(10, 5);
      f.unallocate(20, 1);
      f.unallocate(40, 30);
      assertThat(runs(f, 1, 1)).containsExactly("10+5", "20+1", "40+30");
      assertThat(runs(f, 2, 2)).containsExactly("10+5", "40+30");

      f.markTrimmed(10, 5);
      f.markTrimmed(50, 10);
      // a punched part splits a run into the parts still to punch
      assertThat(runs(f, 1, 3)).containsExactly("20+1", "40+10", "60+10");

      f.markTrimmed(20, 1);
      f.markTrimmed(40, 10);
      f.markTrimmed(60, 10);
      assertThat(runs(f, 1, 4)).isEmpty();

      // pages taken and freed again hold data: they are to be punched again
      assertThat(f.allocate(5)).isEqualTo(10);
      f.captured();
      f.free(10, 5, 0, 0);
      f.promote(2, Long.MAX_VALUE);
      assertThat(runs(f, 1, 4)).containsExactly("10+5");
    }
  }
}
