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

  @Test
  void fenceKeepsWritersBelowItAndCutsTheFileOnceThePagesPastItAreFree() {
    try (PageFile file = new PageFile(dir.resolve("p"), 4096)) {
      final FreeSpace f = new FreeSpace(file, 2);
      f.allocateFresh(1000); // pages 2..1001
      f.unallocate(100, 50);
      f.unallocate(600, 100);
      f.unallocate(900, 50);
      // a run below the fence is kept for the free-page bitmap
      assertThat(f.setFence(500, 10, 1)).isTrue();
      assertThat(f.reservedPages()).isEqualTo(10);
      assertThat(f.fencedPages()).isEqualTo(150);
      assertThat(f.reusablePages()).isEqualTo(40);
      // writers get pages below the fence, and past it only when nothing below fits
      assertThat(f.allocate(1)).isEqualTo(110);
      assertThat(f.allocate(45)).isEqualTo(600);
      assertThat(f.spilledPages()).isEqualTo(45);
      assertThat(f.allocateRun(1, 64, Long.MAX_VALUE, new int[1])).isEqualTo(111);
      // the fenced pages are free in the persisted bitmap and are punched like reusable ones
      assertThat(java.util.BitSet.valueOf(f.snapshotAllFree()).get(650)).isTrue();
      assertThat(runs(f, 1, 8)).contains("645+55", "900+50");
      assertThat(f.tailFree()).isFalse();
      f.unallocate(500, 100);
      f.unallocate(600, 45);
      f.unallocate(700, 200);
      f.unallocate(950, 52);
      assertThat(f.tailFree()).isTrue();
      assertThat(f.truncateAtFence()).isEqualTo(500);
      assertThat(f.nextPid()).isEqualTo(500);
      assertThat(f.fence()).isEqualTo(Integer.MAX_VALUE);
      // the file grows from the cut again
      assertThat(f.allocateFresh(1)).isEqualTo(500);
    }
  }

  @Test
  void movesTakeOnlyPagesBelowTheLimitAndNeverGrowTheFile() {
    try (PageFile file = new PageFile(dir.resolve("p"), 4096)) {
      final FreeSpace f = new FreeSpace(file, 2);
      f.allocateFresh(1000); // pages 2..1001
      f.unallocate(100, 4);
      f.unallocate(520, 20);
      f.unallocate(800, 50);
      assertThat(f.setFence(500, 1, 0)).isTrue();
      // below the fence first, then past it up to the limit
      assertThat(f.allocateBelow(4, 600)).isEqualTo(100);
      assertThat(f.allocateBelow(10, 600)).isEqualTo(520);
      // past the limit, or nowhere: nothing is taken, and the file does not grow
      assertThat(f.allocateBelow(30, 600)).isEqualTo(-1);
      assertThat(f.allocateBelow(60, 2000)).isEqualTo(-1);
      assertThat(f.nextPid()).isEqualTo(1002);
      assertThat(f.fencedPages()).isEqualTo(60);
      assertThat(f.spilledPages()).isEqualTo(10);
      // ordinary writers still take what fits past the fence
      assertThat(f.allocate(30)).isEqualTo(800);
    }
  }

  @Test
  void bitmapsHaveTheirOwnPagesBelowTheCutAndNeverGrowTheFile() {
    try (PageFile file = new PageFile(dir.resolve("p"), 4096)) {
      final FreeSpace f = new FreeSpace(file, 2);
      f.allocateFresh(1000); // pages 2..1001
      f.unallocate(100, 3);
      f.unallocate(520, 30); // past the fence, below the pages kept for the bitmaps
      f.unallocate(610, 25); // among them: 600..639
      f.unallocate(700, 20);
      f.unallocate(900, 90);
      assertThat(f.setFence(500, 20, 0)).isTrue();
      f.setBitmapArea(600, 640);
      // a bitmap takes the pages kept for it
      assertThat(f.allocateBitmap(20)).isEqualTo(610);
      // nothing else does: a writer with no room below the fence gets other pages past it
      assertThat(f.allocate(4)).isEqualTo(520);
      assertThat(f.allocate(28)).isEqualTo(900);
      assertThat(f.allocateBelow(5, 600)).isEqualTo(524);
      // while the pages kept for the bitmaps are taken, a bitmap takes the highest free run
      // that fits, not new pages at the end of the file
      assertThat(f.allocateBitmap(20)).isEqualTo(970);
      assertThat(f.allocateBitmap(20)).isEqualTo(950);
      assertThat(f.allocateBitmap(20)).isEqualTo(930);
      assertThat(f.allocateBitmap(20)).isEqualTo(700);
      assertThat(f.nextPid()).isEqualTo(1002);
      // freed again, the pages kept for the bitmaps serve the next one
      f.unallocate(610, 20);
      assertThat(f.allocateBitmap(20)).isEqualTo(610);
      // only with no run anywhere does the file grow
      assertThat(f.allocateBitmap(40)).isEqualTo(1002);
    }
  }

  @Test
  void liftedFenceMakesThePagesPastItReusableAgain() {
    try (PageFile file = new PageFile(dir.resolve("p"), 4096)) {
      final FreeSpace f = new FreeSpace(file, 2);
      f.allocateFresh(1000);
      f.unallocate(100, 50);
      f.unallocate(600, 100);
      assertThat(f.setFence(500, 1, 0)).isTrue();
      assertThat(f.reusablePages()).isEqualTo(50);
      f.markClean(120);
      f.liftFence();
      assertThat(f.reusablePages()).isEqualTo(150);
      assertThat(f.fencedPages()).isZero();
      assertThat(f.isClean(120)).isFalse();
      // no run below the fence fits the bitmap: it will take free pages past the fence
      assertThat(f.setFence(500, 60, 1)).isTrue();
      assertThat(f.reservedPages()).isZero();
      assertThat(f.allocate(60)).isEqualTo(600);
      // the cut may lie past the fence, with the pages in between in use
      f.unallocate(700, 302);
      assertThat(f.tailFreeFrom(500)).isFalse();
      assertThat(f.tailFreeFrom(660)).isTrue();
      assertThat(f.truncateAt(660)).isEqualTo(660);
      // pages 500..659 are in use, so only the ones below the fence are reusable
      assertThat(f.reusablePages()).isEqualTo(50);
      f.unallocate(550, 10);
      assertThat(f.reusablePages()).isEqualTo(60);
    }
  }

  @Test
  void shrinkDeletesTheChunkFilesPastTheCut() throws Exception {
    final Path base = dir.resolve("data.pages");
    try (PageFile file = new PageFile(base, 4096)) {
      final long ppc = file.pagesPerChunk();
      file.ensureMapped(3 * ppc);
      final byte[] page = new byte[4096];
      java.util.Arrays.fill(page, (byte) 7);
      file.write(2 * ppc + 5, page, 0, page.length);
      file.write(3, page, 0, page.length);
      file.sync();
      file.shrinkTo(ppc - 10);
      assertThat(file.fileSize()).isEqualTo(PageFile.CHUNK_SIZE);
      assertThat(java.nio.file.Files.exists(dir.resolve("data.pages.00001"))).isFalse();
      assertThat(java.nio.file.Files.exists(dir.resolve("data.pages.00002"))).isFalse();
      assertThat(file.segment(3).get(Pages.BYTE, file.offset(3))).isEqualTo((byte) 7);
      // growing again creates empty chunks
      file.ensureMapped(3 * ppc);
      assertThat(file.segment(2 * ppc + 5).get(Pages.BYTE, file.offset(2 * ppc + 5))).isZero();
    }
    try (PageFile file = new PageFile(base, 4096)) {
      assertThat(file.fileSize()).isEqualTo(3 * PageFile.CHUNK_SIZE);
    }
  }
}
