/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance;

import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;
import org.lance.test.JniTestHelper;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ManifestLsmTest {
  @Test
  public void testManifestLsmOperations(@TempDir Path tempDir) throws Exception {
    Path tablePath = tempDir.resolve("lsm_table.lance");
    String uri = tablePath.toString();

    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      TestUtils.SimpleTestDataset fixture = new TestUtils.SimpleTestDataset(allocator, uri);
      try (Dataset empty = fixture.createEmptyDataset()) {
        assertEquals(0, empty.getFragments().size());
      }
      for (int version = 1; version <= 4; version++) {
        try (Dataset written = fixture.write(version, 10)) {
          assertEquals(version, written.getFragments().size());
        }
      }

      // Upgrade to externalized Manifest LSM so fragments live in _meta SSTs.
      JniTestHelper.upgradeManifestToLsm(uri, true);

      // Reopen cold and exercise fragment listing, fragment lookup, statistics, scan,
      // and filtered count.
      try (Dataset lsm = Dataset.open(uri, allocator)) {
        List<Fragment> fragments = lsm.getFragments();
        assertEquals(4, fragments.size());
        assertNotNull(lsm.getFragment(2));
        assertEquals(2, lsm.getFragment(2).getId());
      }

      try (Dataset lsmStats = Dataset.open(uri, allocator)) {
        FragmentStatistics stats = lsmStats.getFragmentStatistics();
        assertEquals(4, stats.size());
        assertArrayEquals(new int[] {0, 1, 2, 3}, stats.getIds());
        assertArrayEquals(new long[] {10, 10, 10, 10}, stats.getRowCounts());

        FragmentPlanningStatistics planning = lsmStats.getFragmentPlanningStatistics();
        assertEquals(4, planning.getFragmentStatistics().size());
        assertArrayEquals(new long[] {10, 10, 10, 10}, planning.getPhysicalRowCounts());
      }

      try (Dataset lsmScan = Dataset.open(uri, allocator)) {
        assertEquals(40L, lsmScan.countRows());
        assertEquals(20L, lsmScan.countRows("id < 5"));

        long totalRows = 0;
        long idSum = 0;
        try (LanceScanner scanner = lsmScan.newScan(new ScanOptions.Builder().build());
            ArrowReader reader = scanner.scanBatches()) {
          while (reader.loadNextBatch()) {
            VectorSchemaRoot batch = reader.getVectorSchemaRoot();
            IntVector idVec = (IntVector) batch.getVector("id");
            for (int i = 0; i < batch.getRowCount(); i++) {
              totalRows++;
              idSum += idVec.get(i);
            }
          }
        }
        assertEquals(40L, totalRows);
        assertTrue(idSum > 0);
      }

      // Corrupt a copy by deleting _meta SST files: Java calls must throw a normal exception,
      // never panic.
      Path corruptPath = tempDir.resolve("corrupt_lsm.lance");
      copyDirectory(tablePath, corruptPath);
      long removed;
      try (Stream<Path> walk = Files.walk(corruptPath.resolve("_meta"))) {
        List<Path> files = walk.filter(Files::isRegularFile).collect(Collectors.toList());
        for (Path f : files) {
          Files.delete(f);
        }
        removed = files.size();
      }
      assertTrue(removed > 0, "expected external _meta files to be removed");

      try (Dataset broken = Dataset.open(corruptPath.toString(), allocator)) {
        assertThrows(Exception.class, broken::getFragments);
        assertThrows(Exception.class, () -> broken.getFragment(0));
        assertThrows(Exception.class, broken::getFragmentStatistics);
      }
    }
  }

  private static void copyDirectory(Path source, Path target) throws IOException {
    try (Stream<Path> walk = Files.walk(source)) {
      for (Path path : walk.collect(Collectors.toList())) {
        Path dest = target.resolve(source.relativize(path));
        if (Files.isDirectory(path)) {
          Files.createDirectories(dest);
        } else {
          Files.copy(path, dest);
        }
      }
    }
  }
}
