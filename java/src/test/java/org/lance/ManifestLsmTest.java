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

import org.lance.fragment.FragmentMergeResult;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;
import org.lance.operation.Merge;
import org.lance.schema.LanceField;
import org.lance.test.JniTestHelper;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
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

  @Test
  public void testDropNewestColumnAndJavaMergeDoesNotReuseFieldId(@TempDir Path tempDir)
      throws Exception {
    String uri = tempDir.resolve("lsm_merge_field_id.lance").toString();

    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      TestUtils.MergeColumnTestDataset fixture =
          new TestUtils.MergeColumnTestDataset(allocator, uri);
      fixture.createEmptyDataset().close();
      try (Dataset written = fixture.write(1, 10)) {
        assertEquals(1, written.getFragments().size());
      }

      // Upgrade to externalized Manifest LSM so fragments live in _meta SSTs.
      JniTestHelper.upgradeManifestToLsm(uri, true);

      // Drop the newest column ("name", field id 1). The external fragment file still holds id 1.
      try (Dataset lsm = Dataset.open(uri, allocator)) {
        lsm.dropColumns(List.of("name"));
      }

      // Reopen cold and add new columns through a Java Merge transaction.
      try (Dataset lsmCold = Dataset.open(uri, allocator)) {
        FragmentMergeResult mergeResult = fixture.mergeColumn(lsmCold.getFragments().get(0), 10);
        try (Transaction txn =
                new Transaction.Builder()
                    .readVersion(lsmCold.version())
                    .operation(
                        Merge.builder()
                            .fragments(List.of(mergeResult.getFragmentMetadata()))
                            .schema(mergeResult.getSchema().asArrowSchema())
                            .build())
                    .build();
            Dataset merged = new CommitBuilder(lsmCold).execute(txn)) {
          Map<String, Integer> fieldIds =
              merged.getLanceSchema().fields().stream()
                  .collect(Collectors.toMap(LanceField::getName, LanceField::getId));
          assertEquals(0, fieldIds.get("id"));
          assertTrue(
              fieldIds.get("new_col1") >= 2,
              "expected new_col1 not to reuse dropped field id 1, got " + fieldIds);
          assertTrue(
              fieldIds.get("new_col2") > fieldIds.get("new_col1"),
              "expected distinct field ids, got " + fieldIds);
        }
      }

      // Reopen cold and read back every row to verify values match the newly assigned field ids.
      try (Dataset reopened = Dataset.open(uri, allocator);
          LanceScanner scanner = reopened.newScan(new ScanOptions.Builder().build());
          ArrowReader reader = scanner.scanBatches()) {
        int rows = 0;
        while (reader.loadNextBatch()) {
          VectorSchemaRoot batch = reader.getVectorSchemaRoot();
          IntVector idVec = (IntVector) batch.getVector("id");
          VarCharVector col1Vec = (VarCharVector) batch.getVector("new_col1");
          VarCharVector col2Vec = (VarCharVector) batch.getVector("new_col2");
          for (int i = 0; i < batch.getRowCount(); i++) {
            assertEquals(rows, idVec.get(i));
            assertEquals("new_col1_" + rows, col1Vec.getObject(i).toString());
            assertEquals("new_col2_" + rows, col2Vec.getObject(i).toString());
            rows++;
          }
        }
        assertEquals(10, rows);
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
