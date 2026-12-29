/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.segment.local.segment.store;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.spi.V1Constants.Indexes;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class SidecarFileUtilsTest {
  private File _dir;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _dir = Files.createTempDirectory("SidecarFileUtilsTest").toFile();
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(_dir);
  }

  @Test
  public void testMatchesFilesAndDirectoriesOfListedColumnsOnly()
      throws IOException {
    touch("colA.text.index");
    assertTrue(new File(_dir, "colB.lucene.v912.index").mkdir());
    // Not a requested column, a different suffix, and the bare suffix do not match
    touch("other.text.index");
    touch("colC.text.inprogress");
    touch(".text.index");

    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(_dir, List.of("colA", "colB", "colC"), ".text.index",
        ".lucene.v912.index"), Set.of("colA", "colB"));
  }

  @Test
  public void testSuffixEndingWithAnotherSuffixMatchesBothCandidates()
      throws IOException {
    // "col.text.index" is column "col" with ".text.index", and column "col.text" with ".index"
    touch("col.text.index");

    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(_dir, Set.of("col", "col.text"), ".index", ".text.index"),
        Set.of("col", "col.text"));
    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(_dir, Set.of("col"), ".index", ".text.index"),
        Set.of("col"));
    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(_dir, Set.of("col.text"), ".index", ".text.index"),
        Set.of("col.text"));
  }

  @Test
  public void testMissingOrNullDirectoryHasNoMatches() {
    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(new File(_dir, "missing"), List.of("a"), ".index"),
        Set.of());
    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(null, List.of("a"), ".index"), Set.of());
  }

  @Test
  public void testUnlistableDirectoryFallsBackToPerColumnProbes()
      throws IOException {
    touch("colA.text.inprogress");
    assertTrue(new File(_dir, "colB.text.index").mkdir());
    File unlistable = new UnlistableDirectory(_dir);
    assertNull(unlistable.list());

    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(unlistable, List.of("colA", "colB", "colC"),
        ".text.inprogress", ".text.index"), Set.of("colA", "colB"));
    assertEquals(SidecarFileUtils.getColumnsWithEntrySuffix(new UnlistableDirectory(new File(_dir, "missing")),
        List.of("colA"), ".text.inprogress"), Set.of());
  }

  @Test
  public void testTextAndVectorHelpersAgreeWithPerColumnProbes()
      throws IOException {
    List<String> columns = List.of("text1", "text2", "legacy", "vec1", "vec2", "plain");
    assertTrue(new File(_dir, "text1" + Indexes.LUCENE_V99_TEXT_INDEX_FILE_EXTENSION).mkdir());
    touch("text2" + Indexes.LUCENE_TEXT_INDEX_FILE_EXTENSION);
    touch("legacy" + Indexes.DEPRECATED_NATIVE_TEXT_INDEX_FILE_EXTENSION);
    assertTrue(new File(_dir, "vec1" + Indexes.VECTOR_V912_HNSW_INDEX_FILE_EXTENSION).mkdir());
    touch("vec2" + Indexes.VECTOR_IVF_PQ_INDEX_FILE_EXTENSION);
    // The combined form is deliberately not a vector sidecar
    touch("plain" + Indexes.VECTOR_IVF_FLAT_COMBINED_INDEX_FILE_EXTENSION);

    assertEquals(TextIndexUtils.getColumnsWithTextIndex(_dir, columns), Set.of("text1", "text2"));
    assertEquals(TextIndexUtils.getColumnsWithLegacyNativeTextIndex(_dir, columns), Set.of("legacy"));
    assertEquals(VectorIndexUtils.getColumnsWithVectorIndex(_dir, columns), Set.of("vec1", "vec2"));
    for (String column : columns) {
      assertEquals(TextIndexUtils.getColumnsWithTextIndex(_dir, columns).contains(column),
          TextIndexUtils.hasTextIndex(_dir, column), column);
      assertEquals(VectorIndexUtils.getColumnsWithVectorIndex(_dir, columns).contains(column),
          VectorIndexUtils.hasVectorIndex(_dir, column), column);
    }
  }

  private void touch(String name)
      throws IOException {
    FileUtils.touch(new File(_dir, name));
  }

  /// A directory that can be searched by name but not listed, as when listing it hits an I/O error.
  private static class UnlistableDirectory extends File {
    UnlistableDirectory(File dir) {
      super(dir.getPath());
    }

    @Override
    public String[] list() {
      return null;
    }
  }
}
