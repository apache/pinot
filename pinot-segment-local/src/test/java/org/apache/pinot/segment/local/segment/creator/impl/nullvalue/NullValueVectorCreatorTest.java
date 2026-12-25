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
package org.apache.pinot.segment.local.segment.creator.impl.nullvalue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class NullValueVectorCreatorTest {
  private static final String COLUMN_NAME = "test";
  private static final String NULL_VALUE_FILE = "test.bitmap.nullvalue";
  private File _tempDir;
  private NullValueVectorCreator _creator;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _tempDir = Files.createTempDirectory("NullValueVectorCreatorTest").toFile();
    _creator = new NullValueVectorCreator(_tempDir, COLUMN_NAME);
  }

  @Test
  public void testNullValueVectorCreation()
      throws IOException {
    for (int i = 0; i < 100; i++) {
      _creator.setNull(i);
    }
    RoaringBitmap nullBitmap = _creator.getNullBitmap();
    for (int i = 0; i < 100; i++) {
      assertTrue(nullBitmap.contains(i));
    }
    _creator.seal();

    assertEquals(_tempDir.list(), new String[]{NULL_VALUE_FILE});
  }

  @Test
  public void testSealWithScatteredNulls()
      throws IOException {
    // Scattered IDs keep the bitmap large enough to span multiple buffer flushes.
    RoaringBitmap expected = new RoaringBitmap();
    for (int docId = 0; docId < 200_000; docId += 20) {
      _creator.setNull(docId);
      expected.add(docId);
    }
    _creator.seal();

    byte[] bytes = Files.readAllBytes(_tempDir.toPath().resolve(NULL_VALUE_FILE));
    assertEquals(RoaringBitmapUtils.deserialize(bytes), expected);
  }

  @Test
  public void testSealWithoutNulls()
      throws IOException {
    _creator.seal();

    assertFalse(new File(_tempDir, NULL_VALUE_FILE).exists());
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    _creator.close();
    FileUtils.deleteDirectory(_tempDir);
  }
}
