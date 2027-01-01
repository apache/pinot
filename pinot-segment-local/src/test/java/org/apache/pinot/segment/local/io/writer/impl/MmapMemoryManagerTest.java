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
package org.apache.pinot.segment.local.io.writer.impl;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.spi.memory.PinotBufferFactory;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.memory.PinotDataBufferMemoryManager;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;


public class MmapMemoryManagerTest implements PinotBuffersAfterMethodCheckRule {

  private String _tmpDir;

  @BeforeClass
  public void setUp() {
    _tmpDir = System.getProperty("java.io.tmpdir") + "/" + MmapMemoryManagerTest.class.getSimpleName();
    File dir = new File(_tmpDir);
    FileUtils.deleteQuietly(dir);
    dir.mkdir();
    dir.deleteOnExit();
  }

  @AfterClass
  public void tearDown() {
    new File(_tmpDir).delete();
  }

  @BeforeMethod
  public void beforeMethodAssertions() {
    Assert.assertEquals(PinotDataBuffer.getAllocationFailureCount(), 0);
  }

  @AfterMethod
  public void afterMethodAssertions() {
    Assert.assertEquals(PinotDataBuffer.getAllocationFailureCount(), 0);
  }

  @Test
  public void testLargeBlocks()
      throws Exception {
    final String segmentName = "someSegment";
    try (
        PinotDataBufferMemoryManager memoryManager = new MmapMemoryManager(_tmpDir, segmentName)) {
      final long s1 = 2 * MmapMemoryManager.getDefaultFileLength();
      final long s2 = 1000;
      final String col1 = "col1";
      final String col2 = "col2";
      final byte value = 34;
      PinotDataBuffer buf1 = memoryManager.allocate(s1, col1);

      // Verify that we can write to and read from the buffer
      ByteBuffer b1 = buf1.toDirectByteBuffer(0, (int) s1);
      b1.putLong(0, s1);
      Assert.assertEquals(b1.getLong(0), s1);
      b1.put((int) s1 - 1, value);
      Assert.assertEquals(b1.get((int) s1 - 1), value);

      PinotDataBuffer buf2 = memoryManager.allocate(s2, col2);
      ByteBuffer b2 = buf2.toDirectByteBuffer(0, (int) s2);
      b2.putLong(0, s2);
      Assert.assertEquals(b2.getLong(0), s2);

      File dir = new File(_tmpDir);
      File[] files = dir.listFiles();
      Assert.assertEquals(files.length, 2);

      Arrays.sort(files, new Comparator<File>() {
        @Override
        public int compare(File o1, File o2) {
          return o1.getName().compareTo(o2.getName());
        }
      });

      String fileName = files[0].getName();
      Assert.assertTrue(fileName.contains(segmentName));

      fileName = files[1].getName();
      Assert.assertTrue(fileName.contains(segmentName));
    }

    List<String> allocationContexts = PinotDataBuffer.getBufferInfo();
    Assert.assertEquals(allocationContexts.size(), 0);
    Assert.assertEquals(new File(_tmpDir).listFiles().length, 0);
  }

  @Test
  public void testSmallBlocksForSameColumn()
      throws Exception {
    final String segmentName = "someSegment";
    File dir = new File(_tmpDir);
    try (PinotDataBufferMemoryManager memoryManager = new MmapMemoryManager(_tmpDir, segmentName)) {
      final long s1 = 500;
      final long s2 = 1000;
      final String col1 = "col1";
      PinotDataBuffer buf1 = memoryManager.allocate(s1, col1);

      PinotDataBuffer buf2 = memoryManager.allocate(s2, col1);

      ByteBuffer b1 = buf1.toDirectByteBuffer(0, (int) s1);
      b1.putLong(0, s1);

      ByteBuffer b2 = buf2.toDirectByteBuffer(0, (int) s2);
      b2.putLong(0, s2);

      Assert.assertEquals(b1.getLong(0), s1);
      Assert.assertEquals(b2.getLong(0), s2);
      Assert.assertEquals(dir.listFiles().length, 1);
    }

    List<String> allocationContexts = PinotDataBuffer.getBufferInfo();
    Assert.assertEquals(allocationContexts.size(), 0);
    Assert.assertEquals(dir.listFiles().length, 0);
  }

  @Test
  public void testCornerConditions()
      throws Exception {
    final String segmentName = "someSegment";
    try (PinotDataBufferMemoryManager memoryManager = new MmapMemoryManager(_tmpDir, segmentName)) {
      final long s1 = MmapMemoryManager.getDefaultFileLength() - 1;
      final long s2 = 1;
      final long s3 = 100 * 1024 * 1024;
      final String colName = "col";
      final byte v1 = 56;
      final byte v2 = 11;
      final byte v3 = 32;

      // Allocate a buffer 1 less than the default file length, and write the last byte of the buffer.
      PinotDataBuffer b1 = memoryManager.allocate(s1, colName);
      ByteBuffer bb1 = b1.toDirectByteBuffer(0, (int) s1);
      bb1.put((int) s1 - 1, v1);

      // Allocate another buffer that is 1 byte in size, should be in the same file.
      // Write a value in the byte.
      PinotDataBuffer b2 = memoryManager.allocate(s2, colName);
      ByteBuffer bb2 = b2.toDirectByteBuffer(0, (int) s2);
      bb2.put((int) s2 - 1, v2);

      // Verify that there is only one file.
      File dir = new File(_tmpDir);
      Assert.assertEquals(dir.listFiles().length, 1);

      // Now allocate another buffer that will open a second file, write a value in the first byte of the buffer.
      PinotDataBuffer b3 = memoryManager.allocate(s3, colName);
      ByteBuffer bb3 = b3.toDirectByteBuffer(0, (int) s3);
      bb3.put(0, v3);

      // Ensure that there are 2 files.
      Assert.assertEquals(dir.listFiles().length, 2);

      // Make sure that the values written are preserved.
      Assert.assertEquals(bb1.get((int) s1 - 1), v1);
      Assert.assertEquals(bb2.get((int) s2 - 1), v2);
      Assert.assertEquals(bb3.get(0), v3);
    }

    List<String> allocationContexts = PinotDataBuffer.getBufferInfo();
    if (allocationContexts.size() != 0) {
      throw new AssertionError("Expected no allocation contexts but got: \n"
          + allocationContexts.stream().collect(Collectors.joining("\n")));
    }
  }

  /// A mapping that fails to close, e.g. because its msync fails, must not leave the other mappings mapped or the
  /// files on disk, and the failure must surface as an IOException.
  @Test
  public void testCloseUnmapsAndDeletesEverythingWhenOneBufferFailsToClose()
      throws Exception {
    String segmentName = "closeFailureSegment";
    PinotBufferFactory originalFactory = PinotDataBuffer.getFactory();
    List<PinotDataBuffer> mappedBuffers = new ArrayList<>();
    PinotDataBuffer.useFactory(new PinotBufferFactory() {
      @Override
      public PinotDataBuffer allocateDirect(long size, ByteOrder byteOrder) {
        return originalFactory.allocateDirect(size, byteOrder);
      }

      @Override
      public PinotDataBuffer mapFile(File file, boolean readOnly, long offset, long size, ByteOrder byteOrder)
          throws IOException {
        PinotDataBuffer buffer = spy(originalFactory.mapFile(file, readOnly, offset, size, byteOrder));
        if (mappedBuffers.isEmpty()) {
          doThrow(new RuntimeException("msync failed")).when(buffer).flush();
        }
        mappedBuffers.add(buffer);
        return buffer;
      }
    });
    File dir = new File(_tmpDir);
    try {
      MmapMemoryManager memoryManager = new MmapMemoryManager(_tmpDir, segmentName);
      // The first allocation fills a whole file, so the second one maps a second file.
      memoryManager.allocate(MmapMemoryManager.getDefaultFileLength(), "col1");
      memoryManager.allocate(1000, "col2");
      Assert.assertEquals(mappedBuffers.size(), 2);
      Assert.assertEquals(dir.listFiles((d, name) -> name.startsWith(segmentName)).length, 2);

      IOException e = Assert.expectThrows(IOException.class, memoryManager::close);
      Assert.assertEquals(e.getCause().getMessage(), "msync failed");
    } finally {
      PinotDataBuffer.useFactory(originalFactory);
    }

    // The mapping after the failing one is still closed, nothing stays mapped, and both files are deleted.
    verify(mappedBuffers.get(1)).close();
    Assert.assertEquals(PinotDataBuffer.getBufferInfo().size(), 0);
    Assert.assertEquals(dir.listFiles((d, name) -> name.startsWith(segmentName)).length, 0);
  }
}
