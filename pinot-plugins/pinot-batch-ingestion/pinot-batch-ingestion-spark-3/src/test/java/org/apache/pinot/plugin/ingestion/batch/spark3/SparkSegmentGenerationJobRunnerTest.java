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
package org.apache.pinot.plugin.ingestion.batch.spark3;

import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.plugin.ingestion.batch.common.SegmentGenerationJobUtils;
import org.apache.pinot.plugin.inputformat.csv.CSVRecordReader;
import org.apache.pinot.plugin.inputformat.csv.CSVRecordReaderConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.Schema.SchemaBuilder;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.ingestion.batch.spec.Constants;
import org.apache.pinot.spi.ingestion.batch.spec.ExecutionFrameworkSpec;
import org.apache.pinot.spi.ingestion.batch.spec.PinotFSSpec;
import org.apache.pinot.spi.ingestion.batch.spec.RecordReaderSpec;
import org.apache.pinot.spi.ingestion.batch.spec.SegmentGenerationJobSpec;
import org.apache.pinot.spi.ingestion.batch.spec.TableSpec;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.spark.SparkContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class SparkSegmentGenerationJobRunnerTest {
  private SparkContext _sparkContext;

  @BeforeClass
  public void setup() {
    _sparkContext = new SparkContext("local", SparkSegmentGenerationJobRunnerTest.class.getName());
  }

  private SegmentGenerationJobSpec setupAppendTableSpec(File testDir)
      throws Exception {
    File inputDir = new File(testDir, "input");
    inputDir.mkdirs();
    File inputFile = new File(inputDir, "input.csv");
    FileUtils.writeLines(inputFile, Lists.newArrayList("col1,col2", "value1,1", "value2,2"));

    File outputDir = new File(testDir, "output");
    final String outputFilename = "myTable_OFFLINE_0.tar.gz";
    FileUtils.touch(new File(outputDir, outputFilename));
    final String existingFilename = "myTable_OFFLINE_100.tar.gz";
    FileUtils.touch(new File(outputDir, existingFilename));

    final String schemaName = "myTable";
    File schemaFile = new File(testDir, "myTable.schema");
    Schema schema = new SchemaBuilder().setSchemaName(schemaName).addSingleValueDimension("col1", DataType.STRING)
        .addMetric("col2", DataType.INT).build();
    FileUtils.write(schemaFile, schema.toPrettyJsonString(), StandardCharsets.UTF_8);

    File tableConfigFile = new File(testDir, "myTable.table");
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").setNumReplicas(1).build();
    FileUtils.write(tableConfigFile, tableConfig.toJsonString(), StandardCharsets.UTF_8);

    SegmentGenerationJobSpec jobSpec = new SegmentGenerationJobSpec();
    jobSpec.setJobType("SegmentCreation");
    jobSpec.setInputDirURI(inputDir.toURI().toString());
    jobSpec.setOutputDirURI(outputDir.toURI().toString());
    jobSpec.setOverwriteOutput(false);

    RecordReaderSpec recordReaderSpec = new RecordReaderSpec();
    recordReaderSpec.setDataFormat("csv");
    recordReaderSpec.setClassName(CSVRecordReader.class.getName());
    recordReaderSpec.setConfigClassName(CSVRecordReaderConfig.class.getName());
    jobSpec.setRecordReaderSpec(recordReaderSpec);

    TableSpec tableSpec = new TableSpec();
    tableSpec.setTableName("myTable");
    tableSpec.setSchemaURI(schemaFile.toURI().toString());
    tableSpec.setTableConfigURI(tableConfigFile.toURI().toString());
    jobSpec.setTableSpec(tableSpec);

    ExecutionFrameworkSpec efSpec = new ExecutionFrameworkSpec();
    efSpec.setName("standalone");
    efSpec.setSegmentGenerationJobRunnerClassName(SparkSegmentGenerationJobRunner.class.getName());
    jobSpec.setExecutionFrameworkSpec(efSpec);

    PinotFSSpec pfsSpec = new PinotFSSpec();
    pfsSpec.setScheme("file");
    pfsSpec.setClassName(LocalPinotFS.class.getName());
    jobSpec.setPinotFSSpecs(List.of(pfsSpec));

    return jobSpec;
  }

  private SegmentGenerationJobSpec setupRefreshTableSpec(File testDir)
      throws Exception {
    File inputDir = new File(testDir, "input");
    inputDir.mkdirs();

    // Create two input files
    File inputFile1 = new File(inputDir, "input1.csv");
    File inputFile2 = new File(inputDir, "input2.csv");
    FileUtils.writeLines(inputFile1, Lists.newArrayList("col1,col2", "value1,1", "value2,2"));
    FileUtils.writeLines(inputFile2, Lists.newArrayList("col1,col2", "value3,3", "value4,4"));

    File outputDir = new File(testDir, "output");
    final String schemaName = "myTable";
    File schemaFile = new File(testDir, "myTable.schema");
    Schema schema = new SchemaBuilder().setSchemaName(schemaName).addSingleValueDimension("col1", DataType.STRING)
        .addMetric("col2", DataType.INT).build();
    FileUtils.write(schemaFile, schema.toPrettyJsonString(), StandardCharsets.UTF_8);

    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(null, "REFRESH", "DAILY", true));
    File tableConfigFile = new File(testDir, "myTable.table");
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").setNumReplicas(1)
        .setIngestionConfig(ingestionConfig).build();
    FileUtils.write(tableConfigFile, tableConfig.toJsonString(), StandardCharsets.UTF_8);

    SegmentGenerationJobSpec jobSpec = new SegmentGenerationJobSpec();
    jobSpec.setJobType("SegmentCreation");
    jobSpec.setInputDirURI(inputDir.toURI().toString());
    jobSpec.setOutputDirURI(outputDir.toURI().toString());
    jobSpec.setOverwriteOutput(false);

    RecordReaderSpec recordReaderSpec = new RecordReaderSpec();
    recordReaderSpec.setDataFormat("csv");
    recordReaderSpec.setClassName(CSVRecordReader.class.getName());
    recordReaderSpec.setConfigClassName(CSVRecordReaderConfig.class.getName());
    jobSpec.setRecordReaderSpec(recordReaderSpec);

    TableSpec tableSpec = new TableSpec();
    tableSpec.setTableName("myTable");
    tableSpec.setSchemaURI(schemaFile.toURI().toString());
    tableSpec.setTableConfigURI(tableConfigFile.toURI().toString());
    jobSpec.setTableSpec(tableSpec);

    ExecutionFrameworkSpec efSpec = new ExecutionFrameworkSpec();
    efSpec.setName("standalone");
    efSpec.setSegmentGenerationJobRunnerClassName(SparkSegmentGenerationJobRunner.class.getName());
    jobSpec.setExecutionFrameworkSpec(efSpec);

    PinotFSSpec pfsSpec = new PinotFSSpec();
    pfsSpec.setScheme("file");
    pfsSpec.setClassName(LocalPinotFS.class.getName());
    jobSpec.setPinotFSSpecs(List.of(pfsSpec));

    return jobSpec;
  }

  /// Input files with the same name in the `2009` and `2010` sub-directories, written to matching output
  /// sub-directories with overwriteOutput enabled.
  private SegmentGenerationJobSpec setupNestedInputSpec(File testDir)
      throws Exception {
    File inputDir = new File(testDir, "input");
    File inputSubDir1 = new File(inputDir, "2009");
    File inputSubDir2 = new File(inputDir, "2010");
    inputSubDir1.mkdirs();
    inputSubDir2.mkdirs();

    File inputFile1 = new File(inputSubDir1, "input.csv");
    FileUtils.writeLines(inputFile1, Lists.newArrayList("col1,col2", "value1,1", "value2,2"));

    File inputFile2 = new File(inputSubDir2, "input.csv");
    FileUtils.writeLines(inputFile2, Lists.newArrayList("col1,col2", "value3,3", "value4,4"));

    File outputDir = new File(testDir, "output");

    // Set up schema file.
    final String schemaName = "mySchema";
    File schemaFile = new File(testDir, "schema");
    Schema schema = new SchemaBuilder().setSchemaName(schemaName).addSingleValueDimension("col1", DataType.STRING)
        .addMetric("col2", DataType.INT).build();
    FileUtils.write(schemaFile, schema.toPrettyJsonString(), StandardCharsets.UTF_8);

    // Set up table config file.
    File tableConfigFile = new File(testDir, "tableConfig");
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").setNumReplicas(1).build();
    FileUtils.write(tableConfigFile, tableConfig.toJsonString(), StandardCharsets.UTF_8);

    SegmentGenerationJobSpec jobSpec = new SegmentGenerationJobSpec();
    jobSpec.setJobType("SegmentCreation");
    jobSpec.setInputDirURI(inputDir.toURI().toString());
    jobSpec.setSearchRecursively(true);
    jobSpec.setOutputDirURI(outputDir.toURI().toString());
    jobSpec.setOverwriteOutput(true);

    RecordReaderSpec recordReaderSpec = new RecordReaderSpec();
    recordReaderSpec.setDataFormat("csv");
    recordReaderSpec.setClassName(CSVRecordReader.class.getName());
    recordReaderSpec.setConfigClassName(CSVRecordReaderConfig.class.getName());
    jobSpec.setRecordReaderSpec(recordReaderSpec);

    TableSpec tableSpec = new TableSpec();
    tableSpec.setTableName("myTable");
    tableSpec.setSchemaURI(schemaFile.toURI().toString());
    tableSpec.setTableConfigURI(tableConfigFile.toURI().toString());
    jobSpec.setTableSpec(tableSpec);

    ExecutionFrameworkSpec efSpec = new ExecutionFrameworkSpec();
    efSpec.setName("standalone");
    efSpec.setSegmentGenerationJobRunnerClassName(SparkSegmentGenerationJobRunner.class.getName());
    jobSpec.setExecutionFrameworkSpec(efSpec);

    PinotFSSpec pfsSpec = new PinotFSSpec();
    pfsSpec.setScheme("file");
    pfsSpec.setClassName(LocalPinotFS.class.getName());
    jobSpec.setPinotFSSpecs(List.of(pfsSpec));

    return jobSpec;
  }

  @Test
  public void testSegmentGeneration()
      throws Exception {
    File testDir = Files.createTempDirectory("testSegmentGeneration-").toFile();
    testDir.delete();
    testDir.mkdirs();

    SegmentGenerationJobSpec jobSpec = setupAppendTableSpec(testDir);

    SparkSegmentGenerationJobRunner jobRunner = new SparkSegmentGenerationJobRunner(jobSpec);
    jobRunner.run();

    final String outputFilename = "myTable_OFFLINE_0.tar.gz";
    final String existingFilename = "myTable_OFFLINE_100.tar.gz";
    File outputDir = new File(testDir, "output");

    File oldSegmentFile = new File(outputDir, existingFilename);
    Assert.assertTrue(oldSegmentFile.exists());

    // The output directory should have the original file in it (since we aren't overwriting)
    File newSegmentFile = new File(outputDir, outputFilename);
    Assert.assertTrue(newSegmentFile.exists());
    Assert.assertTrue(newSegmentFile.isFile());
    Assert.assertTrue(newSegmentFile.length() == 0);

    // Now run again, but this time with overwriting of output files, and confirm we got a valid segment file.
    jobSpec.setOverwriteOutput(true);
    jobRunner = new SparkSegmentGenerationJobRunner(jobSpec);
    jobRunner.run();

    // The original file should still be there.
    Assert.assertTrue(oldSegmentFile.exists());

    Assert.assertTrue(newSegmentFile.exists());
    Assert.assertTrue(newSegmentFile.isFile());
    Assert.assertTrue(newSegmentFile.length() > 0);

    // FUTURE - validate contents of file?
  }

  @Test
  public void testStagingMoveHonorsOverwriteOutput()
      throws Exception {
    File testDir = Files.createTempDirectory("testStagingMoveHonorsOverwriteOutput-").toFile();
    SegmentGenerationJobSpec jobSpec = setupAppendTableSpec(testDir);
    FileUtils.writeLines(new File(testDir, "input/input2.csv"),
        Lists.newArrayList("col1,col2", "value3,3", "value4,4"));
    File stagingDir = new File(testDir, "staging");
    jobSpec.getExecutionFrameworkSpec().setExtraConfigs(new HashMap<>(
        Map.of(SegmentGenerationJobUtils.STAGING_DIR, stagingDir.toURI().toString(),
            SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "2")));

    new SparkSegmentGenerationJobRunner(jobSpec).run();

    File outputDir = new File(testDir, "output");
    File existingSegmentFile = new File(outputDir, "myTable_OFFLINE_0.tar.gz");
    File newSegmentFile = new File(outputDir, "myTable_OFFLINE_1.tar.gz");
    File unrelatedSegmentFile = new File(outputDir, "myTable_OFFLINE_100.tar.gz");
    // overwriteOutput=false has to hold for the final staging move too, not only for the executors' writes.
    Assert.assertEquals(existingSegmentFile.length(), 0);
    Assert.assertTrue(newSegmentFile.length() > 0);
    Assert.assertEquals(unrelatedSegmentFile.length(), 0);
    Assert.assertFalse(stagingDir.exists());

    jobSpec.setOverwriteOutput(true);
    new SparkSegmentGenerationJobRunner(jobSpec).run();

    Assert.assertTrue(existingSegmentFile.length() > 0);
    Assert.assertTrue(newSegmentFile.length() > 0);
    Assert.assertEquals(unrelatedSegmentFile.length(), 0);
    Assert.assertFalse(stagingDir.exists());
  }

  @Test
  public void testFailedStagingMoveKeepsStagingDirectory()
      throws Exception {
    File testDir = Files.createTempDirectory("testFailedStagingMoveKeepsStagingDirectory-").toFile();
    SegmentGenerationJobSpec jobSpec = setupAppendTableSpec(testDir);
    jobSpec.setOverwriteOutput(true);
    File stagingDir = new File(testDir, "staging");
    jobSpec.getExecutionFrameworkSpec().setExtraConfigs(
        new HashMap<>(Map.of(SegmentGenerationJobUtils.STAGING_DIR, stagingDir.toURI().toString())));
    List<PinotFSSpec> localFSSpecs = jobSpec.getPinotFSSpecs();
    PinotFSSpec failingFSSpec = new PinotFSSpec();
    failingFSSpec.setScheme("file");
    failingFSSpec.setClassName(FailingMoveLocalPinotFS.class.getName());
    jobSpec.setPinotFSSpecs(List.of(failingFSSpec));
    File outputSegmentFile = new File(testDir, "output/myTable_OFFLINE_0.tar.gz");

    try {
      Assert.expectThrows(LinkageError.class, () -> new SparkSegmentGenerationJobRunner(jobSpec).run());
    } finally {
      PinotFSFactory.register("file", LocalPinotFS.class.getName(), new PinotConfiguration());
    }

    // The overwrite deleted the old output before the move failed, so staging holds the only copy of the segment.
    Assert.assertFalse(outputSegmentFile.exists());
    Assert.assertTrue(new File(stagingDir, "myTable_OFFLINE_0.tar.gz").length() > 0);

    // The next run starts from an empty staging directory, so a leftover file is not moved to the output.
    FileUtils.touch(new File(stagingDir, "myTable_OFFLINE_7.tar.gz"));
    jobSpec.setPinotFSSpecs(localFSSpecs);
    new SparkSegmentGenerationJobRunner(jobSpec).run();

    Assert.assertTrue(outputSegmentFile.length() > 0);
    Assert.assertFalse(new File(testDir, "output/myTable_OFFLINE_7.tar.gz").exists());
    Assert.assertFalse(stagingDir.exists());
  }

  @Test
  public void testSegmentGenerationWithConsistentPush()
      throws Exception {
    File testDir = Files.createTempDirectory("testSegmentGenerationWithConsistentPush-").toFile();
    testDir.delete();
    testDir.mkdirs();

    SegmentGenerationJobSpec jobSpec = setupRefreshTableSpec(testDir);
    SparkSegmentGenerationJobRunner jobRunner = new SparkSegmentGenerationJobRunner(jobSpec);
    jobRunner.run();

    // Assert that the segment name generator spec is present and has the correct value
    Assert.assertNotNull(jobSpec.getSegmentNameGeneratorSpec());
    Assert.assertEquals(jobSpec.getSegmentNameGeneratorSpec().getConfigs().keySet().size(), 1);
    Assert.assertTrue(jobSpec.getSegmentNameGeneratorSpec().getConfigs().containsKey("segment.name.postfix"));
    // Value should be the current time but we can't predict it, so just check that it's a number
    Assert.assertTrue(jobSpec.getSegmentNameGeneratorSpec().getConfigs().get("segment.name.postfix").matches("\\d+"));
    String segmentNamePostfix = jobSpec.getSegmentNameGeneratorSpec().getConfigs().get("segment.name.postfix");

    String expectedSegmentName0 = "myTable_OFFLINE_" + segmentNamePostfix + "_0.tar.gz";
    String expectedSegmentName1 = "myTable_OFFLINE_" + segmentNamePostfix + "_1.tar.gz";

    // Get list of files in the output directory and assert segment name
    File outputDir = new File(testDir, "output");
    File[] files = outputDir.listFiles();
    Set<String> fileNames = Arrays.stream(files).map(File::getName).collect(Collectors.toSet());
    Set<String> expectedNames = Set.of(expectedSegmentName0, expectedSegmentName1);
    Assert.assertEquals(fileNames, expectedNames);
  }

  @Test
  public void testInputFilesWithSameNameInDifferentDirectories()
      throws Exception {
    File testDir = Files.createTempDirectory("testSegmentGeneration-").toFile();
    testDir.delete();
    testDir.mkdirs();

    SegmentGenerationJobSpec jobSpec = setupNestedInputSpec(testDir);
    File outputDir = new File(testDir, "output");

    SparkSegmentGenerationJobRunner jobRunner = new SparkSegmentGenerationJobRunner(jobSpec);
    jobRunner.run();

    // Check that both segment files are created

    File newSegmentFile2009 = new File(outputDir, "2009/myTable_OFFLINE_0.tar.gz");
    Assert.assertTrue(newSegmentFile2009.exists());
    Assert.assertTrue(newSegmentFile2009.isFile());
    Assert.assertTrue(newSegmentFile2009.length() > 0);

    File newSegmentFile2010 = new File(outputDir, "2010/myTable_OFFLINE_0.tar.gz");
    Assert.assertTrue(newSegmentFile2010.exists());
    Assert.assertTrue(newSegmentFile2010.isFile());
    Assert.assertTrue(newSegmentFile2010.length() > 0);
  }

  @Test
  public void testRerunWithStagingReplacesRegeneratedPartitions()
      throws Exception {
    File testDir = Files.createTempDirectory("testRerunWithStagingReplacesRegeneratedPartitions-").toFile();
    SegmentGenerationJobSpec jobSpec = setupNestedInputSpec(testDir);
    File stagingDir = new File(testDir, "staging");
    jobSpec.getExecutionFrameworkSpec().setExtraConfigs(new HashMap<>(
        Map.of(SegmentGenerationJobUtils.STAGING_DIR, stagingDir.toURI().toString(),
            SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "2")));
    File outputDir = new File(testDir, "output");

    new SparkSegmentGenerationJobRunner(jobSpec).run();

    for (String partition : List.of("2009", "2010")) {
      Assert.assertEquals(Set.of(new File(outputDir, partition).list()), Set.of("myTable_OFFLINE_0.tar.gz"));
    }

    // Regenerate both partitions with another codec. The push job selects every segment archive under the output
    // directory, so the gzip archives of the first run must not be left next to the new ones.
    jobSpec.setSegmentTarCompressionCodec(Constants.SEGMENT_COMPRESSION_CODEC_ZSTD);
    new SparkSegmentGenerationJobRunner(jobSpec).run();

    for (String partition : List.of("2009", "2010")) {
      Assert.assertEquals(Set.of(new File(outputDir, partition).list()), Set.of("myTable_OFFLINE_0.tar.zst"));
    }
    Assert.assertFalse(stagingDir.exists());
  }

  @Test
  public void testFailedStagingCleanupAbortsBeforeSpark()
      throws Exception {
    File testDir = Files.createTempDirectory("testFailedStagingCleanupAbortsBeforeSpark-").toFile();
    SegmentGenerationJobSpec jobSpec = setupAppendTableSpec(testDir);
    jobSpec.setOverwriteOutput(true);
    File outputDir = new File(testDir, "output");
    FileUtils.deleteDirectory(outputDir);
    File stagingDir = new File(testDir, "staging");
    stagingDir.mkdirs();
    File retainedSegment = new File(stagingDir, "myTable_OFFLINE_retained.tar.gz");
    FileUtils.writeStringToFile(retainedSegment, "retained", StandardCharsets.UTF_8);
    jobSpec.getExecutionFrameworkSpec().setExtraConfigs(
        new HashMap<>(Map.of(SegmentGenerationJobUtils.STAGING_DIR, stagingDir.toURI().toString())));

    PinotFSSpec failingDeleteFSSpec = new PinotFSSpec();
    failingDeleteFSSpec.setScheme("file");
    failingDeleteFSSpec.setClassName(FailingDeleteLocalPinotFS.class.getName());
    jobSpec.setPinotFSSpecs(List.of(failingDeleteFSSpec));

    AtomicBoolean sparkJobStarted = new AtomicBoolean();
    SparkListener listener = new SparkListener() {
      @Override
      public void onJobStart(SparkListenerJobStart jobStart) {
        sparkJobStarted.set(true);
      }
    };
    _sparkContext.addSparkListener(listener);
    IOException thrown;
    try {
      thrown = expectThrows(IOException.class, () -> new SparkSegmentGenerationJobRunner(jobSpec).run());
    } finally {
      _sparkContext.removeSparkListener(listener);
      PinotFSFactory.register("file", LocalPinotFS.class.getName(), new PinotConfiguration());
    }

    assertTrue(thrown.getMessage().contains(stagingDir.toURI().toString()));
    assertFalse(sparkJobStarted.get());
    assertEquals(outputDir.list(), new String[0]);
    assertEquals(Set.of(stagingDir.list()), Set.of("myTable_OFFLINE_retained.tar.gz"));

    // If delete returns false because the staging directory is already gone, the run proceeds and only moves this
    // run's segments to the output.
    PinotFSSpec alreadyGoneFSSpec = new PinotFSSpec();
    alreadyGoneFSSpec.setScheme("file");
    alreadyGoneFSSpec.setClassName(DeleteAlreadyGoneLocalPinotFS.class.getName());
    jobSpec.setPinotFSSpecs(List.of(alreadyGoneFSSpec));
    try {
      new SparkSegmentGenerationJobRunner(jobSpec).run();
    } finally {
      PinotFSFactory.register("file", LocalPinotFS.class.getName(), new PinotConfiguration());
    }

    assertEquals(Set.of(outputDir.list()), Set.of("myTable_OFFLINE_0.tar.gz"));
    assertFalse(stagingDir.exists());
  }

  /// Fails every move with an [Error], like a deep store client that hits a class loading problem during the final
  /// move from staging. The executors only copy files into staging, so only that final move is affected.
  public static class FailingMoveLocalPinotFS extends LocalPinotFS {
    @Override
    public boolean doMove(URI srcUri, URI dstUri) {
      throw new LinkageError("Injected failure moving " + srcUri);
    }
  }

  /// Returns `false` from [#delete] without removing the path, simulating a filesystem whose cleanup fails without
  /// throwing.
  public static class FailingDeleteLocalPinotFS extends LocalPinotFS {
    @Override
    public boolean delete(URI segmentUri, boolean forceDelete) {
      return false;
    }
  }

  /// Removes the path and returns `false` from [#delete], simulating a staging directory that disappeared concurrently
  /// between `exists` and `delete`.
  public static class DeleteAlreadyGoneLocalPinotFS extends LocalPinotFS {
    @Override
    public boolean delete(URI segmentUri, boolean forceDelete)
        throws IOException {
      super.delete(segmentUri, forceDelete);
      return false;
    }
  }
}
