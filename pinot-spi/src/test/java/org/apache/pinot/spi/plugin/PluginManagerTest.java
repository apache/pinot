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
package org.apache.pinot.spi.plugin;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.stream.StreamConsumerFactory;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

public class PluginManagerTest {

  private static final String TEST_RECORD_READER_FILE = "TestRecordReader.java";

  private File _tempDir;
  private String _jarFile;
  private File _jarDirFile;

  private File _p1;
  private File _p1Copy;
  private File _p2;
  private File _p3;
  private File _p4;

  @BeforeClass
  public void setup()
      throws IOException {
    _tempDir = new File(System.getProperty("java.io.tmpdir"), "pinot-plugin-test");
    FileUtils.deleteDirectory(_tempDir);
    _tempDir.mkdirs();
  }

  @Test
  public void testGetPluginsToLoad()
      throws IOException {
    /* We have two plugin directories (../plugins/d1/ and ../plugins/d2/)
     * plugins to include = [ p1, p2, p3 ]
     * d1 has plugins: p1
     * d2 has plugins: p1, p2, p3, p4
     * We expect d1/p1, d2/p2, d2/p3 to be picked up
     *   - ensuring second instance of p1 is ignored
     *   - ensuring p4 is ignored as it's not on the plugins to include list
     */

    String pluginsDirs = _tempDir + "/plugins/d1;" + _tempDir + "/plugins/d2;";
    String pluginsToInclude = "p1;p2;p3"; // specifically excluding p3.jar

    File pluginsDir = new File(_tempDir + "/plugins");
    pluginsDir.mkdir();
    File subPluginsDir1 = new File(pluginsDir + "/d1");
    subPluginsDir1.mkdir();
    File subPluginsDir2 = new File(pluginsDir + "/d2");
    subPluginsDir2.mkdir();

    _p1 = new File(pluginsDir + "/d1/p1/p1.jar");
    FileUtils.touch(_p1);
    _p1Copy = new File(pluginsDir + "/d2/p1/p1.jar");
    FileUtils.touch(_p1Copy);
    _p2 = new File(pluginsDir + "/d2/p2/p2.jar");
    FileUtils.touch(_p2);
    _p3 = new File(pluginsDir + "/d2/p3/p3.jar");
    FileUtils.touch(_p3);
    _p4 = new File(pluginsDir + "/d2/p4/p4.jar");
    FileUtils.touch(_p4);

    HashMap<String, File> actualPluginsMap = PluginManager.get().getPluginsToLoad(pluginsDirs, pluginsToInclude);
    Assert.assertEquals(actualPluginsMap.size(), 3);

    HashMap<String, String> actualPluginNamesAndPaths = new HashMap<>();
    for (Map.Entry<String, File> entry : actualPluginsMap.entrySet()) {
      actualPluginNamesAndPaths.put(entry.getKey(), entry.getValue().getAbsolutePath());
    }
    HashMap<String, String> expectedPluginNamesAndPaths = new HashMap<>();
    expectedPluginNamesAndPaths.put("p1", _p1.getParentFile().getAbsolutePath());
    expectedPluginNamesAndPaths.put("p2", _p2.getParentFile().getAbsolutePath());
    expectedPluginNamesAndPaths.put("p3", _p3.getParentFile().getAbsolutePath());

    Assert.assertEquals(actualPluginNamesAndPaths, expectedPluginNamesAndPaths);
  }

  @Test
  public void testLegacyKafkaPluginIncludes()
      throws IOException {
    File pluginJar = new File(_tempDir, "kafka-plugins/pinot-kafka-4.0/kafka.jar");
    FileUtils.touch(pluginJar);
    for (String oldName : List.of("pinot-kafka-2.0", "pinot-kafka-3.0")) {
      assertEquals(PluginManager.get().getPluginsToLoad(pluginJar.getParentFile().getParent(), oldName),
          Map.of("pinot-kafka-4.0", pluginJar.getParentFile()));
    }
  }

  @Test
  public void testLatePluginAliasRegistration()
      throws Exception {
    File pluginJar = new File(_tempDir, "renamed-plugins/current-plugin/plugin.jar");
    FileUtils.touch(pluginJar);
    String oldDirectories = System.getProperty(PluginManager.PLUGINS_DIR_PROPERTY_NAME);
    String oldIncludes = System.getProperty(PluginManager.PLUGINS_INCLUDE_PROPERTY_NAME);
    PluginManager manager;
    try {
      System.setProperty(PluginManager.PLUGINS_DIR_PROPERTY_NAME, pluginJar.getParentFile().getParent());
      System.setProperty(PluginManager.PLUGINS_INCLUDE_PROPERTY_NAME, "legacy-plugin");
      manager = new PluginManager();
    } finally {
      restoreProperty(PluginManager.PLUGINS_DIR_PROPERTY_NAME, oldDirectories);
      restoreProperty(PluginManager.PLUGINS_INCLUDE_PROPERTY_NAME, oldIncludes);
    }
    assertThrows(RuntimeException.class, () -> manager.loadClass("current-plugin", String.class.getName()));
    manager.registerBackwardCompatiblePluginName("legacy-plugin", "current-plugin");
    manager.registerBackwardCompatiblePluginName("legacy-plugin", "current-plugin");
    assertSame(manager.loadClass("legacy-plugin", String.class.getName()), String.class);
    assertEquals(manager.<String>createInstance("legacy-plugin:" + String.class.getName()), "");
    assertEquals(manager.createTypedInstance("legacy-plugin:" + String.class.getName(), CharSequence.class), "");
  }

  @Test
  public void testTypedCreationChecksTypeBeforeInitialization()
      throws Exception {
    PluginManager manager = PluginManager.get();
    String className = UnrelatedPlugin.class.getName();
    ClassCastException error = expectThrows(ClassCastException.class,
        () -> manager.createTypedInstance(className, CharSequence.class));
    assertEquals(error.getMessage(), className + " is not assignable to java.lang.CharSequence");
    assertEquals(manager.createTypedInstance(String.class.getName(), CharSequence.class), "");
  }

  /// A class that must be rejected without running its initializer.
  public static class UnrelatedPlugin {
    static {
      fail("An unrelated plugin must not be initialized");
    }
  }

  private static void restoreProperty(String name, String value) {
    if (value == null) {
      System.clearProperty(name);
    } else {
      System.setProperty(name, value);
    }
  }

  @Test
  public void testSimple()
      throws Exception {

    String jarDir = _tempDir + "/test-record-reader";
    _jarFile = jarDir + "/test-record-reader.jar";
    _jarDirFile = new File(jarDir);
    _jarDirFile.mkdirs();

    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    URL javaFile = Thread.currentThread().getContextClassLoader().getResource(TEST_RECORD_READER_FILE);
    if (javaFile != null) {
      int compileStatus = compiler.run(null, null, null, javaFile.getFile(), "-d", _tempDir.getAbsolutePath());
      Assert.assertTrue(compileStatus == 0, "Error when compiling resource: " + TEST_RECORD_READER_FILE);

      URL classFile = Thread.currentThread().getContextClassLoader().getResource("TestRecordReader.class");

      if (classFile != null) {
        JarOutputStream jos = new JarOutputStream(new FileOutputStream(_jarFile));
        jos.putNextEntry(new JarEntry(new File(classFile.getFile()).getName()));
        jos.write(FileUtils.readFileToByteArray(new File(classFile.getFile())));
        jos.closeEntry();
        jos.close();

        PluginManager.get().load("test-record-reader", _jarDirFile);

        RecordReader testRecordReader = PluginManager.get().createInstance("test-record-reader", "TestRecordReader");
        testRecordReader.init(null, null, null);
        int count = 0;
        while (testRecordReader.hasNext()) {
          GenericRow row = testRecordReader.next();
          count++;
        }

        Assert.assertEquals(count, 10);
      }
    }
  }

  /// A thin plugin's index names shared-store jars relative to the distribution root, which is an ancestor of the
  /// plugin directory at any depth. Entries are separated by ':' or newlines; a missing entry is skipped.
  @Test
  public void testIndexedJars()
      throws IOException {
    File dist = new File(_tempDir, "thin-dist");
    File store = new File(dist, "plugin-libs");
    store.mkdirs();
    File depA = new File(store, "a-1.0.jar");
    File depB = new File(store, "b-2.0.jar");
    Files.write(depA.toPath(), new byte[0]);
    Files.write(depB.toPath(), new byte[0]);
    File nested = new File(dist, "plugins/pinot-input-format/pinot-x");
    nested.mkdirs();
    Files.writeString(new File(nested, PluginManager.PLUGIN_CLASSPATH_INDEX_FILE_NAME).toPath(),
        "plugin-libs/a-1.0.jar:plugin-libs/missing.jar\nplugin-libs/b-2.0.jar\n");
    assertEquals(PluginManager.indexedJars(nested), List.of(depA.getAbsoluteFile(), depB.getAbsoluteFile()));

    File flat = new File(dist, "plugins/pinot-y");
    flat.mkdirs();
    Files.writeString(new File(flat, PluginManager.PLUGIN_CLASSPATH_INDEX_FILE_NAME).toPath(), "plugin-libs/b-2.0.jar");
    assertEquals(PluginManager.indexedJars(flat), List.of(depB.getAbsoluteFile()));

    // A relative plugins.dir, as in -Dplugins.dir=plugins with the distribution root as working directory.
    File relative = new File(new File(System.getProperty("user.dir")).getAbsoluteFile().toPath()
        .relativize(nested.getAbsoluteFile().toPath()).toString());
    assertEquals(PluginManager.indexedJars(relative), List.of(depA.getAbsoluteFile(), depB.getAbsoluteFile()));

    File fat = new File(dist, "plugins/pinot-z");
    fat.mkdirs();
    assertEquals(PluginManager.indexedJars(fat), List.of());
  }

  @Test
  public void testBackwardCompatible() {
    Assert.assertEquals(PluginManager
            .loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.realtime.stream.SimpleAvroMessageDecoder"),
        "org.apache.pinot.plugin.inputformat.avro.SimpleAvroMessageDecoder");
    Assert.assertEquals(PluginManager
            .loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.realtime.stream.SimpleAvroMessageDecoder"),
        "org.apache.pinot.plugin.inputformat.avro.SimpleAvroMessageDecoder");
    Assert.assertEquals(PluginManager
            .loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.realtime.impl.kafka.KafkaAvroMessageDecoder"),
        "org.apache.pinot.plugin.inputformat.avro.KafkaAvroMessageDecoder");
    Assert.assertEquals(PluginManager
            .loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.realtime.impl.kafka.KafkaJSONMessageDecoder"),
        "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder");

    // RecordReader
    Assert.assertEquals(
        PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.data.readers.AvroRecordReader"),
        "org.apache.pinot.plugin.inputformat.avro.AvroRecordReader");
    Assert.assertEquals(
        PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.data.readers.CSVRecordReader"),
        "org.apache.pinot.plugin.inputformat.csv.CSVRecordReader");
    Assert.assertEquals(
        PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.data.readers.JSONRecordReader"),
        "org.apache.pinot.plugin.inputformat.json.JSONRecordReader");
    Assert.assertEquals(
        PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.orc.data.readers.ORCRecordReader"),
        "org.apache.pinot.plugin.inputformat.orc.ORCRecordReader");
    Assert.assertEquals(
        PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.parquet.data.readers.ParquetRecordReader"),
        "org.apache.pinot.plugin.inputformat.parquet.ParquetRecordReader");
    Assert.assertEquals(
        PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.data.readers.ThriftRecordReader"),
        "org.apache.pinot.plugin.inputformat.thrift.ThriftRecordReader");

    // PinotFS
    Assert.assertEquals(PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.filesystem.AzurePinotFS"),
        "org.apache.pinot.plugin.filesystem.AzurePinotFS");
    Assert.assertEquals(PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.filesystem.HadoopPinotFS"),
        "org.apache.pinot.plugin.filesystem.HadoopPinotFS");
    Assert.assertEquals(PluginManager.loadClassWithBackwardCompatibleCheck("org.apache.pinot.filesystem.LocalPinotFS"),
        "org.apache.pinot.spi.filesystem.LocalPinotFS");

    // StreamConsumerFactory
    Assert.assertEquals(PluginManager
            .loadClassWithBackwardCompatibleCheck("org.apache.pinot.core.realtime.impl.kafka2.KafkaConsumerFactory"),
        "org.apache.pinot.plugin.stream.kafka40.KafkaConsumerFactory");
    Assert.assertEquals(PluginManager
            .loadClassWithBackwardCompatibleCheck("org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory"),
        "org.apache.pinot.plugin.stream.kafka40.KafkaConsumerFactory");
  }

  @DataProvider(name = "recordReaderClassNames")
  public Object[][] recordReaderClassNames() {
    return new Object[][]{
        {"avro", "org.apache.pinot.plugin.inputformat.avro.AvroRecordReader"},
        {"AVRO", "org.apache.pinot.plugin.inputformat.avro.AvroRecordReader"},
        {"csv", "org.apache.pinot.plugin.inputformat.csv.CSVRecordReader"},
        {"json", "org.apache.pinot.plugin.inputformat.json.JSONRecordReader"},
        {"orc", "org.apache.pinot.plugin.inputformat.orc.ORCRecordReader"},
        {"parquet", "org.apache.pinot.plugin.inputformat.parquet.ParquetRecordReader"},
        {"protobuf", "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufRecordReader"},
        {"PROTOBUF", "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufRecordReader"},
        {"thrift", "org.apache.pinot.plugin.inputformat.thrift.ThriftRecordReader"}
    };
  }

  @Test(dataProvider = "recordReaderClassNames")
  public void testGetRecordReaderClassName(String inputFormat, String expectedClassName) {
    String actualClassName = PluginManager.get().getRecordReaderClassName(inputFormat);
    Assert.assertEquals(actualClassName, expectedClassName,
        "RecordReader class name mismatch for input: " + inputFormat);
  }

  @Test
  public void testGetRecordReaderClassNameWithUnknownFormat() {
    Assert.assertNull(PluginManager.get().getRecordReaderClassName("unknown"));
    Assert.assertNull(PluginManager.get().getRecordReaderClassName("xml"));
    Assert.assertNull(PluginManager.get().getRecordReaderClassName("gzipped_avro"));
  }

  @DataProvider(name = "recordReaderConfigClassNames")
  public Object[][] recordReaderConfigClassNames() {
    return new Object[][]{
        {"avro", "org.apache.pinot.plugin.inputformat.avro.AvroRecordReaderConfig"},
        {"AVRO", "org.apache.pinot.plugin.inputformat.avro.AvroRecordReaderConfig"},
        {"csv", "org.apache.pinot.plugin.inputformat.csv.CSVRecordReaderConfig"},
        {"parquet", "org.apache.pinot.plugin.inputformat.parquet.ParquetRecordReaderConfig"},
        {"protobuf", "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufRecordReaderConfig"},
        {"PROTOBUF", "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufRecordReaderConfig"},
        {"thrift", "org.apache.pinot.plugin.inputformat.thrift.ThriftRecordReaderConfig"}
    };
  }

  @Test(dataProvider = "recordReaderConfigClassNames")
  public void testGetRecordReaderConfigClassName(String inputFormat, String expectedClassName) {
    String actualClassName = PluginManager.get().getRecordReaderConfigClassName(inputFormat);
    Assert.assertEquals(actualClassName, expectedClassName,
        "RecordReaderConfig class name mismatch for input: " + inputFormat);
  }

  @Test
  public void testGetRecordReaderConfigClassNameWithUnknownFormat() {
    Assert.assertNull(PluginManager.get().getRecordReaderConfigClassName("unknown"));
    Assert.assertNull(PluginManager.get().getRecordReaderConfigClassName("gzipped_avro"));
  }

  @Test
  public void testGetRecordReaderConfigClassNameReturnsNullForFormatsWithoutConfig() {
    // JSON and ORC don't have config classes registered
    Assert.assertNull(PluginManager.get().getRecordReaderConfigClassName("json"));
    Assert.assertNull(PluginManager.get().getRecordReaderConfigClassName("orc"));
  }

  @Test
  public void testRegisterRecordReaderClass() {
    String customReaderClass = "com.example.CustomRecordReader";
    String customConfigClass = "com.example.CustomRecordReaderConfig";

    // Register custom classes for an existing format
    PluginManager.get().registerRecordReaderClass("avro", customReaderClass, customConfigClass);

    // Verify the registration
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("avro"), customReaderClass);
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("avro"), customConfigClass);

    // Restore original values
    PluginManager.get().registerRecordReaderClass("avro",
        "org.apache.pinot.plugin.inputformat.avro.AvroRecordReader",
        "org.apache.pinot.plugin.inputformat.avro.AvroRecordReaderConfig");
  }

  @Test
  public void testRegisterRecordReaderClassWithNullValues() {
    String originalReaderClass = PluginManager.get().getRecordReaderClassName("csv");
    String originalConfigClass = PluginManager.get().getRecordReaderConfigClassName("csv");

    // Register with null reader class - should not change the reader class
    PluginManager.get().registerRecordReaderClass("csv", null, "com.example.NewConfig");
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("csv"), originalReaderClass);

    // Register with null config class - should not change the config class
    PluginManager.get().registerRecordReaderClass("csv", "com.example.NewReader", null);
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("csv"), "com.example.NewConfig");

    // Restore original values
    PluginManager.get().registerRecordReaderClass("csv", originalReaderClass, originalConfigClass);
  }

  @Test
  public void testRegisterRecordReaderClassWithNewFormat() {
    // Registering with a new format should add it to the maps
    PluginManager.get().registerRecordReaderClass("customFormat", "com.example.Reader", "com.example.Config");

    // Should return the registered values
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("customFormat"), "com.example.Reader");
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("customFormat"), "com.example.Config");
  }

  @Test
  public void testGetRecordReaderClassNameCaseInsensitivity() {
    // Test that input format lookup is case-insensitive
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("AVRO"),
        PluginManager.get().getRecordReaderClassName("avro"));
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("Avro"),
        PluginManager.get().getRecordReaderClassName("avro"));
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("CSV"),
        PluginManager.get().getRecordReaderClassName("csv"));
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("Json"),
        PluginManager.get().getRecordReaderClassName("json"));
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("PROTOBUF"),
        PluginManager.get().getRecordReaderClassName("protobuf"));
  }

  @Test
  public void testGetRecordReaderConfigClassNameCaseInsensitivity() {
    // Test that config class lookup is case-insensitive
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("AVRO"),
        PluginManager.get().getRecordReaderConfigClassName("avro"));
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("Csv"),
        PluginManager.get().getRecordReaderConfigClassName("csv"));
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("PROTOBUF"),
        PluginManager.get().getRecordReaderConfigClassName("protobuf"));
  }

  @Test
  public void testPluginManagerSingleton() {
    // Verify that PluginManager.get() always returns the same instance
    PluginManager instance1 = PluginManager.get();
    PluginManager instance2 = PluginManager.get();
    Assert.assertSame(instance1, instance2, "PluginManager should be a singleton");
  }

  @Test
  public void testGetPluginClassLoadersEmptyOnFreshInstance() {
    PluginManager pm = new PluginManager();
    Set<ClassLoader> loaders = pm.getPluginClassLoaders();
    Assert.assertNotNull(loaders, "getPluginClassLoaders() must never return null");
    Assert.assertTrue(loaders.isEmpty(),
        "A fresh PluginManager with no loaded plugins should return an empty set");
  }

  @Test
  public void testGetPluginClassLoadersIncludesNewStylePlugin()
      throws Exception {
    // New-style plugins (with pinot-plugin.properties) are loaded into a ClassRealm.
    // Old-style plugins (without the file) are NOT returned by getPluginClassLoaders().
    File newStyleDir = new File(_tempDir, "new-style-plugin-for-cl-test");
    newStyleDir.mkdirs();
    Files.createFile(newStyleDir.toPath().resolve("pinot-plugin.properties"));
    String className = "UnrelatedRealmPlugin";
    File source = new File(_tempDir, className + ".java");
    Files.writeString(source.toPath(), "public class " + className + " {"
        + " static { if (true) throw new AssertionError(\"Unrelated plugin was initialized\"); } }");
    assertEquals(ToolProvider.getSystemJavaCompiler().run(null, null, null, "-d", _tempDir.getAbsolutePath(),
        source.getAbsolutePath()), 0, "Failed to compile the realm test fixture");
    try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(new File(newStyleDir, "dummy.jar")))) {
      jos.putNextEntry(new JarEntry(className + ".class"));
      Files.copy(_tempDir.toPath().resolve(className + ".class"), jos);
      jos.closeEntry();
    }
    File oldStyleDir = new File(_tempDir, "old-style-plugin-for-cl-test");
    oldStyleDir.mkdirs();
    try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(new File(oldStyleDir, "dummy.jar")))) {
      // intentionally empty JAR — no pinot-plugin.properties
    }

    PluginManager pm = new PluginManager();
    Assert.assertTrue(pm.getPluginClassLoaders().isEmpty(), "Should start empty");

    pm.load("old-style-plugin-for-cl-test", oldStyleDir);
    Assert.assertTrue(pm.getPluginClassLoaders().isEmpty(),
        "Old-style plugins must not appear in getPluginClassLoaders()");

    pm.load("new-style-plugin-for-cl-test", newStyleDir);
    Set<ClassLoader> loaders = pm.getPluginClassLoaders();
    Assert.assertEquals(loaders.size(), 1,
        "New-style plugin must appear in getPluginClassLoaders()");
    assertEquals(
        pm.createTypedInstance("new-style-plugin-for-cl-test:" + String.class.getName(), CharSequence.class), "");
    String qualifiedName = "new-style-plugin-for-cl-test:" + className;
    assertSame(pm.loadClass(qualifiedName).getClassLoader(), loaders.iterator().next());
    ClassCastException error = expectThrows(ClassCastException.class,
        () -> pm.createTypedInstance(qualifiedName, StreamConsumerFactory.class));
    assertEquals(error.getMessage(), className + " is not assignable to " + StreamConsumerFactory.class.getName());
  }

  @Test
  public void testRegisterRecordReaderClassCaseInsensitivity() {
    // Test that registration works with different case formats
    String customClass = "com.example.TestReader";
    String customConfig = "com.example.TestConfig";

    // Register with uppercase
    PluginManager.get().registerRecordReaderClass("TESTFORMAT", customClass, customConfig);

    // Should be retrievable with lowercase
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("testformat"), customClass);
    Assert.assertEquals(PluginManager.get().getRecordReaderConfigClassName("testformat"), customConfig);

    // Should be retrievable with mixed case
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("TestFormat"), customClass);
  }

  @Test
  public void testRegisterOverwritesExistingRegistration() {
    String originalClass = PluginManager.get().getRecordReaderClassName("json");

    // Register a new class for json
    String newClass = "com.example.NewJsonReader";
    PluginManager.get().registerRecordReaderClass("json", newClass, null);

    // Verify it was overwritten
    Assert.assertEquals(PluginManager.get().getRecordReaderClassName("json"), newClass);

    // Restore original
    PluginManager.get().registerRecordReaderClass("json", originalClass, null);
  }

  @Test
  public void testLoadClassWithBackwardCompatibleCheckWithUnknownClass() {
    // Unknown classes should return as-is
    String unknownClass = "com.example.UnknownClass";
    Assert.assertEquals(PluginManager.loadClassWithBackwardCompatibleCheck(unknownClass), unknownClass);
  }

  @Test
  public void testLoadClassWithBackwardCompatibleCheckWithNull() {
    // Null should return null
    Assert.assertNull(PluginManager.loadClassWithBackwardCompatibleCheck(null));
  }

  @AfterClass
  public void tearDown() throws Exception {
    FileUtils.deleteDirectory(_tempDir);
    FileUtils.deleteQuietly(_jarDirFile);
  }
}
