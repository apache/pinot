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

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.lang.reflect.Constructor;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.codehaus.plexus.classworlds.ClassWorld;
import org.codehaus.plexus.classworlds.realm.ClassRealm;
import org.codehaus.plexus.classworlds.realm.DuplicateRealmException;
import org.codehaus.plexus.classworlds.realm.NoSuchRealmException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class PluginManager {

  public static final String PLUGINS_DIR_PROPERTY_NAME = "plugins.dir";
  public static final String PLUGINS_INCLUDE_PROPERTY_NAME = "plugins.include";
  public static final String DEFAULT_PLUGIN_NAME = "DEFAULT";
  private static final Logger LOGGER = LoggerFactory.getLogger(PluginManager.class);
  private static final String JAR_FILE_EXTENSION = "jar";
  private static final PluginManager PLUGIN_MANAGER = new PluginManager();
  private static final String PINOT_REALMID = "pinot";
  private static final String PINOUT_PLUGIN_PROPERTIES_FILE_NAME = "pinot-plugin.properties";
  /// Index of a plugin built with the thin-plugins profile: the jars of the shared `plugin-libs/` store
  /// that the plugin needs, as paths relative to the distribution root, separated by ':' or newlines.
  static final String PLUGIN_CLASSPATH_INDEX_FILE_NAME = "pinot-plugin.classpath";

  // For backward compatibility, this map holds a mapping from old plugins class name to its new class name.
  private static final Map<String, String> PLUGINS_BACKWARD_COMPATIBLE_CLASS_NAME_MAP = new ConcurrentHashMap<>() {
    {
      // MessageDecoder
      put("org.apache.pinot.core.realtime.stream.SimpleAvroMessageDecoder",
          "org.apache.pinot.plugin.inputformat.avro.SimpleAvroMessageDecoder");
      put("org.apache.pinot.core.realtime.impl.kafka.KafkaAvroMessageDecoder",
          "org.apache.pinot.plugin.inputformat.avro.KafkaAvroMessageDecoder");
      put("org.apache.pinot.core.realtime.impl.kafka.KafkaJSONMessageDecoder",
          "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder");

      // RecordReader
      put("org.apache.pinot.core.data.readers.AvroRecordReader",
          "org.apache.pinot.plugin.inputformat.avro.AvroRecordReader");
      put("org.apache.pinot.core.data.readers.CSVRecordReader",
          "org.apache.pinot.plugin.inputformat.csv.CSVRecordReader");
      put("org.apache.pinot.core.data.readers.JSONRecordReader",
          "org.apache.pinot.plugin.inputformat.json.JSONRecordReader");
      put("org.apache.pinot.plugin.inputformat.json.JsonRecordReader",
          "org.apache.pinot.plugin.inputformat.json.JSONRecordReader");
      put("org.apache.pinot.orc.data.readers.ORCRecordReader",
          "org.apache.pinot.plugin.inputformat.orc.ORCRecordReader");
      put("org.apache.pinot.plugin.inputformat.orc.OrcRecordReader",
          "org.apache.pinot.plugin.inputformat.orc.ORCRecordReader");
      put("org.apache.pinot.parquet.data.readers.ParquetRecordReader",
          "org.apache.pinot.plugin.inputformat.parquet.ParquetRecordReader");
      put("org.apache.pinot.core.data.readers.ThriftRecordReader",
          "org.apache.pinot.plugin.inputformat.thrift.ThriftRecordReader");

      // PinotFS
      put("org.apache.pinot.filesystem.AzurePinotFS", "org.apache.pinot.plugin.filesystem.AzurePinotFS");
      put("org.apache.pinot.filesystem.HadoopPinotFS", "org.apache.pinot.plugin.filesystem.HadoopPinotFS");
      put("org.apache.pinot.filesystem.LocalPinotFS", "org.apache.pinot.spi.filesystem.LocalPinotFS");

      // StreamConsumerFactory
      // Map every historical factory directly to the sole Kafka implementation; aliases are not chained.
      put("org.apache.pinot.core.realtime.impl.kafka2.KafkaConsumerFactory",
          "org.apache.pinot.plugin.stream.kafka40.KafkaConsumerFactory");
      put("org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
          "org.apache.pinot.plugin.stream.kafka40.KafkaConsumerFactory");
      put("org.apache.pinot.core.realtime.impl.kafka3.KafkaConsumerFactory",
          "org.apache.pinot.plugin.stream.kafka40.KafkaConsumerFactory");
      put("org.apache.pinot.plugin.stream.kafka30.KafkaConsumerFactory",
          "org.apache.pinot.plugin.stream.kafka40.KafkaConsumerFactory");
    }
  };

  private static final Map<String, String> INPUT_FORMAT_TO_RECORD_READER_CLASS_NAME_MAP =
      new HashMap<String, String>() {
        {
          put("avro", "org.apache.pinot.plugin.inputformat.avro.AvroRecordReader");
          put("csv", "org.apache.pinot.plugin.inputformat.csv.CSVRecordReader");
          put("json", "org.apache.pinot.plugin.inputformat.json.JSONRecordReader");
          put("orc", "org.apache.pinot.plugin.inputformat.orc.ORCRecordReader");
          put("parquet", "org.apache.pinot.plugin.inputformat.parquet.ParquetRecordReader");
          put("protobuf", "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufRecordReader");
          put("thrift", "org.apache.pinot.plugin.inputformat.thrift.ThriftRecordReader");
        }
      };

  private static final Map<String, String> INPUT_FORMAT_TO_RECORD_READER_CONFIG_CLASS_NAME_MAP =
      new HashMap<String, String>() {
        {
          put("avro", "org.apache.pinot.plugin.inputformat.avro.AvroRecordReaderConfig");
          put("csv", "org.apache.pinot.plugin.inputformat.csv.CSVRecordReaderConfig");
          put("protobuf", "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufRecordReaderConfig");
          put("parquet", "org.apache.pinot.plugin.inputformat.parquet.ParquetRecordReaderConfig");
          put("thrift", "org.apache.pinot.plugin.inputformat.thrift.ThriftRecordReaderConfig");
        }
      };

  private final ClassWorld _classWorld;
  private final Map<Plugin, PluginClassLoader> _registry;
  private final Map<String, String> _backwardCompatiblePluginNames = new ConcurrentHashMap<>(Map.of(
      "pinot-kafka-2.0", "pinot-kafka-4.0",
      "pinot-kafka-3.0", "pinot-kafka-4.0"));

  private String _pluginsDirectories;
  private String _pluginsInclude;
  private boolean _initialized = false;

  PluginManager() {
    // For the shaded plugins
    _registry = new ConcurrentHashMap<>();
    _registry.put(new Plugin(DEFAULT_PLUGIN_NAME), createClassLoader(List.of()));

    // for the new pinot plugins
    try {
      _classWorld = new ClassWorld();
      // to simulate behavior of legacy code, however every plugin should have a dedicated realm
      _classWorld.newRealm(DEFAULT_PLUGIN_NAME);
      _classWorld.newRealm(PINOT_REALMID, ClassLoader.getSystemClassLoader());
    } catch (DuplicateRealmException e) {
      throw new RuntimeException(e);
    }

    init();
  }

  public synchronized void init() {
    if (_initialized) {
      return;
    }
    try {
      _pluginsDirectories = System.getProperty(PLUGINS_DIR_PROPERTY_NAME);
    } catch (Exception e) {
      LOGGER.error("Failed to load system property {}", PLUGINS_DIR_PROPERTY_NAME, e);
      _pluginsDirectories = null;
    }
    try {
      _pluginsInclude = System.getProperty(PLUGINS_INCLUDE_PROPERTY_NAME);
    } catch (Exception e) {
      LOGGER.error("Failed to load system property {}", PLUGINS_INCLUDE_PROPERTY_NAME, e);
      _pluginsInclude = null;
    }
    init(_pluginsDirectories, _pluginsInclude);
    _initialized = true;
  }

  private void init(String pluginsDirectories, String pluginsInclude) {
    if (StringUtils.isEmpty(pluginsDirectories)) {
      LOGGER.info("System property '{}' is not specified. Set this system property via the JVM arguments to load "
          + "additional plugins.", PLUGINS_DIR_PROPERTY_NAME);
    } else {
      try {
        HashMap<String, File> plugins = getPluginsToLoad(pluginsDirectories, pluginsInclude);
        LOGGER.info("#getPluginsToLoad has produced {} plugins to load", plugins.size());

        for (Map.Entry<String, File> entry : plugins.entrySet()) {
          String pluginName = entry.getKey();
          File pluginDir = entry.getValue();

          try {
            load(pluginName, pluginDir);
            LOGGER.info("Successfully Loaded plugin [{}] from dir [{}]", pluginName, pluginDir);
          } catch (Exception e) {
            LOGGER.error("Failed to load plugin [{}] from dir [{}]", pluginName, pluginDir, e);
          }
        }

        initRecordReaderClassMap();
      } catch (IllegalArgumentException e) {
        LOGGER.warn(e.getMessage());
      }
    }
  }

  /// This method will take a semi-colon delimited string of directories and a semi-colon delimited string of plugin
  /// names. It will traverse the directories in order and produce a <String, File> map of plugins to be loaded.
  /// If a plugin is found in multiple directories, only the first copy of it will be picked up.
  /// @param pluginsDirectories
  /// @param pluginsInclude
  /// @return A hash map with key = plugin name, value = file object
  @VisibleForTesting
  public HashMap<String, File> getPluginsToLoad(String pluginsDirectories, String pluginsInclude)
      throws IllegalArgumentException {
    String[] directories = pluginsDirectories.split(";");
    LOGGER.info("Plugin directories: {}, parsed directories to load: '{}'", pluginsDirectories, directories);

    HashMap<String, File> finalPluginsToLoad = new HashMap<>();
    List<String> pluginsToLoad = null;
    if (!StringUtils.isEmpty(pluginsInclude)) {
      pluginsToLoad = Arrays.stream(pluginsInclude.split(";"))
          .map(this::getBackwardCompatiblePluginName).collect(Collectors.toList());
      LOGGER.info("Potential plugins to load: [{}]", Arrays.toString(pluginsToLoad.toArray()));
    }

    for (String pluginsDirectory : directories) {
      if (!new File(pluginsDirectory).exists()) {
        throw new IllegalArgumentException("Plugins dir [" + pluginsDirectory + "] doesn't exist.");
      }

      Collection<File> jarFiles =
          FileUtils.listFiles(new File(pluginsDirectory), new String[]{JAR_FILE_EXTENSION}, true);
      if (pluginsToLoad == null) {
        LOGGER.info("Please use system property '{}' to customize plugins to load. Loading all plugins: {}",
            PLUGINS_INCLUDE_PROPERTY_NAME, Arrays.toString(jarFiles.toArray()));
      }

      for (File jarFile : jarFiles) {
        File pluginDir = jarFile.getParentFile();
        String pluginName = pluginDir.getName();
        LOGGER.info("Found plugin, pluginDir: {}, pluginName: {}", pluginDir, pluginName);
        if (pluginsToLoad != null) {
          if (!pluginsToLoad.contains(pluginName)) {
            LOGGER.info("Skipping plugin: {} is not inside pluginsToLoad {}", pluginName, pluginsToLoad);
            continue;
          }
        }

        if (!finalPluginsToLoad.containsKey(pluginName)) {
          finalPluginsToLoad.put(pluginName, pluginDir);
          LOGGER.info("Added [{}] from dir [{}] to final list of plugins to load", pluginName, pluginDir);
        }
      }
    }

    return finalPluginsToLoad;
  }

  private void initRecordReaderClassMap() {
  }

  /// Loads jars recursively
  /// @param pluginName
  /// @param directory the directory of one plugin
  public void load(String pluginName, File directory) {
    Path pluginPropertiesPath = directory.toPath().resolve(PINOUT_PLUGIN_PROPERTIES_FILE_NAME);
    if (Files.isRegularFile(pluginPropertiesPath)) {
      Properties pluginProperties = new Properties();
      PinotPluginConfiguration config;
      try (Reader reader = Files.newBufferedReader(pluginPropertiesPath)) {
        pluginProperties.load(reader);
        config = new PinotPluginConfiguration(pluginProperties);
      } catch (IOException e) {
        LOGGER.warn("Failed to load plugin properties from {}", pluginPropertiesPath, e);
        throw new UncheckedIOException(e);
      }

      final ClassLoader baseClassLoader = ClassLoader.getPlatformClassLoader();

      Collection<URL> urlList;
      try (Stream<Path> pluginClasspathEntries = Files.list(directory.toPath())) {
        urlList = pluginClasspathEntries.map(p -> {
          try {
            return p.toUri().toURL();
          } catch (MalformedURLException e) {
            throw new RuntimeException(e);
          }
        }).collect(Collectors.toList());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }

      try {
        ClassRealm pluginRealm = _classWorld.newRealm(pluginName, baseClassLoader);
        urlList.forEach(pluginRealm::addURL);

        ClassRealm pinotRealm = _classWorld.getClassRealm(PINOT_REALMID);

        // All packages to look up in pinot realm BEFORE itself.
        // Acts like a prefix so all classes in (and below) the listed package are accessible.
        // Hardcoding the list here is cheap while it stays small. A cleaner long-term approach
        // would have each SPI module self-declare its exports in a META-INF/pinot-realm-exports
        // resource file (one package per line) and have PluginManager discover them at init time
        // via ClassLoader.getResources() — that would eliminate the layering violation of
        // pinot-spi naming packages from higher-level modules such as pinot-query-planner-spi.
        // TODO: implement the self-declaring META-INF/pinot-realm-exports mechanism.
        Stream.of(
            "org.apache.pinot.spi",
            "org.apache.pinot.query.planner.spi",     // RuleSetCustomizer SPI (pinot-query-planner-spi)
            "org.apache.calcite.plan"                 // RelOptRule, used by RuleSetCustomizer.customize
        ).forEach(p -> pluginRealm.importFrom(pinotRealm, p));

        // Additional importForm as specified by the plugin configuration
        config.getImportsFromPerRealm().forEach((r, ifs) -> {
          try {
            ClassRealm cr = _classWorld.getRealm(r);
            ifs.forEach(i -> pluginRealm.importFrom(cr, i));
          } catch (NoSuchRealmException e) {
            LOGGER.warn("{} realm does not exist", r);
          }
        });

        // Important: parent is not the same as baseclassloader (see pluginRealm above)
        // baseClassLoader is BEFORE self classloader (should be Platform class loader)
        // parentClassLoader is AFTER self classloader
        config.getParentRealmId().map(_classWorld::getClassRealm).ifPresent(pluginRealm::setParentRealm);
      } catch (DuplicateRealmException e) {
        throw new RuntimeException(e);
      }
      LOGGER.info("Successfully loaded plugin [{}] from jar files: {}", pluginName, Arrays.toString(urlList.toArray()));
    } else {
      LOGGER.info("Trying to load plugin [{}] from location [{}]", pluginName, directory);
      Collection<File> jarFiles = new ArrayList<>(FileUtils.listFiles(directory, new String[]{"jar"}, true));
      jarFiles.addAll(indexedJars(directory));
      Collection<URL> urlList = new ArrayList<>();
      for (File jarFile : jarFiles) {
        try {
          urlList.add(jarFile.toURI().toURL());
        } catch (MalformedURLException e) {
          LOGGER.error("Unable to load plugin [{}] jar file [{}]", pluginName, jarFile, e);
        }
      }

      PluginClassLoader classLoader = createClassLoader(urlList);
      _registry.put(new Plugin(pluginName), classLoader);

      LOGGER.info("Successfully loaded plugin [{}] from jar files: {}", pluginName, Arrays.toString(urlList.toArray()));
    }
  }

  /// The shared-store jars that the [#PLUGIN_CLASSPATH_INDEX_FILE_NAME] index of a plugin directory names, so that
  /// a JVM started without the shell launcher (which puts them on the class path) can load a thin plugin. An entry
  /// is relative to the distribution root: the nearest ancestor of the plugin directory that contains it. A plugin
  /// without an index, such as a fat plugin jar, gets no extra jars.
  @VisibleForTesting
  static List<File> indexedJars(File pluginDirectory) {
    Path index = pluginDirectory.toPath().resolve(PLUGIN_CLASSPATH_INDEX_FILE_NAME);
    if (!Files.isRegularFile(index)) {
      return List.of();
    }
    String content;
    try {
      content = Files.readString(index);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + index, e);
    }
    List<File> jars = new ArrayList<>();
    for (String entry : content.split("[:\\n]")) {
      String path = entry.strip();
      if (path.isEmpty()) {
        continue;
      }
      Path jar = null;
      // Absolute, so that a relative plugins.dir (such as "plugins") still reaches the distribution root.
      Path pluginPath = pluginDirectory.toPath().toAbsolutePath().normalize();
      for (Path dir = pluginPath.getParent(); dir != null && jar == null; dir = dir.getParent()) {
        Path candidate = dir.resolve(path);
        if (Files.isRegularFile(candidate)) {
          jar = candidate;
        }
      }
      if (jar != null) {
        jars.add(jar.toFile());
      } else {
        LOGGER.warn("{} names {}, which does not exist in any parent directory of {}", index, path, pluginDirectory);
      }
    }
    return jars;
  }

  private PluginClassLoader createClassLoader(Collection<URL> urlList) {
    URL[] urls = new URL[urlList.size()];
    urlList.toArray(urls);
    //always sort to make the behavior predictable
    Arrays.sort(urls, Comparator.comparing(URL::toString));
    return new PluginClassLoader(urls, this.getClass().getClassLoader());
  }

  /// Loads a class. The class name can be in any of the following formats
  ///
  /// - com.x.y.foo
  ///   loads the class in the default class path
  /// - pluginName:com.x.y.foo
  ///   loads the class in plugin specific classloader
  ///   @param className
  ///   @return
  ///   @throws ClassNotFoundException
  public Class<?> loadClass(String className)
      throws ClassNotFoundException {
    String pluginName = DEFAULT_PLUGIN_NAME;
    String realClassName = className;
    if (className.indexOf(":") > -1) {
      String[] split = className.split("\\:");
      pluginName = split[0];
      realClassName = split[1];
    }
    return loadClass(pluginName, realClassName);
  }

  /// Loads a class using the plugin specific class loader
  /// @param pluginName
  /// @param className
  /// @return
  /// @throws ClassNotFoundException
  public Class<?> loadClass(String pluginName, String className)
      throws ClassNotFoundException {
    // Backward compatible check.
    String name = loadClassWithBackwardCompatibleCheck(className);

    String currentPluginName = getBackwardCompatiblePluginName(pluginName);
    Plugin plugin = new Plugin(currentPluginName);
    if (_registry.containsKey(plugin)) {
      return _registry.get(plugin).loadClass(name, true);
    } else {
      try {
        return _classWorld.getRealm(currentPluginName).loadClass(name);
      } catch (NoSuchRealmException e) {
        throw new RuntimeException(e);
      }
    }
  }

  public static String loadClassWithBackwardCompatibleCheck(String className) {
    return className == null ? null : PLUGINS_BACKWARD_COMPATIBLE_CLASS_NAME_MAP.getOrDefault(className, className);
  }

  /// Loads a class by its bare or plugin-qualified name and checks its type before initialization.
  /// The class is then instantiated through its public no-argument constructor.
  public <T> T createTypedInstance(String className, Class<T> expectedType)
      throws ReflectiveOperationException {
    Class<?> loadedClass = loadClass(className);
    Class<? extends T> typedClass;
    try {
      typedClass = loadedClass.asSubclass(expectedType);
    } catch (ClassCastException e) {
      throw new ClassCastException(loadedClass.getName() + " is not assignable to " + expectedType.getName());
    }
    return typedClass.getConstructor().newInstance();
  }

  /// Create an instance of the className. The className can be in any of the following formats
  ///
  /// - com.x.y.foo
  ///   loads the class in the default class path
  /// - pluginName:com.x.y.foo
  ///   loads the class in plugin specific classloader
  ///   @param className
  ///   @return
  public <T> T createInstance(String className)
      throws Exception {
    return createInstance(className, new Class[]{}, new Object[]{});
  }

  /// Create an instance of the className. The className can be in any of the following formats
  ///
  /// - com.x.y.foo
  ///   loads the class in the default class path
  /// - pluginName:com.x.y.foo
  ///   loads the class in plugin specific classloader
  ///   @param className
  ///   @return
  public <T> T createInstance(String className, Class[] argTypes, Object[] argValues)
      throws Exception {
    String pluginName = DEFAULT_PLUGIN_NAME;
    String realClassName = className;
    if (className.indexOf(":") > -1) {
      String[] split = className.split("\\:");
      pluginName = split[0];
      realClassName = split[1];
    }
    return createInstance(pluginName, realClassName, argTypes, argValues);
  }

  /// Creates an instance of className using classloader specific to the plugin
  /// @param pluginName
  /// @param className
  /// @param <T>
  /// @return
  /// @throws Exception
  public <T> T createInstance(String pluginName, String className)
      throws Exception {
    return createInstance(pluginName, className, new Class[]{}, new Object[]{});
  }

  /// @param pluginName
  /// @param className
  /// @param argTypes
  /// @param argValues
  /// @param <T>
  /// @return
  public <T> T createInstance(String pluginName, String className, Class[] argTypes, Object[] argValues)
      throws Exception {
    Class<T> loadedClass;
    String name = loadClassWithBackwardCompatibleCheck(className);

    String currentPluginName = getBackwardCompatiblePluginName(pluginName);
    Plugin plugin = new Plugin(currentPluginName);
    if (_registry.containsKey(plugin)) {
      PluginClassLoader pluginClassLoader = _registry.get(plugin);
      loadedClass = (Class<T>) pluginClassLoader.loadClass(name, true);
    } else {
      loadedClass = (Class<T>) Class.forName(name, true, _classWorld.getRealm(currentPluginName));
    }
    Constructor<?> constructor;
    constructor = loadedClass.getConstructor(argTypes);
    Object instance = constructor.newInstance(argValues);
    return (T) instance;
  }

  public String[] getPluginsDirectories() {
    if (_pluginsDirectories != null) {
      return _pluginsDirectories.split(";");
    }
    return null;
  }

  /// Returns the set of classloaders for all new-style plugins, in load order.
  /// New-style plugins are those packaged with a `pinot-plugin.properties` file
  /// and loaded into a dedicated [ClassRealm]. Legacy shaded plugins (loaded via
  /// [PluginClassLoader]) are excluded — new SPIs should only target new-style plugins.
  ///
  /// Intended for `ServiceLoader` enumeration across plugin classloaders:
  ///
  /// ```java
  /// for (ClassLoader cl : PluginManager.get().getPluginClassLoaders()) {
  ///   for (MyService svc : ServiceLoader.load(MyService.class, cl)) { ... }
  /// }
  /// ```
  ///
  /// Call after all plugins have been loaded; classloaders added after this
  /// call returns will not appear in the snapshot.
  public synchronized Set<ClassLoader> getPluginClassLoaders() {
    Set<ClassLoader> result = new LinkedHashSet<>();
    for (ClassRealm realm : _classWorld.getRealms()) {
      String id = realm.getId();
      if (!PINOT_REALMID.equals(id) && !DEFAULT_PLUGIN_NAME.equals(id)) {
        result.add(realm);
      }
    }
    return Collections.unmodifiableSet(result);
  }

  public static PluginManager get() {
    return PLUGIN_MANAGER;
  }

  public String getRecordReaderClassName(String inputFormat) {
    String inputFormatKey = inputFormat.toLowerCase();
    return INPUT_FORMAT_TO_RECORD_READER_CLASS_NAME_MAP.get(inputFormatKey);
  }

  public String getRecordReaderConfigClassName(String inputFormat) {
    String inputFormatKey = inputFormat.toLowerCase();
    return INPUT_FORMAT_TO_RECORD_READER_CONFIG_CLASS_NAME_MAP.get(inputFormatKey);
  }

  public void registerRecordReaderClass(String inputFormat, String recordReaderClass, String recordReaderConfigClass) {
    if (recordReaderClass != null) {
      INPUT_FORMAT_TO_RECORD_READER_CLASS_NAME_MAP.put(inputFormat.toLowerCase(), recordReaderClass);
    }
    if (recordReaderConfigClass != null) {
      INPUT_FORMAT_TO_RECORD_READER_CONFIG_CLASS_NAME_MAP.put(inputFormat.toLowerCase(), recordReaderConfigClass);
    }
  }

  private String getBackwardCompatiblePluginName(String pluginName) {
    return _backwardCompatiblePluginNames.getOrDefault(pluginName, pluginName);
  }

  /// Registers a direct alias for a renamed plugin, including `plugins.include` and plugin-qualified class names.
  /// Call during bootstrap, before creating plugin instances. If eager initialization already skipped the replacement
  /// because only the old name was included, loads that replacement now. Repeated registration is harmless.
  public synchronized void registerBackwardCompatiblePluginName(String oldPluginName, String newPluginName) {
    String previousName = _backwardCompatiblePluginNames.put(oldPluginName, newPluginName);
    if (newPluginName.equals(previousName)) {
      return;
    }
    loadReplacementPluginIfNeeded(oldPluginName, newPluginName);
  }

  private void loadReplacementPluginIfNeeded(String oldPluginName, String newPluginName) {
    if (StringUtils.isEmpty(_pluginsDirectories) || StringUtils.isEmpty(_pluginsInclude)
        || !Arrays.asList(_pluginsInclude.split(";")).contains(oldPluginName)) {
      return;
    }
    if (_registry.containsKey(new Plugin(newPluginName)) || _classWorld.getClassRealm(newPluginName) != null) {
      return;
    }
    File pluginDirectory = getPluginsToLoad(_pluginsDirectories, oldPluginName).get(newPluginName);
    if (pluginDirectory != null) {
      load(newPluginName, pluginDirectory);
    }
  }

  // Register plugin class names when users try to deprecate old plugins/libraries.
  public void registerBackwardCompatibleClassName(String oldClassName, String newClassName) {
    String existingNewClassName = PLUGINS_BACKWARD_COMPATIBLE_CLASS_NAME_MAP.put(oldClassName, newClassName);
    if (existingNewClassName != null) {
      LOGGER.warn("There is already a mapping for backward compatible class from old [{}] to [{}], override it to [{}]",
          oldClassName, existingNewClassName, newClassName);
    } else {
      LOGGER.info("Registered backward compatible class name mapping from old [{}] to new [{}]", oldClassName,
          newClassName);
    }
  }
}
