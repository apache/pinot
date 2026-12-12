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
package org.apache.pinot.server.realtime;

import java.io.File;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hc.core5.http.Header;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.FileUploadDownloadClient;
import org.apache.pinot.common.utils.SimpleHttpResponse;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;


/// Tests for [ServerSegmentCompletionProtocolHandler]. Not thread-safe: the handler keeps its uploader config in static
/// fields, which each test sets and restores.
public class ServerSegmentCompletionProtocolHandlerTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testTable__0__0__20260101T0000Z";
  private static final String AUTH_TOKEN = "Basic YWRtaW46dmVyeXNlY3JldA==";

  private File _tempDir;

  @BeforeMethod
  public void setUp()
      throws Exception {
    _tempDir = Files.createTempDirectory("ServerSegmentCompletionProtocolHandlerTest").toFile();
  }

  @AfterMethod
  public void tearDown() {
    // The uploader config is held in static fields, so restore the defaults for the other tests in this JVM.
    ServerSegmentCompletionProtocolHandler.init(new PinotConfiguration());
    FileUtils.deleteQuietly(_tempDir);
  }

  @Test
  public void testUploadReingestedSegmentDoesNotLogAuthToken()
      throws Exception {
    ServerSegmentCompletionProtocolHandler.init(new PinotConfiguration(Map.of("auth.token", AUTH_TOKEN)));
    File segmentTarFile = createSegmentTarFile();
    String segmentStoreUri = "file://" + new File(_tempDir, "deepStore").getAbsolutePath();
    ControllerLeaderLocator leaderLocator = mock(ControllerLeaderLocator.class);
    when(leaderLocator.getControllerLeader(RAW_TABLE_NAME)).thenReturn(Pair.of("localhost", 9000));

    InfoLogCapture logCapture = InfoLogCapture.attachTo(ServerSegmentCompletionProtocolHandler.class.getName());
    try (MockedStatic<ControllerLeaderLocator> locator = mockStatic(ControllerLeaderLocator.class);
        MockedConstruction<FileUploadDownloadClient> clients = mockConstruction(FileUploadDownloadClient.class,
            (client, context) -> when(client.uploadSegmentMetadata(any(URI.class), anyString(), any(File.class),
                anyList(), anyList(), anyInt())).thenReturn(new SimpleHttpResponse(200, "OK")))) {
      locator.when(ControllerLeaderLocator::getInstance).thenReturn(leaderLocator);
      ServerSegmentCompletionProtocolHandler handler =
          new ServerSegmentCompletionProtocolHandler(mock(ServerMetrics.class), RAW_TABLE_NAME + "_REALTIME");

      handler.uploadReingestedSegment(SEGMENT_NAME, segmentStoreUri, segmentTarFile);

      // The token must still be sent to the controller.
      ArgumentCaptor<List<Header>> headers = ArgumentCaptor.captor();
      verify(clients.constructed().get(0)).uploadSegmentMetadata(any(URI.class), eq(SEGMENT_NAME), any(File.class),
          headers.capture(), anyList(), anyInt());
      assertTrue(headers.getValue().stream().anyMatch(header -> AUTH_TOKEN.equals(header.getValue())));
    } finally {
      logCapture.detach();
    }

    List<String> messages = logCapture.getMessages();
    assertTrue(messages.stream().anyMatch(message -> message.contains("Uploading segment metadata")),
        messages.toString());
    assertTrue(messages.stream().noneMatch(message -> message.contains(AUTH_TOKEN)), messages.toString());
  }

  private File createSegmentTarFile()
      throws Exception {
    File segmentDir = new File(_tempDir, SEGMENT_NAME);
    FileUtils.forceMkdir(segmentDir);
    FileUtils.writeStringToFile(new File(segmentDir, V1Constants.MetadataKeys.METADATA_FILE_NAME),
        "segment.name = " + SEGMENT_NAME, StandardCharsets.UTF_8);
    FileUtils.writeStringToFile(new File(segmentDir, V1Constants.SEGMENT_CREATION_META), "", StandardCharsets.UTF_8);
    File segmentTarFile = new File(_tempDir, SEGMENT_NAME + TarCompressionUtils.TAR_GZ_FILE_EXTENSION);
    TarCompressionUtils.createCompressedTarFile(segmentDir, segmentTarFile);
    return segmentTarFile;
  }

  /// Captures the messages one logger emits at INFO and above. The test log4j2.xml keeps `org.apache.pinot` at WARN,
  /// so the logger is raised to INFO while the capture is attached.
  private static final class InfoLogCapture extends AbstractAppender {
    private final List<String> _messages = new CopyOnWriteArrayList<>();
    private final Logger _logger;

    private InfoLogCapture(Logger logger) {
      super("ServerSegmentCompletionProtocolHandlerTestCapture", null, null, true, Property.EMPTY_ARRAY);
      _logger = logger;
    }

    static InfoLogCapture attachTo(String loggerName) {
      LoggerContext context = (LoggerContext) LogManager.getContext(false);
      InfoLogCapture capture = new InfoLogCapture(context.getLogger(loggerName));
      capture.start();
      capture._logger.addAppender(capture);
      context.getConfiguration().getLoggerConfig(loggerName).setLevel(Level.INFO);
      context.updateLoggers();
      return capture;
    }

    void detach() {
      _logger.removeAppender(this);
      stop();
      // Attaching registered a LoggerConfig for this logger. Remove it to leave the shared configuration as found.
      LoggerContext context = _logger.getContext();
      context.getConfiguration().removeLogger(_logger.getName());
      context.updateLoggers();
    }

    List<String> getMessages() {
      return List.copyOf(_messages);
    }

    @Override
    public void append(LogEvent event) {
      _messages.add(event.getMessage().getFormattedMessage());
    }
  }
}
