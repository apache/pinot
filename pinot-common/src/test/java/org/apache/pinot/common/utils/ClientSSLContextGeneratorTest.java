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
package org.apache.pinot.common.utils;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.X509TrustManager;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Tests legacy client trust settings without changing the test runner's JVM trust store.
public class ClientSSLContextGeneratorTest {
  @Test
  public void testJvmTrustStore()
      throws Exception {
    Path trustStore = Path.of(getClass().getResource("/tls/truststore.p12").toURI());
    String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Djavax.net.ssl.trustStore=" + trustStore, "-Djavax.net.ssl.trustStoreType=PKCS12",
        "-Djavax.net.ssl.trustStorePassword=changeit", "-cp", classpath, ClientSSLContextGeneratorTest.class.getName())
        .redirectErrorStream(true).start();
    try {
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "JVM trust store check timed out");
      assertEquals(process.exitValue(), 0, new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      process.destroyForcibly();
    }
  }

  /// Runs in the child JVM so the default trust manager uses only the test trust store.
  public static void main(String[] args)
      throws Exception {
    X509TrustManager manager = trustManager(new PinotConfiguration());
    manager.checkServerTrusted(certificateChain("truststore.p12"), "RSA");
    X509Certificate[] unrelated = certificateChain("truststore-updated.p12");
    assertThrows(CertificateException.class, () -> manager.checkServerTrusted(unrelated, "RSA"));
  }

  @Test
  public void testExplicitTrustSettings()
      throws Exception {
    X509Certificate[] chain = certificateChain("truststore.p12");
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty("server.enable-verification", false);
    trustManager(config).checkServerTrusted(chain, "RSA");

    Path caFile = Files.createTempFile("pinot-ca", ".cer");
    try {
      Files.write(caFile, chain[0].getEncoded());
      config.setProperty("server.enable-verification", true);
      config.setProperty("server.ca-cert", caFile.toString());
      trustManager(config).checkServerTrusted(chain, "RSA");
    } finally {
      Files.deleteIfExists(caFile);
    }
  }

  private static X509Certificate[] certificateChain(String file)
      throws Exception {
    KeyStore store = KeyStore.getInstance("PKCS12");
    try (InputStream input = ClientSSLContextGeneratorTest.class.getResourceAsStream("/tls/" + file)) {
      store.load(input, "changeit".toCharArray());
    }
    return new X509Certificate[]{(X509Certificate) store.getCertificate("mykey")};
  }

  private static X509TrustManager trustManager(PinotConfiguration config)
      throws Exception {
    return (X509TrustManager) new ClientSSLContextGenerator(config).setupTrustManagers()[0];
  }
}
