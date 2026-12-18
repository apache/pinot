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
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.X509TrustManager;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.Test;

import static org.testng.Assert.assertThrows;


/// Tests legacy client trust settings without sharing state or changing the JVM trust store.
public class ClientSSLContextGeneratorTest {
  @Test
  public void testServerVerification()
      throws Exception {
    KeyStore store = KeyStore.getInstance("PKCS12");
    try (InputStream input = getClass().getResourceAsStream("/tls/truststore.p12")) {
      store.load(input, "changeit".toCharArray());
    }
    X509Certificate[] chain = {(X509Certificate) store.getCertificate("mykey")};
    PinotConfiguration config = new PinotConfiguration();
    X509TrustManager defaultManager = trustManager(config);
    assertThrows(CertificateException.class, () -> defaultManager.checkServerTrusted(chain, "RSA"));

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

  private static X509TrustManager trustManager(PinotConfiguration config)
      throws Exception {
    return (X509TrustManager) new ClientSSLContextGenerator(config).setupTrustManagers()[0];
  }
}
