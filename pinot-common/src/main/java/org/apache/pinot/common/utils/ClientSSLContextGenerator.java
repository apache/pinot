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

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.Set;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import org.apache.pinot.common.Utils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class ClientSSLContextGenerator {
  public static final String CONFIG_OF_ENABLE_SERVER_VERIFICATION = "server.enable-verification";
  private static final String CONFIG_OF_SERVER_CA_CERT = "server.ca-cert";
  private static final String CONFIG_OF_CLIENT_PKCS12_FILE = "client.pkcs12.file";
  private static final String CONFIG_OF_CLIENT_PKCS12_PASSWORD = "client.pkcs12.password";
  private static final String CONFIG_OF_SSL_PROTOCOL = "ssl.protocol";
  private static final String CONFIG_OF_KEYSTORE_TYPE = "client.keystore.type";
  private static final String CONFIG_OF_KEY_MANAGER_ALGORITHM = "ssl.keymanager.algorithm";
  private static final String CONFIG_OF_TRUST_MANAGER_ALGORITHM = "ssl.trustmanager.algorithm";
  private static final String DEFAULT_SECURITY_ALGORITHM = "TLSv1.2";
  private static final String CERTIFICATE_TYPE = "X509";
  private static final String KEYSTORE_TYPE = "PKCS12";
  private static final Logger LOGGER = LoggerFactory.getLogger(ClientSSLContextGenerator.class);

  private final String _sslProtocol;
  private final String _keyStoreType;
  private final String _keyManagerAlgorithm;
  private final String _trustManagerAlgorithm;
  private final boolean _enableServerVerification;
  private final String _serverCACertFile;
  private final String _keyStoreFile;
  private final String _keyStorePassword;

  public static Set<String> getProtectedConfigKeys() {
    return Set.of(CONFIG_OF_CLIENT_PKCS12_PASSWORD);
  }

  public ClientSSLContextGenerator(PinotConfiguration sslConfig) {
    _enableServerVerification = sslConfig.getProperty(CONFIG_OF_ENABLE_SERVER_VERIFICATION, true);
    _serverCACertFile = sslConfig.getProperty(CONFIG_OF_SERVER_CA_CERT);
    _keyStoreFile = sslConfig.getProperty(CONFIG_OF_CLIENT_PKCS12_FILE);
    _keyStorePassword = sslConfig.getProperty(CONFIG_OF_CLIENT_PKCS12_PASSWORD);
    if ((_keyStorePassword == null && _keyStoreFile != null) || (_keyStorePassword != null && _keyStoreFile == null)) {
      throw new IllegalArgumentException("Invalid configuration of keystore file and password");
    }
    _sslProtocol = sslConfig.getProperty(CONFIG_OF_SSL_PROTOCOL, DEFAULT_SECURITY_ALGORITHM);
    _keyStoreType = sslConfig.getProperty(CONFIG_OF_KEYSTORE_TYPE, KEYSTORE_TYPE);
    _keyManagerAlgorithm = sslConfig.getProperty(CONFIG_OF_KEY_MANAGER_ALGORITHM,
        KeyManagerFactory.getDefaultAlgorithm());
    _trustManagerAlgorithm = sslConfig.getProperty(CONFIG_OF_TRUST_MANAGER_ALGORITHM,
        TrustManagerFactory.getDefaultAlgorithm());
  }

  public SSLContext generate() {
    SSLContext sslContext = null;
    try {
      TrustManager[] trustManagers = setupTrustManagers();
      KeyManager[] keyManagers = setupKeyManagers();

      sslContext = SSLContext.getInstance(_sslProtocol);
      sslContext.init(keyManagers, trustManagers, null);
    } catch (Exception e) {
      LOGGER.error("Exception when generating SSLContext", e);
      Utils.rethrowException(e);
    }
    return sslContext;
  }

  @VisibleForTesting
  TrustManager[] setupTrustManagers()
      throws CertificateException, KeyStoreException, IOException, NoSuchAlgorithmException {
    if (_enableServerVerification) {
      TrustManagerFactory tmf = TrustManagerFactory.getInstance(_trustManagerAlgorithm);
      if (_serverCACertFile == null) {
        // A null KeyStore selects the JVM's default trust store.
        tmf.init((KeyStore) null);
        return tmf.getTrustManagers();
      }
      LOGGER.info("Initializing trust store from {}", _serverCACertFile);
      KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
      trustStore.load(null);
      try (FileInputStream is = new FileInputStream(new File(_serverCACertFile))) {
        CertificateFactory certificateFactory = CertificateFactory.getInstance(CERTIFICATE_TYPE);
        Collection<? extends Certificate> certificates = certificateFactory.generateCertificates(is);
        int i = 0;
        for (Certificate certificate : certificates) {
          if (!(certificate instanceof X509Certificate)) {
            continue;
          }
          X509Certificate cert = (X509Certificate) certificate;
          LOGGER.info("Read certificate serial number {} by issuer {} ", cert.getSerialNumber().toString(16),
              cert.getIssuerDN().toString());

          String serverKey = "https-server-" + i;
          trustStore.setCertificateEntry(serverKey, cert);
          i++;
        }
      }

      tmf.init(trustStore);
      LOGGER.info("Successfully initialized trust store using {}", _trustManagerAlgorithm);
      return tmf.getTrustManagers();
    }
    LOGGER.warn("Server certificate verification is disabled. All servers will be trusted!");
    TrustManager[] trustAllCerts = new TrustManager[]{
        new X509TrustManager() {
          @Override
          public void checkClientTrusted(X509Certificate[] x509Certificates, String s)
              throws CertificateException {
          }

          @Override
          public void checkServerTrusted(X509Certificate[] x509Certificates, String s)
              throws CertificateException {
          }

          @Override
          public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
          }
        }
    };
    return trustAllCerts;
  }

  private KeyManager[] setupKeyManagers() {
    if (_keyStoreFile == null) {
      return null;
    }
    try {
      KeyStore keyStore = KeyStore.getInstance(_keyStoreType);
      LOGGER.info("Setting up keystore with file {} and type {}", _keyStoreFile, _keyStoreType);
      try (FileInputStream keyStoreStream = new FileInputStream(new File(_keyStoreFile))) {
        keyStore.load(keyStoreStream, _keyStorePassword.toCharArray());
      }
      KeyManagerFactory kmf = KeyManagerFactory.getInstance(_keyManagerAlgorithm);
      kmf.init(keyStore, _keyStorePassword.toCharArray());
      LOGGER.info("Successfully initialized keystore");
      return kmf.getKeyManagers();
    } catch (Exception e) {
      Utils.rethrowException(e);
    }
    return null;
  }
}
