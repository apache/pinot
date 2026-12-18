#!/bin/bash -x
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Build with JDK 25 and verify the client and SPI artifacts on Java 17.
# JAVA17_HOME may be set explicitly or taken from the GitHub-hosted runner variables.
set -e

VERIFIER_MODULE="pinot-java17-client-verifier"
MVN="${MVN:-./mvnw}"
JAVA17_HOME="${JAVA17_HOME:-${JAVA_HOME_17_X64:-${JAVA_HOME_17_ARM64:-}}}"

# Build JDK, for the record.
java -version
if [ -z "${JAVA17_HOME}" ] || [ ! -x "${JAVA17_HOME}/bin/java" ]; then
  echo "Set JAVA17_HOME to the Java 17 verification runtime."
  exit 1
fi
"${JAVA17_HOME}/bin/java" -version

# Build the verifier and the artifacts it exercises. Its POM records the resolved runtime classpath.
# Disable shading for both client modules; the verifier uses their standard jars and dependencies.
"${MVN}" clean package -B -ntp -T1C -pl "${VERIFIER_MODULE}" -am \
  -DskipTests \
  -Dshade.phase.prop=none \
  -Dmaven.javadoc.skip=true \
  -Dlicense.skip=true \
  -Dcheckstyle.skip=true \
  -Dspotless.check.skip=true

CLASSPATH_FILE="${VERIFIER_MODULE}/target/runtime-classpath.txt"
if [ ! -s "${CLASSPATH_FILE}" ]; then
  echo "Expected Maven to write the runtime classpath to ${CLASSPATH_FILE}" >&2
  exit 1
fi

# Tracing off for the JVM launch so hundreds of jar paths do not bury the verifier's report.
set +x
VERIFIER_CLASSPATH="${VERIFIER_MODULE}/target/classes:$(cat "${CLASSPATH_FILE}")"
# Arrow's direct buffer access needs java.nio opened for applications using the classpath.
if ! "${JAVA17_HOME}/bin/java" --add-opens=java.base/java.nio=ALL-UNNAMED -cp "${VERIFIER_CLASSPATH}" \
  org.apache.pinot.java17.ClientCompatibilityVerifier 17; then
  echo "Client and SPI verification failed. The runtime classpath was:"
  tr ':' '\n' <<< "${VERIFIER_CLASSPATH}"
  exit 1
fi
