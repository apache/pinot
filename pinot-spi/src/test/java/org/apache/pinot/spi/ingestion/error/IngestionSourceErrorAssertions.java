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
package org.apache.pinot.spi.ingestion.error;

import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.exception.ExceptionUtils;

import static org.assertj.core.api.Assertions.assertThat;


public final class IngestionSourceErrorAssertions {
  private IngestionSourceErrorAssertions() {
  }

  public static IngestionSourceErrorClassification classify(Throwable failure) {
    return IngestionSourceErrorClassifier.classify(failure)
        .orElseThrow(() -> new AssertionError("Not classified: " + describe(failure)));
  }

  public static IngestionSourceErrorClassification assertAuth(Throwable failure, @Nullable String target) {
    IngestionSourceErrorClassification classification = classify(failure);
    String description = describe(failure);
    assertThat(classification.getCategory()).as("%s", description).isEqualTo(IngestionSourceErrorCategory.AUTH);
    assertThat(classification.getTarget()).as("%s", description).isEqualTo(target);
    return classification;
  }

  public static IngestionSourceErrorClassification assertSourceRead(Throwable failure, @Nullable String target) {
    IngestionSourceErrorClassification classification = classify(failure);
    String description = describe(failure);
    assertThat(classification.getCategory()).as("%s", description).isEqualTo(IngestionSourceErrorCategory.SOURCE_READ);
    assertThat(classification.getTarget()).as("%s", description).isEqualTo(target);
    return classification;
  }

  public static void assertNotClassified(Throwable failure) {
    assertThat(failure).isNotNull();
    Optional<IngestionSourceErrorClassification> classification = IngestionSourceErrorClassifier.classify(failure);
    assertThat(classification).as("%s", describe(failure)).isEmpty();
  }

  private static String describe(Throwable failure) {
    return ExceptionUtils.getStackTrace(failure);
  }
}
