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
package org.apache.pinot.segment.local.segment.creator.impl.text;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


public class LuceneIndexingAnalyzerTest {

  @DataProvider
  public Object[][] analyzerFailures() {
    return new Object[][]{
        {new IOException(), true},
        {new UncheckedIOException(new IOException()), true},
        {new RuntimeException(new InterruptedException()), true},
        {new CancellationException(), true},
        {new RuntimeException(new TimeoutException()), true},
        {new NumberFormatException(), false},
        {new RuntimeException(new IllegalStateException()), false}
    };
  }

  @Test(dataProvider = "analyzerFailures")
  public void testIsTransientFailure(Exception failure, boolean expected) {
    assertEquals(LuceneIndexingAnalyzer.isTransientFailure(failure), expected);
  }
}
