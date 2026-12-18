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
package org.apache.pinot.spi.env;

import java.util.Map;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


/// Verifies that dynamic config references cannot expand external lookups or loop indefinitely.
public class LocalConfigReferenceResolverTest {
  @Test
  public void testNestedLocalReferencesResolve() {
    assertEquals(LocalConfigReferenceResolver.resolve("${first}", Map.of(
        "first", "${second}", "second", "1000")), "1000");
  }

  @Test
  public void testExternalReferencesRemainOpaqueEvenThroughLocalAlias() {
    for (String expression : new String[]{"${sys:pinot.test.dummy.secret}", "${env:PATH}"}) {
      assertEquals(LocalConfigReferenceResolver.resolve(expression, Map.of()), expression);
      assertEquals(LocalConfigReferenceResolver.resolve("${alias}", Map.of("alias", expression)), expression);
    }
  }

  @Test
  public void testMissingAndCyclicReferencesRemainOpaque() {
    assertEquals(LocalConfigReferenceResolver.resolve("${missing}", Map.of()), "${missing}");
    assertEquals(LocalConfigReferenceResolver.resolve("${first}", Map.of(
        "first", "${second}", "second", "${first}")), "${first}");
  }
}
