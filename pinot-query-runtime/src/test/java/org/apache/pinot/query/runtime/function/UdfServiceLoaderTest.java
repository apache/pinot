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
package org.apache.pinot.query.runtime.function;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import org.apache.pinot.common.function.scalar.LogicalFunctions;
import org.apache.pinot.core.udf.Udf;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;



/// Guards the [Udf] service registrations against a scalar function signature changing underneath them.
///
/// A [Udf.FromAnnotatedMethod] subclass binds to its scalar function reflectively in its constructor, so changing
/// that method's signature makes the constructor throw. `ServiceLoader` turns that into a
/// `ServiceConfigurationError`, which fails every caller that iterates the SPI rather than only the provider at
/// fault, so one stale lookup disables UDF loading altogether.
public class UdfServiceLoaderTest {

  /// Iterating the SPI must instantiate every registered implementation. This is the failure mode a broken
  /// reflective lookup produces, and it covers implementations added later without listing them here.
  @Test
  public void testEveryRegisteredUdfCanBeInstantiated() {
    List<String> udfNames = new ArrayList<>();
    for (Udf udf : ServiceLoader.load(Udf.class)) {
      assertThat(udf.getMainName()).as(udf.getClass().getName() + " has no main name").isNotNull();
      udfNames.add(udf.getClass().getName());
    }
    assertThat(udfNames).as("No Udf implementation was registered").isNotEmpty();
    assertThat(udfNames).contains(NotUdf.class.getName());
  }

  /// `LogicalFunctions.not` takes a nullable `Boolean`, and no primitive `boolean` overload exists, so `NotUdf`
  /// has to look up the boxed one. Constructing it is the assertion: the constructor resolves that method
  /// reflectively and throws `NoSuchMethodException` when the lookup names a signature that is not there.
  @Test
  public void testNotUdfBindsToTheNullableBooleanOverload()
      throws NoSuchMethodException {
    assertThat(LogicalFunctions.class.getMethod("not", Boolean.class)).isNotNull();
    // Pin the reason the boxed lookup is required: the primitive overload the stale lookup asked for is gone.
    assertThatThrownBy(() -> LogicalFunctions.class.getMethod("not", boolean.class))
        .isInstanceOf(NoSuchMethodException.class);

    NotUdf notUdf = new NotUdf();
    assertThat(notUdf.getMainName()).isEqualTo("not");
    assertThat(notUdf.getAllNames()).contains("not");
  }
}
