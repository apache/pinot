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
package org.apache.pinot.query.runtime.operator;

import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class OperatorTypeRegistryTest {

  @Test
  public void testAllBuiltInTypesRegistered() {
    for (MultiStageOperator.Type builtIn : MultiStageOperator.Type.values()) {
      OperatorTypeDescriptor descriptor = OperatorTypeRegistry.fromId(builtIn.getId());
      assertThat(descriptor)
          .as("Built-in type " + builtIn + " (id=" + builtIn.getId() + ") not in registry")
          .isNotNull()
          .as("Registry entry for id=" + builtIn.getId() + " should be the enum constant")
          .isSameAs(builtIn);
    }
  }

  @Test
  public void testRegistryContainsExactlyBuiltIns() {
    // No extra plugins on the test classpath: registry size == Type.values().length
    assertThat(OperatorTypeRegistry.size())
        .as("Registry should contain exactly the built-in types when no plugins are present")
        .isEqualTo(MultiStageOperator.Type.values().length);
  }

  @Test
  public void testFromIdUnknownReturnsNull() {
    // Pick an id well outside the current built-in range
    assertThat(OperatorTypeRegistry.fromId(9999)).isNull();
    assertThat(OperatorTypeRegistry.fromId(-1)).isNull();
  }

  @Test
  public void testBuiltInDescriptorMethodsDelegateToEnum() {
    MultiStageOperator.Type aggregate = MultiStageOperator.Type.AGGREGATE;
    OperatorTypeDescriptor descriptor = OperatorTypeRegistry.fromId(aggregate.getId());
    assertThat(descriptor).isNotNull();
    assertThat(descriptor.getId()).isEqualTo(aggregate.getId());
    assertThat(descriptor.name()).isEqualTo(aggregate.name());
    assertThat(descriptor.getStatKeyClass()).isEqualTo(aggregate.getStatKeyClass());
  }
}
