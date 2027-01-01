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
package org.apache.pinot.segment.local.segment.index.loader.defaultcolumn;

import java.util.Set;


public interface DefaultColumnHandler {

  /// Update the auto-generated default columns.
  ///
  /// Supported default column actions include: `ADD/UPDATE/REMOVE DIMENSION/METRIC`
  ///
  /// @throws Exception
  void updateDefaultColumns()
      throws Exception;

  /// Runs the invalidation hook before publishing replacements for existing transform-derived columns.
  ///
  /// Before it replaces existing columns in place, the handler writes a [DefaultColumnPublishMarker]. The caller clears
  /// it once the segment writer has closed, which is when the replacement is complete on disk.
  default void updateDefaultColumns(BeforePublish beforePublish)
      throws Exception {
    beforePublish.invalidate(getColumnsWithPendingTransformValueChanges());
    updateDefaultColumns();
  }

  @FunctionalInterface
  interface BeforePublish {
    void invalidate(Set<String> changingColumns)
        throws Exception;
  }

  /// Check if there is a need to add/remove/update the auto-generated default columns
  /// for the segment, according to the current table schema.
  /// @return true if there is a need to update.
  boolean needUpdateDefaultColumns();

  /// Existing columns whose pending update will regenerate values from a changed expression or input.
  default Set<String> getColumnsWithPendingTransformValueChanges() {
    return Set.of();
  }
}
