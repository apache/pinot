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

import type { UserResponse } from 'Models';

export function getUserTableSelection({ tables, excludeTables }: Pick<UserResponse, 'tables' | 'excludeTables'>) {
  const excludedTables = (excludeTables ?? []).filter(name => name != null);
  const excluded = new Set(excludedTables);
  const isExcluded = (name: string) => excluded.has(name) || excluded.has(name.replace(/_(OFFLINE|REALTIME)$/, ''));
  const isVisible = (name: string | null): name is string => name != null && !isExcluded(name);
  const selectedTables = [...new Set((tables ?? []).filter(isVisible))];

  // The selector returns only visible names. Keep hidden entries and the original order on ordinary edits.
  function mergeSelection(next: string[], original: UserResponse['tables']) {
    if (next.includes('ALL')) {
      return ['ALL'];
    }
    const selected = new Set(next);
    const retained = (original ?? []).filter(name => !isVisible(name) || selected.has(name));
    const existing = new Set(retained);
    return [...retained, ...next.filter(name => isVisible(name) && !existing.has(name))];
  }

  return { selectedTables, excludedTables, isExcluded, mergeSelection };
}
