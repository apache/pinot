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

import assert from 'node:assert/strict';
import test from 'node:test';
import { getUserTableSelection } from '../app/components/User/UserTableSelection.ts';

test('skip null and excluded names for display without changing the stored list', () => {
  const user = { tables: ['A', null, 'B_OFFLINE'], excludeTables: [null, 'B'] };
  const { selectedTables, excludedTables } = getUserTableSelection(user);
  assert.deepEqual(selectedTables, ['A']);
  assert.deepEqual(excludedTables, ['B']);
  assert.deepEqual(user.tables, ['A', null, 'B_OFFLINE']);
  assert.deepEqual(user.excludeTables, [null, 'B']);
});

test('show duplicate tables once and preserve them until unchecked', () => {
  const tables = ['A', 'A', 'B'];
  const { selectedTables, mergeSelection } = getUserTableSelection({ tables });
  assert.deepEqual(selectedTables, ['A', 'B']);
  assert.deepEqual(mergeSelection([...selectedTables, 'C'], tables), ['A', 'A', 'B', 'C']);
  assert.deepEqual(mergeSelection(selectedTables.slice(1), tables), ['B']);
});

test('ordinary table edits preserve hidden entries and restore the original list on a round trip', () => {
  const user = { tables: ['A', 'B', null], excludeTables: ['B'] };
  const { selectedTables, mergeSelection } = getUserTableSelection(user);
  const added = mergeSelection([...selectedTables, 'C'], user.tables);
  assert.deepEqual(added, ['A', 'B', null, 'C']);
  const edited = getUserTableSelection({ ...user, tables: added });
  assert.deepEqual(edited.mergeSelection(edited.selectedTables.filter(name => name !== 'C'), user.tables), user.tables);
  assert.deepEqual(mergeSelection(['A', 'ALL'], user.tables), ['ALL']);
});
