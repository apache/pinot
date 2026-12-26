/* eslint-disable no-nested-ternary */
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
import { toEditableUser, toUserUpdate } from '../app/utils/UserEditor.mts';

test('a password edit keeps table exclusions and fine-grained permissions', () => {
  const storedUser = {
    component: 'CONTROLLER',
    role: 'USER',
    username: 'sample-user',
    usernameWithComponent: 'sample-user_CONTROLLER',
    password: 'example-original',
    excludeTables: ['private_events_OFFLINE'],
    permissions: ['READ'],
    fineGrainedPermissions: ['other-controller-action']
  };

  const editedUser = toEditableUser(storedUser);
  assert.equal(Object.hasOwn(toUserUpdate(editedUser), 'password'), false);
  editedUser.password = 'example-updated';
  const body = JSON.parse(JSON.stringify(toUserUpdate(editedUser)));

  assert.deepEqual(body, { ...storedUser, password: 'example-updated' });
});
