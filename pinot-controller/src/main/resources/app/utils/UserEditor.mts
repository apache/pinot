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

import lodash from 'lodash';
import type { UpdateUserRequest, UserResponse } from '../Models';

const PERMISSIONS = ['READ', 'CREATE', 'UPDATE', 'DELETE'];

export type EditableUser = UpdateUserRequest & Required<Pick<UserResponse, 'tables' | 'permissions'>>;

export function toEditableUser(user: UserResponse): EditableUser {
  return {
    component: user.component,
    role: user.role,
    username: user.username,
    usernameWithComponent: user.usernameWithComponent,
    tables: user.tables || ['ALL'],
    excludeTables: user.excludeTables,
    permissions: user.permissions || PERMISSIONS,
    fineGrainedPermissions: user.fineGrainedPermissions
  };
}

export function toUserUpdate(user: UpdateUserRequest): UpdateUserRequest {
  const update = lodash.cloneDeep(user);
  if (user.tables?.includes('ALL')) {
    delete update.tables;
  }
  return update;
}
