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

import React, { useState } from 'react';
import {
  Checkbox,
  DialogContent,
  FormControl,
  FormHelperText,
  IconButton,
  Input, InputAdornment,
  InputLabel, ListItemText,
  makeStyles,
  MenuItem,
  Select,
} from '@material-ui/core';
import Visibility from "@material-ui/icons/Visibility";
import VisibilityOff from "@material-ui/icons/VisibilityOff";
import {cloneDeep} from "lodash";
import type { UpdateUserRequest, UserResponse } from 'Models';

type Props = {
  tableList: Array<{ name: string }>,
  setUserInfo: (user: UpdateUserRequest) => void,
  userProp: UpdateUserRequest
}

// Match the controller's raw and typed table names without rewriting the stored lists on a role edit.
export function getUserTableSelection({ tables, excludeTables }: UserResponse) {
  const excluded = new Set(excludeTables);
  const isExcluded = (name: string) => excluded.has(name) || excluded.has(name.replace(/_(OFFLINE|REALTIME)$/, ''));
  return { selectedTables: (tables ?? []).filter(name => !isExcluded(name)), isExcluded };
}

export default function UpdateUser({
  tableList,
  setUserInfo,
  userProp
}: Props) {

  const PERMISSIONS = ["READ", "CREATE", "UPDATE", "DELETE"];
  const [user, setUser] = useState(userProp);
  const { selectedTables, isExcluded } = getUserTableSelection(user);
  const [showPassword, setShowPassword] = useState(false);
  const handleClickShowPassword = () => {
    setShowPassword(!showPassword);
  };
  const handleMouseDownPassword = (event) => {
    event.preventDefault();
  };
  const changeHandler = (field, e)=>{
    let val = e.target.value;
    let userCopy = cloneDeep(user);
    switch (field) {
      case 'username':
        userCopy.username = val;
        break;
      case 'password':
        userCopy.password = val || undefined;
        break;
      case 'component':
        userCopy.component = val;
        break;
      case 'role':
        userCopy.role = val;
        break;
      case 'permissions':
        userCopy.permissions = val;
        break;
      case 'tables':
        userCopy.tables = val.includes('ALL') ? ['ALL'] : val.filter(name => !isExcluded(name));
        break;
    }
    setUser(userCopy);
    setUserInfo(userCopy);
  }

  const menuItemStyle = {
    fontSize: '16px',
  }

  const useStyles = makeStyles({
     text: {
       fontSize: '18px',
       color: 'rgba(0, 0, 0, 0.87)'
     },
     field: {
       marginRight: '10px',
       color: 'rgba(0, 0, 0, 0.57)'
     }
  });
  const classes = useStyles();

  return (
      <DialogContent style={{fontSize: '14px'}}>
        <div className={classes.text} style={{marginBottom: '10px'}}><span className={classes.field}>User Name:</span> {user.username}</div>
        <div className={classes.text}><span className={classes.field}>Component:</span> {user.component}</div>
        <InputLabel htmlFor="standard-adornment-password" style={{marginTop: '10px'}}>Password</InputLabel>
        <Input
            id="standard-adornment-password"
            type={showPassword ? 'text' : 'password'}
            autoComplete='new-password'
            value={user.password ?? ''}
            onChange={(e)=>changeHandler('password', e)}
            endAdornment={
              <InputAdornment position="end">
                <IconButton
                    aria-label="toggle password visibility"
                    onClick={handleClickShowPassword}
                    onMouseDown={handleMouseDownPassword}
                >
                  {showPassword ? <Visibility /> : <VisibilityOff />}
                </IconButton>
              </InputAdornment>
            }
        />
        <FormControl fullWidth style={{margin: '10px 0'}}>
          <InputLabel id="role">Role</InputLabel>
          <Select
              labelId="role"
              id="role"
              value={user.role}
              onChange={(e)=>changeHandler('role', e)}
          >
            <MenuItem value={'ADMIN'} style={menuItemStyle}>ADMIN</MenuItem>
            <MenuItem value={'USER'} style={menuItemStyle}>USER</MenuItem>
          </Select>
        </FormControl>
        <FormControl fullWidth style={{margin: '10px 0'}}>
          <InputLabel id="permission">Permissions</InputLabel>
          <Select
              autoWidth={true}
              labelId="permission"
              id="permission"
              value={user.permissions}
              label="Permissions"
              multiple={true}
              renderValue={(selected: Array<String>) => selected.join(', ')}
              onChange={(e)=>changeHandler('permissions', e)}
          >
            {PERMISSIONS.map((name) => (
                <MenuItem key={name} value={name} style={menuItemStyle}>
                  <Checkbox size="small" checked={user.permissions.indexOf(name) > -1} color="primary"/>
                  <span style={{fontSize: '16px'}}>{name}</span>
                </MenuItem>
            ))}
          </Select>
        </FormControl>
        <FormControl fullWidth style={{margin: '10px 0'}}>
          <InputLabel id="tables">Tables</InputLabel>
          <Select
              labelId="tables"
              id="tables"
              value={selectedTables}
              multiple={true}
              renderValue={(selected: Array<String>) => selected.join(', ')}
              onChange={(e)=>changeHandler('tables', e)}
          >
            {tableList.map(({name}) => {
              const excluded = isExcluded(name);
              const disabled = excluded || (name !== 'ALL' && selectedTables.includes('ALL'));
              return (
                <MenuItem key={name} value={name} style={menuItemStyle} disabled={disabled}>
                  <Checkbox checked={selectedTables.includes(name)} disabled={disabled} size="small" color="primary"/>
                  <ListItemText primary={excluded ? `${name} (excluded)` : name} style={{fontSize: '14px'}}/>
                </MenuItem>
              );
            })}
          </Select>
          {user.excludeTables?.length > 0 && (
            <FormHelperText>Excluded tables: {user.excludeTables.join(', ')}</FormHelperText>
          )}
        </FormControl>
      </DialogContent>
  );
}
