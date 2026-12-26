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
package org.apache.pinot.broker.cursors;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Set;
import org.apache.pinot.common.response.CursorResponse;
import org.apache.pinot.spi.utils.JsonUtils;


public class JsonResponseSerde {
  /// Explicitly writes the internal permission scope that is omitted from client JSON.
  public void serializeCursorMetadata(CursorResponse response, OutputStream stream)
      throws IOException {
    ObjectNode metadata = (ObjectNode) JsonUtils.objectToJsonNode(response);
    Set<String> authorizedQueryTables = response.getAuthorizedQueryTables();
    if (authorizedQueryTables != null) {
      metadata.set("authorizedQueryTables", JsonUtils.objectToJsonNode(authorizedQueryTables));
    }
    Set<String> authorizedLogicalTables = response.getAuthorizedLogicalTables();
    if (authorizedLogicalTables != null) {
      metadata.set("authorizedLogicalTables", JsonUtils.objectToJsonNode(authorizedLogicalTables));
    }
    Set<String> authorizedPhysicalTables = response.getAuthorizedPhysicalTables();
    if (authorizedPhysicalTables != null) {
      metadata.set("authorizedPhysicalTables", JsonUtils.objectToJsonNode(authorizedPhysicalTables));
    }
    Set<String> authorizedLookupTables = response.getAuthorizedLookupTables();
    if (authorizedLookupTables != null) {
      metadata.set("authorizedLookupTables", JsonUtils.objectToJsonNode(authorizedLookupTables));
    }
    serialize(metadata, stream);
  }

  public void serialize(Object object, OutputStream stream)
      throws IOException {
    JsonUtils.objectToOutputStream(object, stream);
  }

  public <T> T deserialize(InputStream stream, Class<T> valueType)
      throws IOException {
    return JsonUtils.inputStreamToObject(stream, valueType);
  }
}
