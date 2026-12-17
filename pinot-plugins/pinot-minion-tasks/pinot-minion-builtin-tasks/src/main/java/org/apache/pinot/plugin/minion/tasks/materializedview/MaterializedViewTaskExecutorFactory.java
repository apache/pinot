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
package org.apache.pinot.plugin.minion.tasks.materializedview;

import com.google.common.base.Preconditions;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.auth.NullAuthProvider;
import org.apache.pinot.common.config.GrpcConfig;
import org.apache.pinot.materializedview.executor.GrpcMaterializedViewQueryExecutor;
import org.apache.pinot.materializedview.executor.MaterializedViewQueryExecutor;
import org.apache.pinot.minion.MinionConf;
import org.apache.pinot.minion.MinionContext;
import org.apache.pinot.minion.executor.MinionTaskZkMetadataManager;
import org.apache.pinot.minion.executor.PinotTaskExecutor;
import org.apache.pinot.minion.executor.PinotTaskExecutorFactory;
import org.apache.pinot.spi.annotations.minion.TaskExecutorFactory;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Factory for creating [MaterializedViewTaskExecutor] instances.
///
/// Creates a long-lived [GrpcMaterializedViewQueryExecutor] lazily on the first
/// [#create()] call (not during [#init]) because the
/// [MinionContext#getHelixManager()] is only available after the minion
/// has connected to Helix, which happens after factory initialization.
/// The executor is then shared across all executor instances for connection
/// reuse and load balancing.
@TaskExecutorFactory
public class MaterializedViewTaskExecutorFactory implements PinotTaskExecutorFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(MaterializedViewTaskExecutorFactory.class);

  private MinionTaskZkMetadataManager _zkMetadataManager;
  private MinionConf _minionConf;
  private AuthProvider _publicationAuthProvider;
  private volatile MaterializedViewQueryExecutor _queryExecutor;

  @Override
  public void init(MinionTaskZkMetadataManager zkMetadataManager, MinionConf minionConf) {
    _zkMetadataManager = zkMetadataManager;
    _minionConf = minionConf;
    _publicationAuthProvider = AuthProviderUtils.extractAuthProvider(minionConf,
        MaterializedViewTaskExecutor.PUBLICATION_AUTH_NAMESPACE);
    if (_publicationAuthProvider instanceof NullAuthProvider) {
      LOGGER.warn("No materialized-view publisher credentials configured. For authenticated controllers, configure"
              + " {}.token or {}.provider.class on Minions and authorize the publisher on controllers."
              + " AllowAllAccessFactory permits publication without credentials.",
          MaterializedViewTaskExecutor.PUBLICATION_AUTH_NAMESPACE,
          MaterializedViewTaskExecutor.PUBLICATION_AUTH_NAMESPACE);
    }
  }

  @Override
  public String getTaskType() {
    return CommonConstants.MaterializedViewTask.TASK_TYPE;
  }

  @Override
  public PinotTaskExecutor create() {
    // Validated on every call rather than only on the first: without a MinionConf we would silently build a
    // plaintext gRPC client with default limits instead of the configured one, and without a metadata manager
    // we would hand a null straight to the executor.
    Preconditions.checkState(_zkMetadataManager != null,
        "MinionTaskZkMetadataManager is not set; init(zkMetadataManager, minionConf) must be called before create()");
    Preconditions.checkState(_minionConf != null,
        "MinionConf is not set; init(zkMetadataManager, minionConf) must be called before create()");
    if (_queryExecutor == null) {
      synchronized (this) {
        if (_queryExecutor == null) {
          // Build the gRPC client config from the minion's own configuration, scoped to the
          // MaterializedViewTask.MINION_BROKER_GRPC_CONFIG_PREFIX prefix.  This is how operators
          // enable TLS, raise the max inbound message size for large MV result sets, and tune keepalive.
          PinotConfiguration grpcClientConfig =
              _minionConf.subset(MaterializedViewTask.MINION_BROKER_GRPC_CONFIG_PREFIX);
          _queryExecutor = new GrpcMaterializedViewQueryExecutor(
              MinionContext.getInstance().getHelixManager(),
              new GrpcConfig(grpcClientConfig));
        }
      }
    }
    return new MaterializedViewTaskExecutor(_zkMetadataManager, _minionConf, _queryExecutor,
        _publicationAuthProvider);
  }
}
