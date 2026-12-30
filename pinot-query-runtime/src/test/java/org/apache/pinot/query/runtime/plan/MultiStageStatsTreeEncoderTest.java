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
package org.apache.pinot.query.runtime.plan;

import com.google.protobuf.ByteString;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.proto.Worker;
import org.apache.pinot.query.runtime.operator.AggregateOperator;
import org.apache.pinot.query.runtime.operator.BaseMailboxReceiveOperator;
import org.apache.pinot.query.runtime.operator.LeafOperator;
import org.apache.pinot.query.runtime.operator.MailboxSendOperator;
import org.apache.pinot.query.runtime.operator.MultiStageOperator;
import org.apache.pinot.query.runtime.operator.SortOperator;
import org.apache.pinot.query.runtime.operator.TransformOperator;
import org.apache.pinot.query.runtime.plan.pipeline.PipelineBreakerOperator;
import org.mockito.Mockito;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


/// Unit tests for [MultiStageStatsTreeEncoder].
///
/// The operator tree is built with mocked [MultiStageOperator] instances; only [MultiStageOperator#getChildOperators()]
/// is stubbed because that's the only method the encoder reads. Plan-node ids
/// are supplied via the `Function<MultiStageOperator, List<Integer>>` test entry point so we don't need to build
/// a full [OpChainExecutionContext].
public class MultiStageStatsTreeEncoderTest {

  /// Linear chain: MailboxReceive -> Sort -> MailboxSend (root). Verifies inorder ordering between operator tree and
  /// flat stats list, and that stat map bytes round-trip.
  @Test
  public void testLinearChainEncode()
      throws IOException {
    MultiStageOperator receive = mockOperator();
    MultiStageOperator sort = mockOperator(receive);
    MultiStageOperator send = mockOperator(sort);

    StatMap<BaseMailboxReceiveOperator.StatKey> receiveStat =
        new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
            .merge(BaseMailboxReceiveOperator.StatKey.EXECUTION_TIME_MS, 100)
            .merge(BaseMailboxReceiveOperator.StatKey.EMITTED_ROWS, 10);
    StatMap<SortOperator.StatKey> sortStat =
        new StatMap<>(SortOperator.StatKey.class)
            .merge(SortOperator.StatKey.EXECUTION_TIME_MS, 5)
            .merge(SortOperator.StatKey.EMITTED_ROWS, 8);
    StatMap<MailboxSendOperator.StatKey> sendStat =
        new StatMap<>(MailboxSendOperator.StatKey.class)
            .merge(MailboxSendOperator.StatKey.EXECUTION_TIME_MS, 3);

    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(2)
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE, receiveStat)
            .addLastOperator(MultiStageOperator.Type.SORT_OR_LIMIT, sortStat)
            .addLastOperator(MultiStageOperator.Type.MAILBOX_SEND, sendStat))
        .build();

    Map<MultiStageOperator, List<Integer>> idMap = new HashMap<>();
    idMap.put(receive, List.of(2));
    idMap.put(sort, List.of(1));
    idMap.put(send, List.of(0));

    Worker.MultiStageStatsTree tree = MultiStageStatsTreeEncoder.encode(send, stats, asResolver(idMap));

    assertThat(tree.getCurrentStageId()).isEqualTo(2);
    Worker.StageStatsNode rootNode = tree.getCurrentStage();
    assertThat(rootNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.MAILBOX_SEND.getId());
    assertThat(rootNode.getPlanNodeIdsList()).containsExactly(0);
    assertThat(rootNode.getChildrenCount()).isEqualTo(1);

    Worker.StageStatsNode sortNode = rootNode.getChildren(0);
    assertThat(sortNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.SORT_OR_LIMIT.getId());
    assertThat(sortNode.getPlanNodeIdsList()).containsExactly(1);
    assertThat(sortNode.getChildrenCount()).isEqualTo(1);

    Worker.StageStatsNode receiveNode = sortNode.getChildren(0);
    assertThat(receiveNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.MAILBOX_RECEIVE.getId());
    assertThat(receiveNode.getPlanNodeIdsList()).containsExactly(2);
    assertThat(receiveNode.getChildrenCount()).isEqualTo(0);

    StatMap<BaseMailboxReceiveOperator.StatKey> deserializedReceiveStat = deserialize(
        receiveNode.getStatMap(), BaseMailboxReceiveOperator.StatKey.class);
    assertThat(deserializedReceiveStat).isEqualTo(receiveStat);
  }

  /// N-ary set op (3 inputs). Verifies the encoder records all children regardless of arity, in left-to-right order,
  /// and that the flat stats list is consumed in inorder (leftmost-leaf-first).
  @Test
  public void testNaryEncode()
      throws IOException {
    MultiStageOperator left = mockOperator();
    MultiStageOperator mid = mockOperator();
    MultiStageOperator right = mockOperator();
    MultiStageOperator union = mockOperator(left, mid, right);

    StatMap<BaseMailboxReceiveOperator.StatKey> receiveStatLeft =
        new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
            .merge(BaseMailboxReceiveOperator.StatKey.EMITTED_ROWS, 1);
    StatMap<BaseMailboxReceiveOperator.StatKey> receiveStatMid =
        new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
            .merge(BaseMailboxReceiveOperator.StatKey.EMITTED_ROWS, 2);
    StatMap<BaseMailboxReceiveOperator.StatKey> receiveStatRight =
        new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
            .merge(BaseMailboxReceiveOperator.StatKey.EMITTED_ROWS, 3);
    StatMap<AggregateOperator.StatKey> unionStat =
        new StatMap<>(AggregateOperator.StatKey.class)
            .merge(AggregateOperator.StatKey.EMITTED_ROWS, 6);

    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(1)
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE, receiveStatLeft)
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE, receiveStatMid)
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE, receiveStatRight)
            .addLastOperator(MultiStageOperator.Type.AGGREGATE, unionStat))
        .build();

    Map<MultiStageOperator, List<Integer>> idMap = new HashMap<>();
    idMap.put(left, List.of(1));
    idMap.put(mid, List.of(2));
    idMap.put(right, List.of(3));
    idMap.put(union, List.of(0));

    Worker.MultiStageStatsTree tree = MultiStageStatsTreeEncoder.encode(union, stats, asResolver(idMap));

    Worker.StageStatsNode rootNode = tree.getCurrentStage();
    assertThat(rootNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.AGGREGATE.getId());
    assertThat(rootNode.getChildrenCount()).isEqualTo(3);
    assertThat(rootNode.getChildren(0).getPlanNodeIdsList()).containsExactly(1);
    assertThat(rootNode.getChildren(1).getPlanNodeIdsList()).containsExactly(2);
    assertThat(rootNode.getChildren(2).getPlanNodeIdsList()).containsExactly(3);

    StatMap<BaseMailboxReceiveOperator.StatKey> roundTripped = deserialize(
        rootNode.getChildren(1).getStatMap(), BaseMailboxReceiveOperator.StatKey.class);
    assertThat(roundTripped).isEqualTo(receiveStatMid);
  }

  /// One-to-many planNodeIds for a leaf operator: a single operator records multiple plan-node ids.
  @Test
  public void testLeafPlanNodeFanOut()
      throws IOException {
    MultiStageOperator leaf = mockOperator();

    StatMap<AggregateOperator.StatKey> leafStat = new StatMap<>(AggregateOperator.StatKey.class)
        .merge(AggregateOperator.StatKey.EMITTED_ROWS, 42);
    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(0)
        .customizeOpen(open -> open.addLastOperator(MultiStageOperator.Type.AGGREGATE, leafStat))
        .build();

    Map<MultiStageOperator, List<Integer>> idMap = new HashMap<>();
    idMap.put(leaf, Arrays.asList(10, 11, 12, 13));

    Worker.MultiStageStatsTree tree = MultiStageStatsTreeEncoder.encode(leaf, stats, asResolver(idMap));

    assertThat(tree.getCurrentStage().getPlanNodeIdsList()).containsExactly(10, 11, 12, 13);
  }

  /// Tree-vs-flat-list size mismatch: encoder must throw rather than emit a malformed tree.
  @Test(expectedExceptions = IllegalStateException.class)
  public void testTreeFlatListMismatchThrows()
      throws IOException {
    MultiStageOperator leaf = mockOperator();
    MultiStageOperator root = mockOperator(leaf);

    // Only one entry in the flat list, but tree has two operators.
    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(0)
        .customizeOpen(open -> open.addLastOperator(MultiStageOperator.Type.AGGREGATE,
            new StatMap<>(AggregateOperator.StatKey.class)))
        .build();

    MultiStageStatsTreeEncoder.encode(root, stats, op -> List.of());
  }

  /// Pipeline-breaker graft: a leaf opchain's live operator tree is `MAILBOX_SEND -> LEAF` (the pipeline breaker
  /// ran as a pre-stage sub-execution and is NOT a live child of the `LeafOperator`), but its folded flat stats
  /// are `[MAILBOX_RECEIVE, PIPELINE_BREAKER, LEAF, MAILBOX_SEND]`. Passing the pipeline-breaker root operator
  /// must graft it as the `LEAF`'s child so the encoded tree is
  /// `MAILBOX_SEND -> LEAF -> PIPELINE_BREAKER -> MAILBOX_RECEIVE` (matching the legacy mailbox shape), using the
  /// pipeline breaker's real operator arities.
  @Test
  public void testPipelineBreakerGraft()
      throws IOException {
    MultiStageOperator pbReceive = mockOperator();                                  // PB's MAILBOX_RECEIVE (no child)
    MultiStageOperator pbRoot = mockOperator(MultiStageOperator.Type.PIPELINE_BREAKER, pbReceive);
    MultiStageOperator leaf = mockOperator(MultiStageOperator.Type.LEAF);            // no live children
    MultiStageOperator send = mockOperator(leaf);                                   // MAILBOX_SEND -> LEAF

    StatMap<BaseMailboxReceiveOperator.StatKey> receiveStat =
        new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
            .merge(BaseMailboxReceiveOperator.StatKey.EMITTED_ROWS, 7);
    StatMap<PipelineBreakerOperator.StatKey> pbStat =
        new StatMap<>(PipelineBreakerOperator.StatKey.class)
            .merge(PipelineBreakerOperator.StatKey.EMITTED_ROWS, 7);
    StatMap<LeafOperator.StatKey> leafStat =
        new StatMap<>(LeafOperator.StatKey.class).merge(LeafOperator.StatKey.EMITTED_ROWS, 100);
    StatMap<MailboxSendOperator.StatKey> sendStat =
        new StatMap<>(MailboxSendOperator.StatKey.class).merge(MailboxSendOperator.StatKey.EXECUTION_TIME_MS, 3);

    // Flat stats are inorder (children before parents): the folded pipeline-breaker prefix precedes the LEAF entry.
    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(1)
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE, receiveStat)
            .addLastOperator(MultiStageOperator.Type.PIPELINE_BREAKER, pbStat)
            .addLastOperator(MultiStageOperator.Type.LEAF, leafStat)
            .addLastOperator(MultiStageOperator.Type.MAILBOX_SEND, sendStat))
        .build();

    Worker.MultiStageStatsTree tree = MultiStageStatsTreeEncoder.encode(send, stats, op -> List.of(), pbRoot);

    Worker.StageStatsNode sendNode = tree.getCurrentStage();
    assertThat(sendNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.MAILBOX_SEND.getId());
    assertThat(sendNode.getChildrenCount()).isEqualTo(1);

    Worker.StageStatsNode leafNode = sendNode.getChildren(0);
    assertThat(leafNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.LEAF.getId());
    assertThat(leafNode.getChildrenCount()).as("pipeline breaker must be grafted as the leaf's child").isEqualTo(1);

    Worker.StageStatsNode pbNode = leafNode.getChildren(0);
    assertThat(pbNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.PIPELINE_BREAKER.getId());
    assertThat(pbNode.getChildrenCount()).isEqualTo(1);

    Worker.StageStatsNode receiveNode = pbNode.getChildren(0);
    assertThat(receiveNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.MAILBOX_RECEIVE.getId());
    assertThat(receiveNode.getChildrenCount()).isEqualTo(0);

    // The grafted subtree's stat bytes round-trip from the folded flat list.
    assertThat(deserialize(receiveNode.getStatMap(), BaseMailboxReceiveOperator.StatKey.class)).isEqualTo(receiveStat);
  }

  /// Multiple build sides: the live pipeline breaker has TWO `MAILBOX_RECEIVE` children, but the fold collapses
  /// same-stage receives (`PipelineBreakerOperator.calculateUpstreamStats` -> `mergeUpstream`), so the
  /// leaf's folded flat stats keep only ONE receive entry. The graft must trim to the kept receive (1), not the live
  /// count (2); otherwise `treeSize(5) != flatSize(4)` throws and the whole leaf stage's stats are dropped.
  @Test
  public void testPipelineBreakerGraftTrimsCollapsedReceives()
      throws IOException {
    MultiStageOperator pbReceive1 = mockOperator();
    MultiStageOperator pbReceive2 = mockOperator();
    MultiStageOperator pbRoot =
        mockOperator(MultiStageOperator.Type.PIPELINE_BREAKER, pbReceive1, pbReceive2);  // TWO live receives
    MultiStageOperator leaf = mockOperator(MultiStageOperator.Type.LEAF);
    MultiStageOperator send = mockOperator(leaf);

    // The fold kept ONE receive entry (mergeUpstream collapsed the second same-stage receive).
    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(1)
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE,
                new StatMap<>(BaseMailboxReceiveOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.PIPELINE_BREAKER,
                new StatMap<>(PipelineBreakerOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.LEAF, new StatMap<>(LeafOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.MAILBOX_SEND, new StatMap<>(MailboxSendOperator.StatKey.class)))
        .build();

    Worker.MultiStageStatsTree tree = MultiStageStatsTreeEncoder.encode(send, stats, op -> List.of(), pbRoot);

    Worker.StageStatsNode leafNode = tree.getCurrentStage().getChildren(0);
    Worker.StageStatsNode pbNode = leafNode.getChildren(0);
    assertThat(pbNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.PIPELINE_BREAKER.getId());
    assertThat(pbNode.getChildrenCount()).as("graft must trim to the single receive the fold kept").isEqualTo(1);
    assertThat(pbNode.getChildren(0).getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.MAILBOX_RECEIVE.getId());
  }

  /// A pipeline-breaker child does not have to be a single `MAILBOX_RECEIVE` operator. A plugin opchain converter
  /// may build it as a subtree, for example a root operator over the receive. The fold then prepends the whole
  /// subtree of the first child, so the graft must walk that subtree instead of counting leading receive entries.
  /// Without this the encoder throws and the leaf stage's stats are dropped.
  @Test
  public void testPipelineBreakerGraftWithMultiOperatorChild()
      throws IOException {
    MultiStageOperator innerReceive = mockOperator();
    MultiStageOperator childRoot = mockOperator(innerReceive);                       // child subtree of 2 operators
    MultiStageOperator otherChildRoot = mockOperator(mockOperator());                // collapsed by the fold
    MultiStageOperator pbRoot =
        mockOperator(MultiStageOperator.Type.PIPELINE_BREAKER, childRoot, otherChildRoot);
    MultiStageOperator leaf = mockOperator(MultiStageOperator.Type.LEAF);
    MultiStageOperator send = mockOperator(leaf);

    StatMap<TransformOperator.StatKey> childRootStat =
        new StatMap<>(TransformOperator.StatKey.class).merge(TransformOperator.StatKey.EMITTED_ROWS, 7);
    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(1)
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE,
                new StatMap<>(BaseMailboxReceiveOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.TRANSFORM, childRootStat)
            .addLastOperator(MultiStageOperator.Type.PIPELINE_BREAKER,
                new StatMap<>(PipelineBreakerOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.LEAF, new StatMap<>(LeafOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.MAILBOX_SEND, new StatMap<>(MailboxSendOperator.StatKey.class)))
        .build();

    Worker.MultiStageStatsTree tree = MultiStageStatsTreeEncoder.encode(send, stats, op -> List.of(), pbRoot);

    Worker.StageStatsNode pbNode = tree.getCurrentStage().getChildren(0).getChildren(0);
    assertThat(pbNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.PIPELINE_BREAKER.getId());
    assertThat(pbNode.getChildrenCount()).as("graft must keep only the child the fold kept").isEqualTo(1);
    Worker.StageStatsNode childNode = pbNode.getChildren(0);
    assertThat(childNode.getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.TRANSFORM.getId());
    assertThat(deserialize(childNode.getStatMap(), TransformOperator.StatKey.class)).isEqualTo(childRootStat);
    assertThat(childNode.getChildrenCount()).isEqualTo(1);
    assertThat(childNode.getChildren(0).getOperatorTypeId()).isEqualTo(MultiStageOperator.Type.MAILBOX_RECEIVE.getId());
  }

  /// When the stage did not fold the pipeline breaker (e.g. `skip.pipeline.breaker.stats=true`), the leaf's flat
  /// stats are just `[LEAF, MAILBOX_SEND]` — no breaker prefix. Passing a non-null `pipelineBreakerRoot`
  /// anyway (i.e. the caller failed to gate on `isKeepPipelineBreakerStats()`) must fail loudly rather than
  /// silently mis-encode. This is why `QueryServer` nulls the stashed root when the fold is off.
  @Test
  public void testPipelineBreakerGraftThrowsWhenStageDidNotFold() {
    MultiStageOperator pbRoot =
        mockOperator(MultiStageOperator.Type.PIPELINE_BREAKER, mockOperator());
    MultiStageOperator leaf = mockOperator(MultiStageOperator.Type.LEAF);
    MultiStageOperator send = mockOperator(leaf);

    // No breaker prefix: the leaf did not fold it.
    MultiStageQueryStats stats = new MultiStageQueryStats.Builder(1)
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.LEAF, new StatMap<>(LeafOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.MAILBOX_SEND, new StatMap<>(MailboxSendOperator.StatKey.class)))
        .build();

    assertThatThrownBy(() -> MultiStageStatsTreeEncoder.encode(send, stats, op -> List.of(), pbRoot))
        .isInstanceOf(IllegalStateException.class);
  }

  // ---- helpers ----

  private static MultiStageOperator mockOperator(MultiStageOperator... children) {
    MultiStageOperator op = Mockito.mock(MultiStageOperator.class);
    Mockito.when(op.getChildOperators()).thenReturn(children.length == 0
        ? List.of()
        : Arrays.asList(children));
    return op;
  }

  /// As [#mockOperator] but also stubs [MultiStageOperator#getOperatorType()] (read by the graft logic).
  private static MultiStageOperator mockOperator(MultiStageOperator.Type type, MultiStageOperator... children) {
    MultiStageOperator op = mockOperator(children);
    Mockito.when(op.getOperatorType()).thenReturn(type);
    return op;
  }

  private static Function<MultiStageOperator, List<Integer>> asResolver(
      Map<MultiStageOperator, List<Integer>> idMap) {
    return op -> idMap.getOrDefault(op, List.of());
  }

  private static <K extends Enum<K> & StatMap.Key> StatMap<K> deserialize(ByteString bytes, Class<K> keyClass)
      throws IOException {
    try (DataInputStream input = new DataInputStream(bytes.newInput())) {
      return StatMap.deserialize(input, keyClass);
    }
  }
}
