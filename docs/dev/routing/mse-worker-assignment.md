---
title: MSE worker assignment
summary: >-
  How the multi-stage engine assigns workers to stages on the broker. The root stage runs on the broker. Leaf stages
  use the routing table, or the partition metadata when the scan has a partition hint. Intermediate stages run on the
  servers that host the scanned tables, or reuse the workers of a child stage.
modules: [pinot-query-planner, pinot-broker, pinot-core]
key_classes:
  - org.apache.pinot.query.routing.WorkerManager
  - org.apache.pinot.query.planner.physical.PinotDispatchPlanner
  - org.apache.pinot.query.planner.physical.DispatchablePlanVisitor
  - org.apache.pinot.query.planner.physical.DispatchablePlanMetadata
  - org.apache.pinot.query.planner.physical.MailboxAssignmentVisitor
  - org.apache.pinot.query.routing.QueryServerInstance
  - org.apache.pinot.calcite.rel.hint.PinotHintOptions
  - org.apache.pinot.calcite.rel.rules.PinotImplicitTableHintRule
  - org.apache.pinot.calcite.rel.rules.ReplicatedTableValidator
  - org.apache.pinot.core.routing.TablePartitionReplicatedServersInfo
related: [routing/index.md, routing/routing-table.md, glossary.md]
verified_at: 5b53f30d80
---

# MSE worker assignment

## TL;DR

- `PinotDispatchPlanner` calls `WorkerManager.assignWorkers` once for each query, after the plan is split into stages.
- The **root stage** (stage 0) always has one worker, on the broker that received the query.
- A **leaf stage** without a partition hint gets one worker for each server in the routing table of the table.
  This is the same routing table that SSE uses.
- A **leaf stage with a partition hint** gets one worker for each partition (or group of partitions).
  It picks servers from the partition metadata, and it does **not** use the instance selector.
- An **intermediate stage** reuses the workers of a child stage if the exchange is local.
  Otherwise it gets `stageParallelism` workers on **each server that hosts any segment of the scanned tables**.

This page describes the default planner path.
The physical optimizer (query option `usePhysicalOptimizer`) is in beta and uses other classes.
See [Physical optimizer](#physical-optimizer).

## Where it runs in the planner

```mermaid
sequenceDiagram
  participant H as MultiStageBrokerRequestHandler
  participant E as QueryEnvironment
  participant D as PinotDispatchPlanner
  participant V as DispatchablePlanVisitor
  participant W as WorkerManager
  participant M as MailboxAssignmentVisitor
  participant QD as QueryDispatcher
  H->>E: compile, planQuery(requestId)
  E->>D: createDispatchableSubPlan(subPlan)
  D->>V: collect per-stage metadata<br/>(tables, hints, singleton)
  D->>W: assignWorkers(rootFragment, context)
  D->>M: connect workers with mailboxes
  D-->>H: DispatchableSubPlan
  H->>QD: submitAndReduce
```

1. `MultiStageBrokerRequestHandler` compiles the query and plans it with the request id.
2. `PinotDispatchPlanner.createDispatchableSubPlan` runs `DispatchablePlanVisitor`.
   This visitor fills a `DispatchablePlanMetadata` for each stage: scanned tables, table hints, and the singleton flag.
3. `WorkerManager.assignWorkers` fills the worker map of each stage (`workerIdToServerInstanceMap`).
   For leaf stages it also fills the segments of each worker (`workerIdToSegmentsMap`).
4. `MailboxAssignmentVisitor` connects the workers of each stage to the workers of its parent stage.
5. `QueryDispatcher` sends each worker its part of the plan.

## The two passes of `assignWorkers`

```mermaid
flowchart TD
  A[assignWorkers] --> R[Stage 0: one worker on this broker]
  A --> P[assignPartitionClasses<br/>colocated groups agree on partition classes]
  A --> L[Pass 1: leaf stages<br/>post-order]
  A --> I[Pass 2: intermediate stages<br/>post-order]
  L --> L1{partition hint?}
  L1 -->|is_replicated| LR[replicated leaf:<br/>workers set later by the parent]
  L1 -->|partition_key| LP[partitioned leaf:<br/>TablePartitionReplicatedServersInfo]
  L1 -->|no| LN[non-partitioned leaf:<br/>RoutingManager.getRoutingTable]
  I --> I1{local exchange<br/>or pre-partitioned?}
  I1 -->|yes| IL[reuse child workers]
  I1 -->|no| I2{singleton?}
  I2 -->|yes| IS[one random candidate server]
  I2 -->|no| IC[stageParallelism workers<br/>on each candidate server]
```

`assignWorkers` does these steps:

1. It gives stage 0 one worker on the broker itself.
2. `assignPartitionClasses` runs before any assignment.
   Leaf stages that join on the same partitioning form a colocated group.
   The group agrees on the partition classes that get a worker, so that worker *k* means the same partition in every member.
3. The first pass assigns leaf stages. The second pass assigns intermediate stages.
   Intermediate stages need the leaf results to know the candidate servers.
   Two kinds of leaf stage are exceptions:
   - A lookup join stage takes the workers of its input stage. If the input is an intermediate stage, the second pass
     assigns the lookup join stage (`WorkerManager.isAssignedInLeafPass`).
   - A replicated leaf stage gets its workers from its parent stage, in the second pass.
4. Each pass visits the stages in post-order, children first.
   With spools, the plan is a DAG. Each pass visits a stage only once.

## Leaf stages

### Non-partitioned leaf

`assignWorkersToNonPartitionedLeafFragment` handles a scan without a partition hint.

1. It calls `RoutingManager.getRoutingTable` for each table type.
   If broker pruning is on (`useBrokerPruning`, default `true`), the request carries the filter of the leaf stage. Then the pruners can remove segments.
   If pruning fails, it uses an unfiltered request.
2. For a hybrid table, it gets the time boundary.
   If there is no time boundary, it drops the `OFFLINE` routing table.
3. It gives one worker to each server in the routing tables, with the segments of that server.
   It sorts the servers by instance id, so worker ids are deterministic.

This path uses the instance selector of the table, with the request id of the query.
All modes of [instance selection](routing-table.md#instance-selection) apply: round robin, fixed replica, adaptive.

### Partitioned leaf

A scan gets a partition hint in one of two ways:

- The query has the hint `/*+ tableOptions(partition_key='...', partition_function='...', partition_size='...') */`.
- `inferPartitionHint` is on. Then `PinotImplicitTableHintRule` reads the partition config of the table with
  `WorkerManager.inferTableOptions`, and adds the hint.

A hint without `partition_function` uses `Murmur`.

`assignWorkersToPartitionedLeafFragment` handles these scans:

1. It reads `TablePartitionReplicatedServersInfo` from the routing manager.
   For each partition, this gives the segments and the **fully replicated servers**: the servers that hold all segments of the partition.
2. It makes sure that the hint matches the table config (key, function, and number of partitions).
3. Broker pruning removes the partitions in which all segments are pruned.
   A colocated group decides this for all its members together when it drops or pads whole classes, or when the filter
   of one member excludes a class that another member keeps. Otherwise that member would drop a worker that the other
   one keeps, and their worker ids would stop standing for the same classes.
   A group whose members only feed a `UNION ALL` is the exception: a `UNION ALL` does not pair its inputs by worker
   id, so each member drops the classes that its own filter excludes. So is a group whose `UNION ALL` feeds a partial
   aggregate, whose results are merged after another exchange.
4. For each remaining partition, `pickEnabledServer` picks one fully replicated server.
   The index is `(requestId + partitionId) % numCandidates`, over the candidates sorted by name.
   Two scans of colocated tables pick the same server for the same partition.
5. If `partition_size` is smaller than the number of partitions, one worker gets many partitions.

### Replicated leaf

The hint `tableOptions(is_replicated='true')` marks a table that every server holds in full (for example, a dimension table).
The leaf stage gets no workers of its own.
The parent stage gives it the workers of a local exchange peer, of the stages that send it values (see below), or its
own workers.
If the parent is a leaf stage that the table filters (a dynamic broadcast semi-join), or has a single worker, it gives its own workers.
Each worker then scans the whole table locally.
When the leaf stage is the probe side of a dynamic broadcast semi-join that reads its values through a local exchange
from a stage with workers of its own, each worker keeps the rows that match the values of its own sender worker.
The workers then hold different rows.
So do the workers of a replicated leaf stage that reads its values that way from such a leaf stage.
If the parent or the local exchange peer runs on instances that cannot scan segments,
`getCandidateServersForReplicatedLeaf` returns other instances.
The leaf stage then keeps the workers of the peer, on those instances.
Without a peer, a leaf stage whose workers hold different rows takes the workers of the stages that send it the values,
and their partitioning.
Worker `k` of each of those stages then sends its values to worker `k` of the leaf stage,
in whatever order `getCandidateServersForReplicatedLeaf` returns the instances.
A replicated leaf stage that sends the values takes the workers of the stage it filters,
so the stages that send it values count as well.
The leaf stage takes these workers only when `getCandidateServersForReplicatedLeaf` returns more than one instance for
the parent, and the stages share one known partitioning: they agree on their partition function and partitions, or on
their servers when they have no partition function.
Otherwise it gets its workers as below.
On a single instance, it then has a single worker, which gets the values of every worker of those stages and scans the
table once.
A join reading through a local exchange gives each of its workers a leaf stage worker of its own,
unless the workers of the leaf stage hold different rows.
Otherwise the leaf stage gets one worker per returned instance.
The stage takes its workers from its parent, so it can have only one parent. `EquivalentStagesReplacer` never shares
it through a spool, and `WorkerManager` fails the query if the stage gets workers twice.

The rows can only go into a join over a `local` exchange.
`ReplicatedTableValidator` rejects every other use: when all the workers hold the same rows, it would repeat each row
once per worker.
It runs in a `QueryEnvironment` that has a worker manager, which is where the plan is dispatched.
A controller compiles a query without one, to read its table names, and does not run it.
A dynamic broadcast semi-join only takes `local` from a join hint that also names its strategy, so an `IN` subquery
over the table needs `joinOptions(join_strategy='dynamic_broadcast', right_distribution_type='local')`.
A `GROUP BY` or `DISTINCT` over the table runs in the leaf stage without an exchange, except over a hybrid table:
a worker queries its offline and realtime parts separately, so it cannot complete the groups alone.
A multi-value column cannot be a group key there. Use `ARRAY_TO_MV()`.
Each worker computes its groups alone, so an aggregate whose result does not only depend on the set of its input rows
can return a different value on each worker: a randomized sketch like `PERCENTILEKLL`, or one that depends on the order
of the rows like `ARRAY_AGG` or `ANY_VALUE`.
A join or filter on such a value can then lose a row or match it more than once, because each worker matches against
its own value.
An expression that each worker evaluates on its own, like `RAND()`, makes the rows differ from one worker to the next,
also among the arguments of an `UNNEST`. So does the `$hostName` column, which holds the name of the server.
The plan is rejected if such rows leave the stage.
`ReplicatedScan` knows what each leaf stage operator does to these rows. Add a new leaf stage operator there.

### Lookup join

A lookup join reads a dimension table in memory on the server.
The join stage takes the workers of its input stage.
If the input stage is a leaf stage, the first pass assigns the join stage.
If the input stage is an intermediate stage (for example, an aggregation below the join), the second pass assigns it.

### Logical tables

`assignWorkersToNonPartitionedLeafFragmentForLogicalTable` handles a scan of a logical table.
It gets a routing table for each physical table.
Then it gives one worker to each server, with the segments of all physical tables on that server.

## Intermediate stages

`assignWorkersToIntermediateFragment` uses the first rule that matches:

| Rule | Condition | Workers |
|---|---|---|
| No tables | The query scans no table (for example, `SELECT 1`) | One worker on a random routable server. |
| Singleton | The stage needs one worker | One worker on a random candidate server. |
| Pre-partitioned | All children come through pre-partitioned exchanges, and their worker ids stand for the same rows (see [Worker ids and determinism](#worker-ids-and-determinism)) | The workers of the first child. |
| Local exchange | The children with a local exchange all have the same number of workers, and it is not 0 | The workers of the first of them. |
| Default | Other cases | `stageParallelism` workers on each candidate server, sorted by instance id. |

A stage needs a single worker for:

- a final aggregation without `GROUP BY`;
- a window function without `PARTITION BY`;
- a final sort;
- a `FULL OUTER JOIN` without equality keys.

The **candidate servers** come from `getCandidateServers`:

- By default, the candidates are all servers that host any segment of a scanned table (`RoutingManager.getServingInstances`), minus the servers that are not routable.
  This includes all replicas, not only the servers that the leaf stages use.
- If `useLeafServerForIntermediateStage` is on, the candidates are the servers of the leaf stages of this query.

## Worker ids and determinism

Worker ids are significant.
In a direct exchange (a local exchange, or a pre-partitioned exchange), worker *k* of the sender stage sends to worker *k*
of the receiver stage.
With `partition_parallelism` greater than 1, sender worker *k* sends to a contiguous range of receiver workers, also
when they run on another server.
A local exchange is direct only into a stage whose local exchange inputs have worker ids that stand for the same rows,
or from a replicated leaf stage whose workers all hold the same rows into the stage that gave it its workers.
The worker ids of the inputs stand for the same rows when the inputs have the same number of workers and one known
partitioning, and, when their worker ids stand for servers, the same servers.
Into any other stage, each keyed local exchange shuffles its rows over all the workers of the stage by hash, except into
a `UNION ALL`, which pairs no rows.
The rows of such a stage follow no known partitioning: a local exchange into it either keeps its wiring or hashes its
rows on the keys of the stage, instead of keeping the partitioning that it asked for.
Nor do the rows of a stage that takes its own workers and reads an input through a `random` exchange, or through a
pre-partitioned exchange, which then shuffles its rows on the keys of the stage, not always those that its table is
partitioned on.
The worker ids of these stages stand for the same rows as those of no other stage.
A stage does not pair with one of them, also when it is its only local exchange input, and a pre-partitioned exchange
from one of them is not direct.
When one of them sends the values of a dynamic broadcast semi-join `local`, they go to every worker of the stage that
receives them.
A stage that scans a replicated table on more than one worker cannot take them that way, and the query fails: each of
its workers would keep the same rows.
A pre-partitioned `broadcast` exchange is not direct: it goes to every worker of the receiver stage.

The requirement is partition alignment: worker *k* must stand for the same partition class in both stages.
Before it uses a direct exchange, `MailboxAssignmentVisitor` checks that both stages agree on the partition classes.
Process locality is not a requirement:

- If the two workers are on the same server, they exchange the data in the process, with no network hop.
- If they are on different servers, the exchange sends the data over the network.
  This occurs, for example, when a rolling restart moves a partition of one table to another replica.

A leaf stage without partitions has one worker per server, so its worker ids stand for servers, not for partitions.
So do the worker ids of a stage that takes its workers from it, and those of a replicated leaf stage without a local
exchange peer, unless it takes the workers of the stages that send it the values: its worker ids then stand for what
theirs stand for, partitions or servers (see [Replicated leaf](#replicated-leaf)).
A dynamic broadcast semi-join can send its values `local` from or to such a stage, when the join hint asks for it.
Worker *k* then sends to worker *k* only if both stages have the same workers on the same servers.
For a replicated leaf stage that `getCandidateServersForReplicatedLeaf` moves to other instances, these are the servers
of the stage that it takes its workers from.
Broker pruning can remove different servers from the two stages. In that case, the values go to every worker.
A stage that scans a replicated table cannot take them that way: every worker would keep the same rows of the table,
and the plan counts on the values to leave each row on one worker. `MailboxAssignmentVisitor` fails such a query,
unless the stage has a single worker.
Use `right_distribution_type='broadcast'` for that join.

The code sorts the servers by instance id before it gives out worker ids, so that worker ids are deterministic.

| Decision | Source of the choice |
|---|---|
| Non-partitioned leaf servers | Instance selector (request id, or adaptive stats) |
| Partitioned leaf servers | `(requestId + partitionId) % numCandidates` |
| Singleton intermediate stage | `Random` |
| No-table stage | `Random` |
| Other intermediate stages | All candidate servers, sorted |

## Configs and query options

| Name | Kind | Default | Effect |
|---|---|---|---|
| `stageParallelism` | Query option | 1 | Workers on each candidate server for an intermediate stage. |
| `useLeafServerForIntermediateStage` | Query option, or broker config `pinot.broker.multistage.use.leaf.server.for.intermediate.stage` | `false` | Intermediate stages run only on the leaf servers of the query. |
| `inferPartitionHint` | Query option, or broker config `pinot.broker.multistage.infer.partition.hint` | `false` | Adds partition hints from the table config. |
| `useBrokerPruning` | Query option, or broker config `pinot.broker.multistage.logical.planner.use.broker.pruning` | `true` | Sends the leaf filter to the pruners. The broker config `pinot.broker.multistage.use.broker.pruning` sets the default for the physical optimizer only. |
| `pinot.broker.enable.partition.metadata.manager` | Broker config | `true` | Without it, partitioned leaf stages have no partition metadata. |
| `tableOptions` hint | Query hint | none | `partition_key`, `partition_function`, `partition_size`, `partition_parallelism`, `is_replicated`. |

## Physical optimizer

The physical optimizer (`usePhysicalOptimizer`) is a beta planner path.
It does not use `WorkerManager.assignWorkers`.
`LeafStageWorkerAssignmentRule` assigns leaf workers, and `WorkerExchangeAssignmentRule` assigns the other workers.
Lite mode (`useLiteMode`) and `runInBroker` exist only in this path.

## Invariants

- Stage 0 has exactly one worker, on the broker.
- The first pass assigns all leaf stages before any intermediate stage, except lookup join stages over an intermediate
  input and replicated leaf stages.
- In a colocated group, worker *k* means the same partition class in every member.
- A stage gets workers only once, also when the plan is a DAG.
- The rows of a replicated leaf stage only go into a join over a `local` exchange.

## Gotchas

- An intermediate stage runs on every server that hosts a replica of a scanned table, not only on the servers that the
  leaf stages use. With 3 replicas, it uses about 3 times more servers than the leaf stages.
  `useLeafServerForIntermediateStage` changes this.
- The partitioned leaf does not use the instance selector.
  Adaptive selection, `numReplicaGroupsToQuery`, `orderedPreferredPools`, and fixed replica do not apply to it.
- The partitioned leaf picks servers from the **enabled** server map, not the routable map.
  It can give a worker to a server that the failure detector excluded.
- Each leaf stage calls `getRoutingTable` on its own.
  With round robin, two scans of one table get the same servers, because they use the same request id.
  With adaptive selection, they can get different servers.
- The MSE does not support optional segments. A non-partitioned leaf drops the new segments that the instance selector marks as optional.
