<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->

# OFFLINE upsert

`upsertOrders` is an OFFLINE upsert table. Each order can have many rows, and a query returns only the latest row of
each order. The table uses:

- `updatedAt` as the comparison column. The row with the largest value wins. On a tie inside one segment, the later
  row in the segment wins. On a tie across segments, the segment pushed later wins.
- `deleted` as the delete column. An order whose latest row has `deleted = true` is hidden.
- `snapshot`, which saves the valid rows of each segment to disk. OFFLINE tables take snapshots only with
  apache/pinot#20391.
- `metadataTTL` of 7 days. With apache/pinot#20391, an order whose latest `updatedAt` is more than 7 days older than
  the largest `updatedAt` seen is removed from the in-memory key map. Its rows stay visible, and a later row for that
  order does not replace them, so the order then shows 2 rows. The data covers only 5 days, so no order expires, and
  the result does not depend on the order in which the segments load.

An OFFLINE upsert table needs all segments of a partition on the same server, so the table uses replica-group
instance assignment, `segmentAssignmentConfigMap` and `strictReplicaGroup` routing.

The data covers 5 days, one segment per day:

| Order | What it shows | Latest row |
|---|---|---|
| `o1` | Updated on each day | `DELIVERED` |
| `o2` | Updated later in the same segment | `SHIPPED` |
| `o3` | An older row after a newer one in the same segment | `PACKED` |
| `o4` | Deleted on day 2 | hidden |
| `o5` | An older row in a later segment | `PLACED` |
| `o6` | Updated on day 2 and day 3 | `SHIPPED` |
| `o7`, `o8` | Never updated | `PLACED` |
| `o9` | Added on day 3 | `PLACED` |
| `o10` | Deleted on day 3, then added again on day 5 | `PLACED` |
| `o11` | Updated, then deleted later in the same segment | hidden |
| `o12` | Shipped on day 4; a delete with an older `updatedAt` arrives on day 5 and loses | `SHIPPED` |
| `o13` | Deleted on day 4; an update with an older `updatedAt` arrives on day 5 and loses | hidden |
| `o14` | Added on day 4, updated on day 5 | `PACKED` |
| `o15` | Updated on 3 days, then deleted on day 5 | hidden |

To compare the latest rows with all rows:

```sql
select orderId, status, updatedAt from upsertOrders order by orderId
```

```sql
SET skipUpsert=true; select count(*) from upsertOrders
```

When the server takes upsert snapshots for OFFLINE tables (apache/pinot#20391), each segment of `upsertOrders_OFFLINE`
in the server data directory gets a `validdocids.bitmap.snapshot` file, and the table gets a
`ttl.watermark.partition.0` file that holds the largest `updatedAt` seen.
