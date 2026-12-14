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

- `updatedAt` as the comparison column. The row with the largest value wins. On a tie, the later row wins.
- `deleted` as the delete column. An order whose latest row has `deleted = true` is hidden.
- `snapshot`, which saves the valid rows of each segment to disk, so a restart can load them instead of comparing
  every row again.
- `metadataTTL` of 1 day, which removes orders not updated for 1 day from the in-memory key map. Their rows stay
  visible.

An OFFLINE upsert table needs all segments of a partition on the same server, so the table uses replica-group
instance assignment, `segmentAssignmentConfigMap` and `strictReplicaGroup` routing.

The data covers 3 days, one segment per day:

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

To compare the latest rows with all rows:

```sql
select orderId, status, updatedAt from upsertOrders order by orderId
select count(*) from upsertOrders option(skipUpsert=true)
```

After each segment is added, the server saves the snapshot and removes the expired keys. In the server data directory,
each segment of `upsertOrders_OFFLINE` has a `validdocids.bitmap.snapshot` file, and the table directory has a
`ttl.watermark.partition.0` file with the largest `updatedAt` seen. After day 3, every order last updated before
day 2 at 03:00 is out of the TTL, and the server log shows `Deleted <n> primary keys based on metadataTTL`.
