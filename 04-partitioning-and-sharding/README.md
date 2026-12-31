# 04: Partitioning and sharding

| File | Question it answers |
|---|---|
| `01_partition_a_table.sql` | One table or 12 monthly partitions, for 6 million payments: what gets faster, what gets slower, and what does "forget January" cost? |
| `ShardKeyChoice.java` | Is a shard key good? Judged on 5 million simulated payments, before any server exists. And how much data moves when a fifth server arrives? |
| `ShardingLab.java` | Four real, independent PostgreSQL servers: one question to one server or to all, moving a bucket while its customers pay, an outdated map, and a transfer that crashes halfway. |
| `servers.sh` | Starts and stops the four servers. Called by the lab. |

`./run.sh 04` runs everything in about two minutes.

**Look for:** `payOn` in `ShardingLab.java`. Every payment first asks the server "do you own this bucket?" and holds that answer
until it commits. Without this, a service with yesterday's map writes money into a copy nobody reads any more.
