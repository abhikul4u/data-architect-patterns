# 04: Partitioning and sharding

| File | Question it answers |
|---|---|
| `01_partition_a_table.sql` | One table or 12 monthly partitions, for 6 million payments: what gets faster, what gets slower, and what does "forget January" cost? |
| `02_one_customer_in_its_own_partition.sql` | One customer has 30% of all rows. What does it get from its own partitions, split by month, while 399 others share? |
| `ShardKeyChoice.java` | Is a shard key good? Judged on 5 million simulated payments, before any server exists. How much data moves when a fifth server arrives? And what helps when one of 400 customers is a giant? |
| `ShardingLab.java` | Four real, independent PostgreSQL servers: one question to one server or to all, moving a bucket while its customers pay, an outdated map, a transfer that crashes halfway, and a giant customer who gets a bucket and then a server of its own. |
| `servers.sh` | Starts and stops the four servers. Called by the lab. |

`./run.sh 04` runs everything in about three minutes.

**Look for:** `owns` and `payOn` in `ShardingLab.java`. Every payment first asks the server "do you own this bucket?" and holds that answer
until it commits. Without this, a service with yesterday's map writes money into a copy nobody reads any more. The lock is an advisory lock
on purpose: part 1b shows how long a mover waits on a busy bucket with a row lock instead.
