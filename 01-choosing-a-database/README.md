# 01: Choosing a database

| File | Question it answers |
|---|---|
| `01_shapes.sql` | How far does one PostgreSQL go for key-value, document, time-series, graph, search and vector questions, without and with the right index? |
| `02_recall.sql` | How many of the true nearest neighbors does the vector index find? |
| `03_cost_of_indexes.sql` | What does each index add to every write? |
| `RoundTrips.java` | What does chattiness cost? 100 reads in 100 trips versus one trip. |
| `CacheOrIndex.java` | Is a cache faster than an indexed lookup, and than a heavy report? |
| `TransferRace.java` | What happens when 200 withdrawals race for a wallet that can cover 100? Fails if the conditional update is ever wrong. |

`./run.sh 01` runs all of them, SQL first.

**Look for:** the time-series index is a few kilobytes, while the vector index is larger than its table. The faulty `readThenWrite` version is meant to go wrong, and how wrong it goes changes from run to run.
