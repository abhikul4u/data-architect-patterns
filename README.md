# The Data Architect's Design Pattern Book: code

Runnable experiments behind the series on [Architect's Notebook](https://architect-abhikul.blogspot.com/) by Abhijit Kulkarni.
Every number in a post comes from a script here. Only posts with something to run have a folder.

| Folder | Post | What it shows |
|---|---|---|
| [00-why-data](00-why-data) | Data Architecture: Why Data Outlives Code | What schema changes cost, and who waits |
| [01-choosing-a-database](01-choosing-a-database) | Choosing a Database | The lost-update race, six data shapes in one PostgreSQL, vector recall, index and cache costs |
| [02-modeling-and-evolution](02-modeling-and-evolution) | Data Modeling and Schema Evolution | Key choice, embed or reference, a key change with no visible downtime |
| [03-replication-and-clustering](03-replication-and-clustering) | Replication and Clustering | What a copy costs, stale reads, failover that loses payments, split brain, two primaries |
| [04-partitioning-and-sharding](04-partitioning-and-sharding) | Partitioning and Sharding | What partitions speed up and slow down, judging a shard key, moving customers between servers while they pay, a transfer that crashes halfway |

## Run it

You need Docker and Java 21.

```bash
docker compose up -d --wait
./run.sh 00
./run.sh 01
./run.sh 02
./run.sh 03
./run.sh 04
```

The scripts drop and recreate their own tables, so point them only at this throwaway database.
To try another PostgreSQL version: `PG_TAG=pg18 docker compose up -d --wait`.

## About the numbers

Times in the posts were measured on PostgreSQL 16.16 with 2 CPU cores and 7 GB of memory. Yours will differ.
Compare the rows with each other, not with ours. The automated check confirms that the scripts work and the rules hold; it does not judge speed.

All data is generated. No client data, names or figures. Licensed under [Apache 2.0](LICENSE).
