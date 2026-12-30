# 00: Why data outlives code

| File | Question it answers |
|---|---|
| `01_cost_of_change.sql` | Which changes touch every row, and which only touch metadata? Creates the 5-million-row `payments` table. |
| `02_cost_of_the_right_key.sql` | What does the safe choice cost? The same payments stored with an `integer` and a `bigint` key. |
| `WhoWaits.java` | While the schema changes, how long does an innocent reader wait? Fails if a lock timeout does not protect the reader. |

Run `01` first; the Java program uses its table. `./run.sh 00` does both in order.

**Look for:** the table's file number stays the same after adding a column, and changes after `integer` becomes `bigint`. A new file number means a full rewrite.
