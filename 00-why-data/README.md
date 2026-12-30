# 00: Why data outlives code

| File | Question it answers |
|---|---|
| `01_cost_of_change.sql` | Which changes touch every row, and which only touch metadata? Creates the 5-million-row `payments` table. |
| `WhoWaits.java` | While the schema changes, how long does an innocent reader wait? Fails if a lock timeout does not protect the reader. |

Run the SQL first; the Java program uses its table. `./run.sh 00` does both in order.

**Look for:** the table's file number stays the same after adding a column, and changes after `integer` becomes `bigint`. A new file number means a full rewrite.
