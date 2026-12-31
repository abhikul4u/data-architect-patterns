# 03: Replication and clustering

| File | What it is |
|---|---|
| `ReplicationLab.java` | Nine experiments on three real PostgreSQL servers. Prints the numbers used in the post, and fails if a rule does not hold. |
| `lab.sh` | Starts one primary and two standbys, and crashes, promotes and rejoins them on request. |
| `delay.pl` | A network cable of adjustable length between a standby and the primary. |

| Experiment | Question it answers |
|---|---|
| 1 | What does waiting for the copy add to one payment, at 0, 1 and 25 ms of round trip? |
| 2 | What happens when everybody pays the same wallet? |
| 3 | I just paid. Is my payment on the replica? |
| 4 | What does one long report do to everyone else reading that replica? |
| 5 | The primary crashes. How many confirmed payments are gone? |
| 5b | Any one of two standbys confirmed. Which one is safe to promote? |
| 6 | The old primary was not dead. What do the two sides believe? |
| 7 | A standby disappears. Who waits, and what fills the disk? |
| 8 | Two primaries edit the same wallet. Do they agree afterwards? |

`./run.sh 03` runs them all in about three minutes.

**Look for:** in experiment 6 the isolated primary gives no error. The driver returns normally, with a warning
that most applications never read.
