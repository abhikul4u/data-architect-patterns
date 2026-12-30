# 02: Data modeling and schema evolution

| File | Question it answers |
|---|---|
| `01_key_choice.sql` | What do `bigint`, time-ordered UUID and random UUID keys cost on 5 million inserts? |
| `02_embed_or_reference.sql` | One JSON document or separate rows? For reading, for reporting, and for a list that keeps growing. |
| `ZeroDowntimeMigration.java` | Can a 5-million-row key change type while customers read and pay? Fails if a payment is lost, a customer sees an error, or anyone waits longer than a second. |
| `MigrationTraps.java` | What still breaks after the switch? A dropped id counter, and connections that remember the old shape. |

`./run.sh 02` runs all four.

**Look for:** the new column and its trigger are created in one transaction. Split them, and a payment written in between never gets its new key.
