-- What does it cost to change your mind about data?
-- Each change runs on a 5-million-row payments table. Run with: psql -f 01_cost_of_change.sql
\timing on
\pset pager off
DROP TABLE IF EXISTS payments;
CREATE TABLE payments (
    id          integer PRIMARY KEY,             -- the early decision: "2 billion ids is plenty"
    merchant_id integer     NOT NULL,
    paise       bigint      NOT NULL,
    created_at  timestamptz NOT NULL
);
INSERT INTO payments
SELECT g, g % 20000, 100 + g % 500000, timestamptz '2026-01-01' + g * interval '5 seconds'
FROM generate_series(1, 5000000) g;
VACUUM ANALYZE payments;
CHECKPOINT;
SELECT pg_size_pretty(pg_total_relation_size('payments')) AS size;
\echo === A. add a column with a constant default
SELECT pg_relation_filenode('payments') AS before;
ALTER TABLE payments ADD COLUMN channel text NOT NULL DEFAULT 'UPI';
SELECT pg_relation_filenode('payments') AS after;
\echo === B. add a rule, step 1: new rows only
ALTER TABLE payments ADD CONSTRAINT paise_positive CHECK (paise > 0) NOT VALID;
\echo === B. add a rule, step 2: check the old rows
ALTER TABLE payments VALIDATE CONSTRAINT paise_positive;
\echo === C. add an index without blocking writes
CREATE INDEX CONCURRENTLY payments_merchant ON payments (merchant_id, created_at);
CHECKPOINT;
\echo === D. change the key from integer to bigint
SELECT pg_relation_filenode('payments') AS before;
ALTER TABLE payments ALTER COLUMN id TYPE bigint;
SELECT pg_relation_filenode('payments') AS after;
