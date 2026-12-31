-- One table with 6 million payments, and the same payments in 12 monthly partitions. What gets faster, what gets slower?
\pset pager off
\set QUIET on
DROP TABLE IF EXISTS pay_plain, pay_part, pay_many CASCADE;
CREATE TABLE pay_plain (id bigint NOT NULL, paid_at timestamptz NOT NULL, customer_id int NOT NULL, paise bigint NOT NULL,
                        PRIMARY KEY (id));
CREATE TABLE pay_part  (id bigint NOT NULL, paid_at timestamptz NOT NULL, customer_id int NOT NULL, paise bigint NOT NULL,
                        PRIMARY KEY (id, paid_at)) PARTITION BY RANGE (paid_at);
SET timezone = 'UTC';
SELECT format('CREATE TABLE pay_2026_%s PARTITION OF pay_part FOR VALUES FROM (%L) TO (%L)',
              to_char(m, 'MM'), m, m + interval '1 month')
FROM generate_series('2026-01-01'::timestamptz, '2026-12-01', '1 month') m \gexec

INSERT INTO pay_plain SELECT i, '2026-01-01'::timestamptz + (i * interval '1 year' / 6000001), 1 + (i * 7919) % 200000, 100 + i % 5000
FROM generate_series(1::bigint, 6000000) i;
INSERT INTO pay_part SELECT * FROM pay_plain;
CREATE INDEX plain_customer ON pay_plain (customer_id, paid_at);
CREATE INDEX plain_time     ON pay_plain (paid_at);
CREATE INDEX part_customer  ON pay_part  (customer_id, paid_at);
VACUUM ANALYZE pay_plain; VACUUM ANALYZE pay_part;
CHECKPOINT;
\echo '=== A. Total of one month'
\timing on
SELECT 'one table' AS a, sum(paise) FROM pay_plain WHERE paid_at >= '2026-06-01' AND paid_at < '2026-07-01' \g (format=unaligned tuples_only)
\g (format=unaligned tuples_only)
\g (format=unaligned tuples_only)
SELECT 'partitions' AS a, sum(paise) FROM pay_part WHERE paid_at >= '2026-06-01' AND paid_at < '2026-07-01' \g (format=unaligned tuples_only)
\g (format=unaligned tuples_only)
\g (format=unaligned tuples_only)
\timing off
\echo '=== B. One payment by id. The partitioned table does not know which month to look in'
CREATE OR REPLACE FUNCTION many(q text, n int) RETURNS numeric LANGUAGE plpgsql AS $$
DECLARE t timestamptz := clock_timestamp(); r record;
BEGIN
  FOR i IN 1..n LOOP EXECUTE q INTO r USING (i * 5987 % 6000000 + 1)::bigint; END LOOP;
  RETURN round((extract(epoch FROM clock_timestamp() - t) * 1000 / n)::numeric, 4);
END $$;
-- The first round only warms the cache. Look at the other three.
SELECT round_no, x.* FROM generate_series(0, 3) round_no, LATERAL (
SELECT many('SELECT * FROM pay_plain WHERE id = $1', 5000 + round_no * 0)                       AS one_table_ms,
       many('SELECT * FROM pay_part  WHERE id = $1', 5000 + round_no * 0)                       AS partitions_ms,
       many('SELECT * FROM pay_part  WHERE id = $1 AND paid_at >= ''2026-06-01'' AND paid_at < ''2026-07-01''', 5000 + round_no * 0) AS partitions_with_month_ms) x;
\echo '=== B2. The last 10 payments of one customer, the most common screen'
SELECT round_no, x.* FROM generate_series(0, 3) round_no, LATERAL (
SELECT many('SELECT max(paise) FROM (SELECT paise FROM pay_plain WHERE customer_id = $1 % 200000 + 1 ORDER BY paid_at DESC LIMIT 10) t', 2000 + round_no * 0) AS one_table_ms,
       many('SELECT max(paise) FROM (SELECT paise FROM pay_part  WHERE customer_id = $1 % 200000 + 1 ORDER BY paid_at DESC LIMIT 10) t', 2000 + round_no * 0) AS partitions_ms) x;
\echo '=== B3. Add 200,000 payments of December, three times each'
\timing on
INSERT INTO pay_plain SELECT 7000000 + i, '2026-12-15', i, 100 FROM generate_series(1, 200000) i;
INSERT INTO pay_part  SELECT 7000000 + i, '2026-12-15', i, 100 FROM generate_series(1, 200000) i;
INSERT INTO pay_plain SELECT 7300000 + i, '2026-12-16', i, 100 FROM generate_series(1, 200000) i;
INSERT INTO pay_part  SELECT 7300000 + i, '2026-12-16', i, 100 FROM generate_series(1, 200000) i;
INSERT INTO pay_plain SELECT 7600000 + i, '2026-12-17', i, 100 FROM generate_series(1, 200000) i;
INSERT INTO pay_part  SELECT 7600000 + i, '2026-12-17', i, 100 FROM generate_series(1, 200000) i;
\timing off
\echo '=== B4. The same month total when rows were NOT stored in time order'
CREATE TABLE pay_mixed AS SELECT * FROM pay_plain ORDER BY customer_id;
CREATE INDEX ON pay_mixed (paid_at);
VACUUM ANALYZE pay_mixed;
\timing on
SELECT sum(paise) FROM pay_mixed WHERE paid_at >= '2026-06-01' AND paid_at < '2026-07-01' \g (format=unaligned tuples_only)
\g (format=unaligned tuples_only)
\g (format=unaligned tuples_only)
\timing off
DROP TABLE pay_mixed;
\echo '=== C. A new row must be unique by itself: the rule the partitioned table cannot give'
DO $$ BEGIN
  ALTER TABLE pay_part ADD UNIQUE (id);
  RAISE EXCEPTION 'this should have been refused';
EXCEPTION WHEN feature_not_supported THEN RAISE NOTICE 'refused: %', SQLERRM; END $$;
\echo '=== D. Forget January'
SELECT pg_size_pretty(pg_total_relation_size('pay_plain')) AS table_size_before;
SELECT pg_current_wal_lsn() AS l0 \gset
\timing on
DELETE FROM pay_plain WHERE paid_at < '2026-02-01';
\timing off
SELECT pg_current_wal_lsn() AS l1 \gset
\timing on
VACUUM pay_plain;
\timing off
SELECT pg_size_pretty(:'l1'::pg_lsn - :'l0'::pg_lsn) AS log_written_by_delete, pg_size_pretty(pg_total_relation_size('pay_plain')) AS table_size_after_vacuum;
SELECT pg_current_wal_lsn() AS l2 \gset
\timing on
ALTER TABLE pay_part DETACH PARTITION pay_2026_01;
DROP TABLE pay_2026_01;
\timing off
SELECT pg_size_pretty(pg_current_wal_lsn() - :'l2'::pg_lsn) AS log_written_by_drop;
\echo '=== E. Too many partitions: 2,000 days, and a query without the date'
CREATE TABLE pay_many (id bigint, day date, paise bigint) PARTITION BY RANGE (day);
SELECT format('CREATE TABLE pay_many_%s PARTITION OF pay_many FOR VALUES FROM (%L) TO (%L)', i, '2021-01-01'::date + i, '2021-01-01'::date + i + 1)
FROM generate_series(0, 1999) i \gexec
SELECT count(*) FROM pay_many WHERE id = 1 \g /dev/null
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON) SELECT count(*) FROM pay_many WHERE id = 1 \g (format=unaligned tuples_only) | grep Time
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON) SELECT count(*) FROM pay_many WHERE id = 1 AND day = '2024-05-05' \g (format=unaligned tuples_only) | grep Time
DROP TABLE pay_plain, pay_part, pay_many CASCADE;
