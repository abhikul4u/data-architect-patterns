-- Hybrid partitioning on one server: the giant customer gets its own partition, split by month. Everyone else shares.
\pset pager off
\set QUIET on
SET client_min_messages = warning;
SET timezone = 'UTC';
DROP TABLE IF EXISTS visit_plain, visit CASCADE;
CREATE TABLE visit_plain (tenant int NOT NULL, visited_at timestamptz NOT NULL, id bigint NOT NULL, paise bigint NOT NULL,
                          PRIMARY KEY (tenant, visited_at, id));
CREATE TABLE visit (tenant int NOT NULL, visited_at timestamptz NOT NULL, id bigint NOT NULL, paise bigint NOT NULL,
                    PRIMARY KEY (tenant, visited_at, id)) PARTITION BY LIST (tenant);
CREATE TABLE visit_t1     PARTITION OF visit FOR VALUES IN (1) PARTITION BY RANGE (visited_at);
CREATE TABLE visit_others PARTITION OF visit DEFAULT           PARTITION BY RANGE (visited_at);
SELECT format('CREATE TABLE %s_%s PARTITION OF %s FOR VALUES FROM (%L) TO (%L)', t, to_char(m, 'MM'), t, m, m + interval '1 month')
FROM generate_series('2026-01-01'::timestamptz, '2026-12-01', '1 month') m, unnest(ARRAY['visit_t1', 'visit_others']) t \gexec

-- 3 million visits of 400 clinics. Clinic 1 has 30% of them.
INSERT INTO visit_plain SELECT CASE WHEN i % 10 < 3 THEN 1 ELSE 2 + (i * 7919) % 399 END,
       '2026-01-01'::timestamptz + (i * interval '1 year' / 3000001), i, 100 FROM generate_series(1::bigint, 3000000) i;
INSERT INTO visit SELECT * FROM visit_plain;
VACUUM ANALYZE visit_plain; VACUUM ANALYZE visit;
CHECKPOINT;

\echo '=== A. June of the giant, and June of a small clinic: which partitions are opened?'
EXPLAIN (COSTS OFF) SELECT sum(paise) FROM visit WHERE tenant = 1  AND visited_at >= '2026-06-01' AND visited_at < '2026-07-01';
EXPLAIN (COSTS OFF) SELECT sum(paise) FROM visit WHERE tenant = 77 AND visited_at >= '2026-06-01' AND visited_at < '2026-07-01';
\echo '=== B. June of the giant, three times each: one table, then partitions'
\timing on
SELECT sum(paise) FROM visit_plain WHERE tenant = 1 AND visited_at >= '2026-06-01' AND visited_at < '2026-07-01' \g /dev/null
\g /dev/null
\g /dev/null
SELECT sum(paise) FROM visit WHERE tenant = 1 AND visited_at >= '2026-06-01' AND visited_at < '2026-07-01' \g /dev/null
\g /dev/null
\g /dev/null
\timing off
\echo '=== C. The giant may keep data for a shorter time than the others: only its January leaves'
\timing on
ALTER TABLE visit_t1 DETACH PARTITION visit_t1_01;
\timing off
SELECT count(*) FILTER (WHERE tenant = 1) AS giant_january, count(*) FILTER (WHERE tenant <> 1) AS others_january
FROM visit WHERE visited_at < '2026-02-01';
\echo '=== D. The contract ends and the giant leaves: delete from one table, or detach'
\timing on
DELETE FROM visit_plain WHERE tenant = 1;
VACUUM visit_plain;
ALTER TABLE visit DETACH PARTITION visit_t1;
\timing off
DO $$ BEGIN
  IF (SELECT count(*) FROM visit) <> 2100000 OR EXISTS (SELECT FROM visit WHERE tenant = 1) THEN RAISE EXCEPTION 'only the giant may leave'; END IF;
END $$;
DROP TABLE visit_plain, visit, visit_t1, visit_t1_01 CASCADE;
