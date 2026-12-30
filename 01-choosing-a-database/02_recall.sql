-- A vector index is approximate: how many of the true 10 nearest notes does it find? (100 questions)
\pset pager off
SET max_parallel_workers_per_gather = 0; SET jit = off;
DROP TABLE IF EXISTS truth;
SET enable_indexscan = off;                       -- exact answer: compare with every row
CREATE TABLE truth AS
SELECT q.id AS q, n.id FROM (SELECT id, meaning FROM notes WHERE id % 2000 = 7) q
CROSS JOIN LATERAL (SELECT id FROM notes ORDER BY meaning <=> q.meaning LIMIT 10) n;
SET enable_indexscan = on;
SET enable_seqscan = off;
\set recall 'SELECT count(*) AS questions_x_10, round(100.0 * count(t.id) / count(*), 1) AS recall_pct FROM (SELECT id, meaning FROM notes WHERE id % 2000 = 7) q CROSS JOIN LATERAL (SELECT id FROM notes ORDER BY meaning <=> q.meaning LIMIT 10) n LEFT JOIN truth t ON t.q = q.id AND t.id = n.id'
\timing on
\echo ef_search 40 (default)
SET hnsw.ef_search = 40;
:recall;
\echo ef_search 100
SET hnsw.ef_search = 100;
:recall;
\echo ef_search 400
SET hnsw.ef_search = 400;
:recall;
EXPLAIN (COSTS OFF) :recall;
