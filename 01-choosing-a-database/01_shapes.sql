-- One PostgreSQL, eight ways of asking. Each query runs without and then with the index its shape needs.
\pset pager off
SET max_parallel_workers_per_gather = 0;   -- one worker, so the comparison is about the index
SET jit = off;
SET maintenance_work_mem = '512MB';
CREATE EXTENSION IF NOT EXISTS vector;
DROP TABLE IF EXISTS sessions, catalog, readings, referrals, notes CASCADE;

-- key-value: one session by its key
CREATE TABLE sessions AS
SELECT md5(g::text) AS token, jsonb_build_object('user', g) AS body FROM generate_series(1, 1000000) g;
-- document: products whose attributes differ by category
CREATE TABLE catalog AS
SELECT g AS id, CASE WHEN g % 2 = 0
    THEN jsonb_build_object('type','saree','fabric',(ARRAY['silk','cotton','linen'])[1+g%3],'length_m',5.5,'shade',g%5000)
    ELSE jsonb_build_object('type','phone','ram_gb',(ARRAY[4,6,8,12])[1+g%4],'os','android','shade',g%5000) END AS attrs
FROM generate_series(1, 500000) g;
-- time-series: device readings, appended in time order
CREATE TABLE readings AS
SELECT timestamptz '2026-01-01' + g * interval '1 second' AS at, g % 500 AS device, 20 + g % 15 AS temp
FROM generate_series(1, 5000000) g;
-- graph: who referred whom, a tree with ten referrals each
CREATE TABLE referrals AS SELECT g AS member, g / 10 AS referred_by FROM generate_series(1, 1000000) g;
-- search and vector: support notes with words and a small embedding (200 topics plus noise)
SELECT setseed(0.42) \g /dev/null
CREATE TABLE notes AS
SELECT g AS id,
       (ARRAY['refund','settlement','login','invoice','webhook'])[1+g%5] || ' ' ||
       (ARRAY['delayed','failed','duplicated','missing'])[1+g%4] || ' for merchant m' || (g % 20000) AS body,
       ARRAY(SELECT (sin((g % 200) * i * 1.3) + 0.6 * (random() + g * 0 - 0.5))::real FROM generate_series(1, 64) i)::vector(64) AS meaning
FROM generate_series(1, 200000) g;
VACUUM ANALYZE sessions; VACUUM ANALYZE catalog; VACUUM ANALYZE readings; VACUUM ANALYZE referrals; VACUUM ANALYZE notes;

\set q_kv     'SELECT body FROM sessions WHERE token = md5(\'777777\')'
\set q_doc    'SELECT count(*) FROM catalog WHERE attrs @> \'{"type":"saree","fabric":"silk","shade":42}\''
\set q_time   'SELECT avg(temp) FROM readings WHERE at >= \'2026-02-01\' AND at < \'2026-02-01 01:00\''
\set q_graph  'WITH RECURSIVE t AS (SELECT member FROM referrals WHERE referred_by = 77 UNION ALL SELECT r.member FROM referrals r JOIN t ON r.referred_by = t.member) SELECT count(*) FROM t'
\set q_search 'SELECT count(*) FROM notes WHERE to_tsvector(\'english\', body) @@ to_tsquery(\'english\', \'refund & delay & m1960\')'
\set q_vector 'SELECT id FROM notes ORDER BY meaning <=> (SELECT meaning FROM notes WHERE id = 4242) LIMIT 5'

\timing on
\echo ### before
\echo kv
:q_kv; :q_kv; :q_kv;
\echo doc
:q_doc; :q_doc; :q_doc;
\echo time
:q_time; :q_time; :q_time;
\echo graph
:q_graph; :q_graph; :q_graph;
\echo search
:q_search; :q_search; :q_search;
\echo vector
:q_vector; :q_vector; :q_vector;
\timing off
CREATE INDEX sessions_token ON sessions (token);
CREATE INDEX catalog_attrs ON catalog USING gin (attrs jsonb_path_ops);
CREATE INDEX readings_at ON readings USING brin (at);
CREATE INDEX referrals_by ON referrals (referred_by);
CREATE INDEX notes_words ON notes USING gin (to_tsvector('english', body));
ALTER TABLE notes ADD PRIMARY KEY (id);
CREATE INDEX notes_meaning ON notes USING hnsw (meaning vector_cosine_ops);
ANALYZE;
\timing on
\echo ### after
\echo kv
:q_kv; :q_kv; :q_kv;
\echo doc
:q_doc; :q_doc; :q_doc;
\echo time
:q_time; :q_time; :q_time;
\echo graph
:q_graph; :q_graph; :q_graph;
\echo search
:q_search; :q_search; :q_search;
\echo vector
:q_vector; :q_vector; :q_vector;
\timing off
\echo ### plans
EXPLAIN (COSTS OFF) :q_kv;
EXPLAIN (COSTS OFF) :q_doc;
EXPLAIN (COSTS OFF) :q_time;
EXPLAIN (COSTS OFF) :q_graph;
EXPLAIN (COSTS OFF) :q_search;
EXPLAIN (COSTS OFF) :q_vector;
SELECT relname, pg_size_pretty(pg_relation_size(oid)) FROM pg_class
WHERE relname IN ('sessions','catalog','readings','referrals','notes','sessions_token','catalog_attrs','readings_at','referrals_by','notes_words','notes_meaning') ORDER BY 1;
