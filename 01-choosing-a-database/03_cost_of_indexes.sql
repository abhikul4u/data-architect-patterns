-- Every index makes one question fast and every write slower. How much slower?
-- Adds 20,000 support notes to a table that already holds 200,000, with a growing set of indexes. Uses notes from 01_shapes.sql.
\pset pager off
\timing off
SET maintenance_work_mem = '512MB';
DROP TABLE IF EXISTS notes_cost, incoming, cost_result;
CREATE TABLE incoming AS SELECT id + 1000000 AS id, body, meaning FROM notes WHERE id % 10 = 3;
CREATE TABLE cost_result (step int, indexes text, run int, ms numeric, wal_bytes numeric);
CREATE OR REPLACE PROCEDURE measure(p_step int, p_name text) LANGUAGE plpgsql AS $$
DECLARE t timestamptz; w pg_lsn;
BEGIN
    FOR r IN 1..3 LOOP
        w := pg_current_wal_insert_lsn(); t := clock_timestamp();
        INSERT INTO notes_cost SELECT id + r * 1000000, body, meaning FROM incoming;
        COMMIT;
        INSERT INTO cost_result VALUES (p_step, p_name, r, extract(epoch FROM clock_timestamp() - t) * 1000,
                                        pg_wal_lsn_diff(pg_current_wal_insert_lsn(), w));
        DELETE FROM notes_cost WHERE id > 1000000;
        COMMIT;
    END LOOP;
END $$;
CREATE TABLE notes_cost AS SELECT * FROM notes;
CALL measure(1, 'none');
ALTER TABLE notes_cost ADD PRIMARY KEY (id);
CALL measure(2, '+ primary key');
CREATE INDEX notes_cost_words ON notes_cost USING gin (to_tsvector('english', body));
CALL measure(3, '+ search (GIN)');
CREATE INDEX notes_cost_meaning ON notes_cost USING hnsw (meaning vector_cosine_ops);
CALL measure(4, '+ vector (HNSW)');
SELECT indexes, round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric) AS median_ms, round(min(ms)) AS min, round(max(ms)) AS max,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) / 20000)::numeric, 3) AS ms_per_note, pg_size_pretty(percentile_cont(0.5) WITHIN GROUP (ORDER BY wal_bytes)::bigint) AS log_written
FROM cost_result GROUP BY step, indexes ORDER BY step;
