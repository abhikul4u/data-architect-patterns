-- bigint, random UUID (v4) or time-ordered UUID (v7)? 5 million payments each, inserted 100,000 at a time.
\pset pager off
DROP TABLE IF EXISTS key_result;
CREATE TABLE key_result (kind text, seconds numeric, wal numeric, index_bytes bigint, row_bytes numeric);
-- PostgreSQL 18 ships uuidv7(). This stand-in keeps the script working on 16 and 17:
-- 48 bits of milliseconds, 12 bits of sequence, then random bits.
CREATE OR REPLACE FUNCTION make_uuid_v7(ms bigint, seq int) RETURNS uuid LANGUAGE sql VOLATILE AS $$
  SELECT (lpad(to_hex(ms), 12, '0') || '7' || lpad(to_hex(seq), 3, '0') || '8' || substr(replace(gen_random_uuid()::text, '-', ''), 18, 15))::uuid
$$;
CREATE OR REPLACE PROCEDURE try_key(kind text, coltype text, expr text) LANGUAGE plpgsql AS $$
DECLARE t timestamptz; w pg_lsn; spent interval := '0'; wal numeric := 0;
BEGIN
  DROP TABLE IF EXISTS key_test;
  EXECUTE format('CREATE TABLE key_test (id %s PRIMARY KEY, merchant_id int NOT NULL, paise bigint NOT NULL)', coltype);
  FOR b IN 0..49 LOOP
    DROP TABLE IF EXISTS batch;                       -- make the ids first, so only the insert is timed
    EXECUTE format('CREATE TEMP TABLE batch AS SELECT %s AS id FROM generate_series(%s, %s) g', expr, b * 100000 + 1, (b + 1) * 100000);
    t := clock_timestamp(); w := pg_current_wal_insert_lsn();
    INSERT INTO key_test SELECT id, 7, 100 FROM batch;
    spent := spent + (clock_timestamp() - t); wal := wal + pg_wal_lsn_diff(pg_current_wal_insert_lsn(), w);
    COMMIT;
  END LOOP;
  INSERT INTO key_result SELECT kind, extract(epoch FROM spent), wal, pg_relation_size('key_test_pkey'), pg_relation_size('key_test') / 5e6;
  DROP TABLE key_test;
  COMMIT;
END $$;
CALL try_key('bigint', 'bigint', 'g::bigint');
CALL try_key('uuid v7 (time-ordered)', 'uuid', 'make_uuid_v7(1767225600000 + g / 1000, g % 1000)');
CALL try_key('uuid v4 (random)', 'uuid', 'gen_random_uuid()');
SELECT kind, round(seconds, 1) AS insert_seconds, pg_size_pretty(wal::bigint) AS log_written, pg_size_pretty(index_bytes) AS index_size, round(row_bytes) AS table_bytes_per_row FROM key_result;
