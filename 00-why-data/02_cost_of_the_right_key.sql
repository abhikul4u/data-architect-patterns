-- What does the safe choice cost? The same 5 million payments with an integer key and with a bigint key.
\pset pager off
DROP TABLE IF EXISTS pay_int, pay_big;
CREATE TABLE pay_int (id integer PRIMARY KEY, merchant_id integer NOT NULL, paise bigint NOT NULL, created_at timestamptz NOT NULL);
CREATE TABLE pay_big (id bigint  PRIMARY KEY, merchant_id integer NOT NULL, paise bigint NOT NULL, created_at timestamptz NOT NULL);
INSERT INTO pay_int SELECT g, g % 20000, 100, now() FROM generate_series(1, 5000000) g;
INSERT INTO pay_big SELECT g, g % 20000, 100, now() FROM generate_series(1, 5000000) g;
VACUUM ANALYZE pay_int; VACUUM ANALYZE pay_big;
SELECT relname, pg_size_pretty(pg_relation_size(oid)) AS table_size, pg_size_pretty(pg_indexes_size(oid)) AS index_size,
       pg_total_relation_size(oid) / 5000000 AS bytes_per_payment
FROM pg_class WHERE relname IN ('pay_int', 'pay_big') ORDER BY 1 DESC;
DROP TABLE pay_int, pay_big;
