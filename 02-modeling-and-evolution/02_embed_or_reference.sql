-- One order and its lines: separate rows, or one JSON document? 200,000 orders with 5 lines each.
\pset pager off
SET max_parallel_workers_per_gather = 0; SET jit = off;
DROP TABLE IF EXISTS order_doc, order_line, order_head, ship_doc, ship_event CASCADE;
CREATE TABLE order_head (id bigint PRIMARY KEY, customer_id int NOT NULL, ship_to text NOT NULL);
CREATE TABLE order_line (order_id bigint NOT NULL REFERENCES order_head, line_no int NOT NULL, product_id int NOT NULL,
                         qty int NOT NULL, price_paise bigint NOT NULL, PRIMARY KEY (order_id, line_no));
CREATE TABLE order_doc (id bigint PRIMARY KEY, body jsonb NOT NULL);
INSERT INTO order_head SELECT g, g % 50000, 'Flat ' || g % 900 || ', Pune' FROM generate_series(1, 200000) g;
INSERT INTO order_line SELECT g, l, (g * 7 + l * 13) % 5000, 1 + (g + l) % 3, 10000 + (g * l) % 90000 FROM generate_series(1, 200000) g, generate_series(1, 5) l;
INSERT INTO order_doc
SELECT h.id, jsonb_build_object('customer', h.customer_id, 'ship_to', h.ship_to, 'lines',
       jsonb_agg(jsonb_build_object('product', l.product_id, 'qty', l.qty, 'price', l.price_paise) ORDER BY l.line_no))
FROM order_head h JOIN order_line l ON l.order_id = h.id GROUP BY h.id;
CREATE INDEX order_line_product ON order_line (product_id);
CREATE INDEX order_doc_lines ON order_doc USING gin ((body -> 'lines') jsonb_path_ops);
VACUUM ANALYZE order_head; VACUUM ANALYZE order_line; VACUUM ANALYZE order_doc;
\timing on
\echo # whole order, rows
SELECT count(*) FROM order_head h JOIN order_line l ON l.order_id = h.id WHERE h.id = 77777;
SELECT count(*) FROM order_head h JOIN order_line l ON l.order_id = h.id WHERE h.id = 77778;
SELECT count(*) FROM order_head h JOIN order_line l ON l.order_id = h.id WHERE h.id = 77779;
\echo # whole order, document
SELECT jsonb_array_length(body -> 'lines') FROM order_doc WHERE id = 77777;
SELECT jsonb_array_length(body -> 'lines') FROM order_doc WHERE id = 77778;
SELECT jsonb_array_length(body -> 'lines') FROM order_doc WHERE id = 77779;
\echo # units sold per product, rows
SELECT count(*), sum(q) FROM (SELECT product_id, sum(qty) q FROM order_line GROUP BY 1) s;
SELECT count(*), sum(q) FROM (SELECT product_id, sum(qty) q FROM order_line GROUP BY 1) s;
SELECT count(*), sum(q) FROM (SELECT product_id, sum(qty) q FROM order_line GROUP BY 1) s;
\echo # units sold per product, documents
SELECT count(*), sum(q) FROM (SELECT (l ->> 'product')::int p, sum((l ->> 'qty')::int) q FROM order_doc, jsonb_array_elements(body -> 'lines') l GROUP BY 1) s;
SELECT count(*), sum(q) FROM (SELECT (l ->> 'product')::int p, sum((l ->> 'qty')::int) q FROM order_doc, jsonb_array_elements(body -> 'lines') l GROUP BY 1) s;
SELECT count(*), sum(q) FROM (SELECT (l ->> 'product')::int p, sum((l ->> 'qty')::int) q FROM order_doc, jsonb_array_elements(body -> 'lines') l GROUP BY 1) s;
\timing off
SELECT pg_size_pretty(pg_total_relation_size('order_head') + pg_total_relation_size('order_line')) AS rows_total, pg_size_pretty(pg_total_relation_size('order_doc')) AS documents_total;

-- The list that grows forever: 5,000 tracking events for one shipment.
CREATE TABLE ship_doc (id int PRIMARY KEY, events jsonb NOT NULL);
CREATE TABLE ship_event (shipment_id int, seq int, at timestamptz, place text, PRIMARY KEY (shipment_id, seq));
INSERT INTO ship_doc VALUES (1, '[]');
CREATE OR REPLACE PROCEDURE append_events(as_doc boolean) LANGUAGE plpgsql AS $$
DECLARE t timestamptz := clock_timestamp(); w pg_lsn := pg_current_wal_insert_lsn();
BEGIN
  FOR i IN 1..5000 LOOP
    IF as_doc THEN
      UPDATE ship_doc SET events = events || jsonb_build_object('seq', i, 'at', now(), 'place', md5(i::text)) WHERE id = 1;
    ELSE
      INSERT INTO ship_event VALUES (1, i, now(), md5(i::text));
    END IF;
    COMMIT;
    IF i IN (1000, 5000) THEN
      RAISE NOTICE '% after % events: % s, % written', CASE WHEN as_doc THEN 'document' ELSE 'rows' END, i,
        round(extract(epoch FROM clock_timestamp() - t), 1), pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_insert_lsn(), w));
    END IF;
  END LOOP;
END $$;
CALL append_events(false);
CALL append_events(true);
