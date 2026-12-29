-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

CREATE TABLE t (k Int64) ENGINE = File(Parquet);
INSERT INTO t VALUES (1);
CREATE VIEW v SQL SECURITY DEFINER AS SELECT k FROM t;

SELECT k FROM v
SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0, substrait_backend = 'substrait_unreachable_backend';
