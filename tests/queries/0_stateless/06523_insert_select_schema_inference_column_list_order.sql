SET engine_file_truncate_on_insert = 1, schema_inference_use_cache_for_file = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_column_list_order.jsonl', JSONEachRow, 'c Int64, b Int64, a Int64') VALUES (3, 2, 1);

CREATE TABLE t (e Int64 EPHEMERAL, a Int64, b Int64, c Int64) ENGINE = Memory;

-- The list has another order than the table.
INSERT INTO t (c, b, a) SELECT * FROM (SELECT * FROM file(currentDatabase() || '_column_list_order.jsonl'));
SELECT a, b, c FROM t;
TRUNCATE TABLE t;

-- The list has the order of the table, but not all of its columns.
INSERT INTO t (a, c) SELECT * EXCEPT b FROM (SELECT * FROM file(currentDatabase() || '_column_list_order.jsonl'));
SELECT a, b, c FROM t;
TRUNCATE TABLE t;

-- The table's order is right for `b` and `c`, because the query replaces `a`. `e` is `EPHEMERAL`.
INSERT INTO t (e, b, c, a) SELECT 0, * EXCEPT a, 10 FROM (SELECT * FROM file(currentDatabase() || '_column_list_order.jsonl'));
SELECT a, b, c FROM t;

DROP TABLE t;
