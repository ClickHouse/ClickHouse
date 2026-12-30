DROP TABLE IF EXISTS t_sparse_cmp;

CREATE TABLE t_sparse_cmp (id UInt64, v UInt64)
ENGINE = MergeTree
ORDER BY id
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;

INSERT INTO t_sparse_cmp
SELECT number, if(number % 20 = 0, intDiv(number, 20) % 5 + 1, 0) FROM numbers(1000);

SELECT count() FROM t_sparse_cmp WHERE v = 3;
SELECT count() FROM t_sparse_cmp WHERE v = 999;
SELECT count() FROM t_sparse_cmp WHERE v != 0;
SELECT count() FROM t_sparse_cmp WHERE v = 0;
SELECT count() FROM t_sparse_cmp WHERE v != 3;
SELECT count() FROM t_sparse_cmp WHERE v != 999;

SELECT sum(v = 3), sum(v = 999), sum(v != 0), sum(v = 0), sum(v != 3), sum(v != 999) FROM t_sparse_cmp;

DROP TABLE t_sparse_cmp;
