-- Tags: no-parallel-replicas

DROP TABLE IF EXISTS null_in;
CREATE TABLE null_in (dt DateTime, idx int, i Nullable(int), s Nullable(String)) ENGINE = MergeTree() PARTITION BY dt ORDER BY idx SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';

INSERT INTO null_in VALUES (1, 1, 1, '1') (2, 2, NULL, NULL) (3, 3, 3, '3') (4, 4, NULL, NULL) (5, 5, 5, '5');

SELECT count() == 2 FROM null_in WHERE i in (1, 3, NULL);
SELECT count() == 2 FROM null_in WHERE i in range(4);
SELECT count() == 2 FROM null_in WHERE s in ('1', '3', NULL);
SELECT count() == 2 FROM null_in WHERE i global in (1, 3, NULL);
SELECT count() == 2 FROM null_in WHERE i global in range(4);
SELECT count() == 2 FROM null_in WHERE s global in ('1', '3', NULL);

SELECT count() == 1 FROM null_in WHERE i not in (1, 3, NULL);
SELECT count() == 1 FROM null_in WHERE i not in range(4);
SELECT count() == 1 FROM null_in WHERE s not in ('1', '3', NULL);
SELECT count() == 1 FROM null_in WHERE i global not in (1, 3, NULL);
SELECT count() == 1 FROM null_in WHERE i global not in range(4);
SELECT count() == 1 FROM null_in WHERE s global not in ('1', '3', NULL);

SET transform_null_in = 1;

SELECT count() == 4 FROM null_in WHERE i in (1, 3, NULL);
SELECT count() == 2 FROM null_in WHERE i in range(4);
SELECT count() == 4 FROM null_in WHERE s in ('1', '3', NULL);
SELECT count() == 4 FROM null_in WHERE i global in (1, 3, NULL);
SELECT count() == 2 FROM null_in WHERE i global in range(4);
SELECT count() == 4 FROM null_in WHERE s global in ('1', '3', NULL);

SELECT count() == 1 FROM null_in WHERE i not in (1, 3, NULL);
SELECT count() == 3 FROM null_in WHERE i not in range(4);
SELECT count() == 1 FROM null_in WHERE s not in ('1', '3', NULL);
SELECT count() == 1 FROM null_in WHERE i global not in (1, 3, NULL);
SELECT count() == 3 FROM null_in WHERE i global not in range(4);
SELECT count() == 1 FROM null_in WHERE s global not in ('1', '3', NULL);

SELECT count() == 3 FROM null_in WHERE i not in (1, 3);
SELECT count() == 3 FROM null_in WHERE i not in range(4);
SELECT count() == 3 FROM null_in WHERE s not in ('1', '3');
SELECT count() == 3 FROM null_in WHERE i global not in (1, 3);
SELECT count() == 3 FROM null_in WHERE i global not in range(4);
SELECT count() == 3 FROM null_in WHERE s global not in ('1', '3');

DROP TABLE IF EXISTS test_set;
CREATE TABLE test_set (i Nullable(int)) ENGINE = Set();
INSERT INTO test_set VALUES (1), (NULL);

SET transform_null_in = 0;

SELECT count() == 1 FROM null_in WHERE i in test_set;
SELECT count() == 2 FROM null_in WHERE i not in test_set;
SELECT count() == 1 FROM null_in WHERE i global in test_set;
SELECT count() == 2 FROM null_in WHERE i global not in test_set;

SET transform_null_in = 1;

SELECT count() == 3 FROM null_in WHERE i in test_set;
SELECT count() == 2 FROM null_in WHERE i not in test_set;
SELECT count() == 3 FROM null_in WHERE i global in test_set;
SELECT count() == 2 FROM null_in WHERE i global not in test_set;

-- Create with transform_null_in
CREATE TABLE test_set2 (i Nullable(int)) ENGINE = Set();
INSERT INTO test_set2 VALUES (1), (NULL);

SET transform_null_in = 0;

SELECT count() == 1 FROM null_in WHERE i in test_set2;
SELECT count() == 2 FROM null_in WHERE i not in test_set2;
SELECT count() == 1 FROM null_in WHERE i global in test_set2;
SELECT count() == 2 FROM null_in WHERE i global not in test_set2;

SET transform_null_in = 1;

SELECT count() == 3 FROM null_in WHERE i in test_set2;
SELECT count() == 2 FROM null_in WHERE i not in test_set2;
SELECT count() == 3 FROM null_in WHERE i global in test_set2;
SELECT count() == 2 FROM null_in WHERE i global not in test_set2;

DROP TABLE IF EXISTS test_set;
DROP TABLE IF EXISTS null_in;
DROP TABLE test_set2;

-- A Set table with several key columns, one of them nullable
DROP TABLE IF EXISTS null_in_tuple;
DROP TABLE IF EXISTS test_set_tuple;
DROP TABLE IF EXISTS test_set_tuple_lc;
CREATE TABLE null_in_tuple (a Nullable(UInt32), b UInt32, s LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY b;
INSERT INTO null_in_tuple VALUES (NULL, 1, NULL), (2, 3, 'x'), (4, 5, 'y'), (NULL, 7, NULL);
CREATE TABLE test_set_tuple (a Nullable(UInt32), b UInt32) ENGINE = Set;
INSERT INTO test_set_tuple VALUES (NULL, 1), (2, 3);
CREATE TABLE test_set_tuple_lc (s LowCardinality(Nullable(String)), b UInt32) ENGINE = Set;
INSERT INTO test_set_tuple_lc VALUES (NULL, 1), ('x', 3);

SET transform_null_in = 0;

SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) IN test_set_tuple ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) IN (SELECT a, b FROM null_in_tuple WHERE b <= 3) ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) NOT IN test_set_tuple ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) GLOBAL NOT IN test_set_tuple ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (s, b) IN test_set_tuple_lc ORDER BY b);
SELECT (NULL, 1) IN test_set_tuple, (NULL, 1) NOT IN test_set_tuple, (CAST(NULL, 'Variant(UInt32, String)'), 1) IN test_set_tuple;
SELECT nullIn((NULL, 1), test_set_tuple), notNullIn((NULL, 1), test_set_tuple);

SET transform_null_in = 1;

SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) IN test_set_tuple ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) IN (SELECT a, b FROM null_in_tuple WHERE b <= 3) ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) NOT IN test_set_tuple ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (a, b) GLOBAL NOT IN test_set_tuple ORDER BY b);
SELECT groupArray(b) FROM (SELECT b FROM null_in_tuple WHERE (s, b) IN test_set_tuple_lc ORDER BY b);
SELECT (NULL, 1) IN test_set_tuple, (NULL, 1) NOT IN test_set_tuple, (CAST(NULL, 'Variant(UInt32, String)'), 1) IN test_set_tuple;

DROP TABLE null_in_tuple;
DROP TABLE test_set_tuple;
DROP TABLE test_set_tuple_lc;
