-- With share_nested_offsets = 0 the arrays `n.a`, `n.b` have independent sizes, also in an INSERT through a Buffer.

SET flatten_nested = 1;

CREATE TABLE t0 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
CREATE TABLE t0_buffer AS t0 ENGINE = Buffer(currentDatabase(), t0, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE t0_alias ENGINE = Alias('t0');
CREATE TABLE t0_alias_buffer AS t0 ENGINE = Buffer(currentDatabase(), t0_alias, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE src (k UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv TO t0_buffer AS SELECT k, [1, 2] AS `n.a` FROM src;

INSERT INTO t0_buffer VALUES (1, [1, 2], ['x']);
INSERT INTO t0_buffer SELECT 2, [1, 2], ['x'];
INSERT INTO t0_alias_buffer VALUES (3, [1, 2], ['x']);

-- An omitted array is empty: it does not take the size of the other one.
INSERT INTO t0_buffer (k, `n.a`) VALUES (4, [1, 2]);
INSERT INTO t0_buffer FORMAT JSONEachRow {"k": 5, "n.a": [1, 2]}

INSERT INTO src VALUES (6);

SELECT 'buffered';
SELECT * FROM t0_buffer ORDER BY k;
OPTIMIZE TABLE t0_buffer;
OPTIMIZE TABLE t0_alias_buffer;
SELECT 'written';
SELECT * FROM t0 ORDER BY k;

-- With shared offsets nothing changes.
CREATE TABLE t1 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
CREATE TABLE t1_buffer AS t1 ENGINE = Buffer(currentDatabase(), t1, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO t1_buffer VALUES (1, [1, 2], ['x']); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO t1_buffer (k, `n.a`) VALUES (2, [1, 2]);
SELECT 'shared';
SELECT * FROM t1_buffer ORDER BY k;

DROP TABLE mv;
DROP TABLE src;
DROP TABLE t0_buffer;
DROP TABLE t0_alias_buffer;
DROP TABLE t0_alias;
DROP TABLE t0;
DROP TABLE t1_buffer;
DROP TABLE t1;
