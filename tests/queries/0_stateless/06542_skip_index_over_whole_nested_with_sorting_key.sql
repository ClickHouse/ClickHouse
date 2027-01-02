-- The expressions of the skip indexes are analyzed apart from the sorting key.
-- `n` as a whole and `x.a` of a lambda argument are resolved only by the analyzer.

DROP TABLE IF EXISTS t_nested;
DROP TABLE IF EXISTS t_lambda;
DROP TABLE IF EXISTS t_mutation;

SELECT 'INSERT, index over a whole Nested';
CREATE TABLE t_nested (id UInt64, n Nested(a String, b String), INDEX i length(toString(n)) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, share_nested_offsets = 1;
INSERT INTO t_nested SELECT number, [repeat('a', number)], ['b'] FROM numbers(4);
SELECT id, n.a, n.b FROM t_nested WHERE length(toString(n)) = length(toString([('aa', 'b')])) SETTINGS force_data_skipping_indices = 'i';

SELECT 'INSERT, index over a tuple element of a lambda argument';
CREATE TABLE t_lambda (id UInt64, arr Array(Tuple(a UInt64, b String)), INDEX i arraySum(x -> x.a, arr) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_lambda SELECT number, [(number, 'b')] FROM numbers(4);
SELECT id, arr FROM t_lambda WHERE arraySum(x -> x.a, arr) = 2 SETTINGS force_data_skipping_indices = 'i';

SELECT 'mutation that rewrites the whole part';
CREATE TABLE t_mutation (id UInt64, n Nested(a String, b String), INDEX i length(toString(n)) TYPE minmax GRANULARITY 1)
ENGINE = ReplacingMergeTree ORDER BY id SETTINGS index_granularity = 1, share_nested_offsets = 1;
INSERT INTO t_mutation SELECT number, [repeat('a', number)], ['b'] FROM numbers(4) SETTINGS optimize_on_insert = 1;
ALTER TABLE t_mutation DELETE WHERE id = 0 SETTINGS mutations_sync = 2;
SELECT id, n.a, n.b FROM t_mutation WHERE length(toString(n)) = length(toString([('aa', 'b')])) SETTINGS force_data_skipping_indices = 'i';
SELECT count() FROM t_mutation;

DROP TABLE t_nested;
DROP TABLE t_lambda;
DROP TABLE t_mutation;
