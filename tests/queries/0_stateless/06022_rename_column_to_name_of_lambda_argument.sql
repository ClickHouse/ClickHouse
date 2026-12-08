-- A column is renamed in the expressions of a table by name. Inside a lambda a name can be the argument of the lambda.
-- A rename that changes what a name inside a lambda refers to is refused: the expression would get another meaning.

SELECT 'TTL GROUP BY SET';
-- The assignments are idempotent: the rows of a group are aggregated again by every merge.
CREATE TABLE t_ttl (a UInt64, b UInt64, c UInt64, d Date) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(arraySum(arrayMap(x -> x + c, [1]))), c = max(c);
ALTER TABLE t_ttl RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_ttl RENAME COLUMN c TO y;
SELECT extract(create_table_query, 'SET .* = max\\(\\w+\\)') FROM system.tables WHERE database = currentDatabase() AND name = 't_ttl';
INSERT INTO t_ttl VALUES (1, 0, 10, '2000-01-01'), (1, 0, 20, '2000-01-01');
OPTIMIZE TABLE t_ttl FINAL;
SELECT a, b, y FROM t_ttl;

SELECT 'the TTL is replaced by the query that renames the column';
-- The column is not renamed in the old TTL, the old TTL is only compared with the new one.
CREATE TABLE t_ttl_replaced (a UInt64, b UInt64, c UInt64, d Date) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(arraySum(arrayMap(x -> x + c, [1]))), c = max(c);
ALTER TABLE t_ttl_replaced (MODIFY TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(c), c = max(c)), (RENAME COLUMN c TO x);
SELECT extract(create_table_query, 'SET .* = max\\(\\w+\\)') FROM system.tables WHERE database = currentDatabase() AND name = 't_ttl_replaced';
INSERT INTO t_ttl_replaced VALUES (1, 0, 10, '2000-01-01'), (1, 0, 20, '2000-01-01');
OPTIMIZE TABLE t_ttl_replaced FINAL;
SELECT a, b, x FROM t_ttl_replaced;

SELECT 'the default of a column';
CREATE TABLE t_default (a UInt64, c UInt64, b UInt64 DEFAULT arraySum(arrayMap(x -> x + c, [1]))) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_default RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_default RENAME COLUMN c TO y;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_default' AND name = 'b';
INSERT INTO t_default (a, y) VALUES (1, 10);
SELECT a, y, b FROM t_default;

SELECT 'a constraint';
CREATE TABLE t_constraint (a UInt64, c UInt64, CONSTRAINT k CHECK arraySum(arrayMap(x -> x + c, [1])) > 5) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_constraint RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_constraint RENAME COLUMN c TO y;
INSERT INTO t_constraint (a, y) VALUES (1, 10);
INSERT INTO t_constraint (a, y) VALUES (2, 1); -- { serverError VIOLATED_CONSTRAINT }
SELECT a, y FROM t_constraint;

SELECT 'an index';
CREATE TABLE t_index (a UInt64, c UInt64, INDEX i arraySum(arrayMap(x -> x + c, [1])) TYPE minmax) ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0;
ALTER TABLE t_index RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index RENAME COLUMN c TO y;
SELECT expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_index';

SELECT 'the lambda with the new name is inside another lambda';
CREATE TABLE t_inner (a UInt64, c UInt64, b Array(UInt64) DEFAULT arrayMap(z -> arraySum(arrayMap(x -> x + z + c, [1])), [a])) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_inner RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_inner RENAME COLUMN c TO z; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_inner RENAME COLUMN c TO y;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_inner' AND name = 'b';
INSERT INTO t_inner (a, y) VALUES (5, 10);
SELECT a, y, b FROM t_inner;

SELECT 'a lambda with the new name that does not use the column';
CREATE TABLE t_unused (a UInt64, c UInt64, b UInt64 DEFAULT arraySum(arrayMap(x -> x + 1, [a])) + c) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_unused RENAME COLUMN c TO x;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_unused' AND name = 'b';
INSERT INTO t_unused (a, x) VALUES (1, 10);
SELECT a, x, b FROM t_unused;

SELECT 'the old name is an argument of a lambda';
-- The argument is renamed together with the column, as it has always been: it stays the argument.
CREATE TABLE t_argument (a UInt64, c UInt64, b UInt64 DEFAULT arraySum(arrayMap(c -> c + 1, [a])) + c) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_argument RENAME COLUMN c TO y;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_argument' AND name = 'b';
INSERT INTO t_argument (a, y) VALUES (1, 10);
SELECT a, y, b FROM t_argument;

SELECT 'the old name is an argument of a lambda inside a lambda with the new name';
-- The argument of the inner lambda would get the name of the argument of the outer one, which the inner lambda uses.
CREATE TABLE t_nested (a UInt64, c UInt64, b Array(Array(UInt64)) DEFAULT arrayMap(x -> arrayMap(c -> c + x, [1]), [a])) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_nested RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_nested RENAME COLUMN c TO y;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_nested' AND name = 'b';
INSERT INTO t_nested (a, y) VALUES (5, 10);
SELECT a, y, b FROM t_nested;

SELECT 'a lambda with both names as arguments';
-- The two arguments would get the same name.
CREATE TABLE t_both (a UInt64, c UInt64, b Array(UInt64) DEFAULT arrayMap((x, c) -> x + c, [a], [a])) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_both RENAME COLUMN c TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_both RENAME COLUMN c TO y;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_both' AND name = 'b';
INSERT INTO t_both (a, y) VALUES (5, 10);
SELECT a, y, b FROM t_both;

DROP TABLE t_ttl;
DROP TABLE t_ttl_replaced;
DROP TABLE t_default;
DROP TABLE t_constraint;
DROP TABLE t_index;
DROP TABLE t_inner;
DROP TABLE t_unused;
DROP TABLE t_argument;
DROP TABLE t_nested;
DROP TABLE t_both;
