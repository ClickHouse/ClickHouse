-- Redefining an alias column drops the implicit min-max indices of the aliases over it, but a lambda parameter
-- with the same name, like `a` in `arrayMap(a -> a + 1, arr)`, is local to the lambda and does not reference it.

SET use_query_condition_cache = 0, use_statistics_for_part_pruning = 0, use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS t_lambda_alias;
CREATE TABLE t_lambda_alias
(
    x UInt64,
    arr Array(UInt64),
    a UInt64 ALIAS x + 1,
    c UInt64 ALIAS arraySum(arrayMap(a -> a + 1, arr)),
    d UInt64 ALIAS arraySum(arrayMap(y -> y + a, arr))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, auto_statistics_types = '', index_granularity = 1000;

INSERT INTO t_lambda_alias (x, arr) SELECT number, [number] FROM numbers(100000);

ALTER TABLE t_lambda_alias MODIFY COLUMN a UInt64 ALIAS x + 2;

-- `c` keeps its index, `d` really depends on `a` and loses it.
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_lambda_alias' ORDER BY name;

SELECT c FROM t_lambda_alias WHERE c = 43 SETTINGS force_data_skipping_indices = 'auto_minmax_index_c';
SELECT d FROM t_lambda_alias WHERE d = 44;

DROP TABLE t_lambda_alias;

-- `a.b` in `arrayMap(a -> a.b, arr)` is the field `b` of the lambda parameter `a`, not the column `a.b`.
DROP TABLE IF EXISTS t_lambda_dotted_alias;
CREATE TABLE t_lambda_dotted_alias
(
    x UInt64,
    arr Array(Tuple(b UInt64)),
    `a.b` UInt64 ALIAS x + 1,
    c UInt64 ALIAS arraySum(arrayMap(a -> a.b, arr)),
    d UInt64 ALIAS arraySum(arrayMap(y -> y.b + a.b, arr))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, auto_statistics_types = '', index_granularity = 1000;

INSERT INTO t_lambda_dotted_alias (x, arr) SELECT number, [tuple(number)] FROM numbers(100000);

ALTER TABLE t_lambda_dotted_alias MODIFY COLUMN `a.b` UInt64 ALIAS x + 2;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_lambda_dotted_alias' ORDER BY name;

SELECT c FROM t_lambda_dotted_alias WHERE c = 42 SETTINGS force_data_skipping_indices = 'auto_minmax_index_c';
SELECT d FROM t_lambda_dotted_alias WHERE d = 44;

DROP TABLE t_lambda_dotted_alias;

-- A quoted lambda parameter may contain a dot: `a.b` in ``arrayMap(`a.b` -> `a.b` + 1, arr)`` is the parameter, not the column `a.b`.
DROP TABLE IF EXISTS t_lambda_quoted_dotted_parameter;
CREATE TABLE t_lambda_quoted_dotted_parameter
(
    x UInt64,
    arr Array(UInt64),
    `a.b` UInt64 ALIAS x + 1,
    c UInt64 ALIAS arraySum(arrayMap(`a.b` -> `a.b` + 1, arr)),
    d UInt64 ALIAS arraySum(arrayMap(y -> y + `a.b`, arr))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, auto_statistics_types = '', index_granularity = 1000;

INSERT INTO t_lambda_quoted_dotted_parameter (x, arr) SELECT number, [number] FROM numbers(100000);

ALTER TABLE t_lambda_quoted_dotted_parameter MODIFY COLUMN `a.b` UInt64 ALIAS x + 1000000;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_lambda_quoted_dotted_parameter' ORDER BY name;

SELECT c FROM t_lambda_quoted_dotted_parameter WHERE c = 43 SETTINGS force_data_skipping_indices = 'auto_minmax_index_c';
SELECT d FROM t_lambda_quoted_dotted_parameter WHERE d = 1000044;

DROP TABLE t_lambda_quoted_dotted_parameter;

-- A quoted column `a.b` is a column of its own, not a subcolumn of `a`: redefining `a` keeps the index of `c`.
DROP TABLE IF EXISTS t_quoted_dotted_column;
CREATE TABLE t_quoted_dotted_column
(
    arr Array(UInt64),
    a UInt64 ALIAS arraySum(arr) + 1,
    `a.b` Array(UInt64) ALIAS arr,
    c UInt64 ALIAS arraySum(`a.b`) + 1
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, auto_statistics_types = '', index_granularity = 1000;

INSERT INTO t_quoted_dotted_column (arr) SELECT [number] FROM numbers(100000);

ALTER TABLE t_quoted_dotted_column MODIFY COLUMN a UInt64 ALIAS arraySum(arr) + 1000000;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_quoted_dotted_column' ORDER BY name;

SELECT c FROM t_quoted_dotted_column WHERE c = 43 SETTINGS force_data_skipping_indices = 'auto_minmax_index_c';

DROP TABLE t_quoted_dotted_column;

-- A subcolumn of the quoted column `a.b`, such as `` `a.b`.v ``, is not a subcolumn of `a`: redefining `a` keeps the index of `c`.
DROP TABLE IF EXISTS t_quoted_dotted_subcolumn;
CREATE TABLE t_quoted_dotted_subcolumn
(
    x UInt64,
    a UInt64 ALIAS x + 1,
    `a.b` Tuple(v UInt64),
    c UInt64 ALIAS `a.b`.v + 1
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, auto_statistics_types = '', index_granularity = 1000;

INSERT INTO t_quoted_dotted_subcolumn (x, `a.b`) SELECT number, tuple(number) FROM numbers(100000);

ALTER TABLE t_quoted_dotted_subcolumn MODIFY COLUMN a UInt64 ALIAS x + 2;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_quoted_dotted_subcolumn' ORDER BY name;

SELECT c FROM t_quoted_dotted_subcolumn WHERE c = 43 SETTINGS force_data_skipping_indices = 'auto_minmax_index_c';

DROP TABLE t_quoted_dotted_subcolumn;
