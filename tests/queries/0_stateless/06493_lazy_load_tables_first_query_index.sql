-- Tags: no-replicated-database
-- https://github.com/ClickHouse/ClickHouse/issues/142874
-- The first query on a table of a database with `lazy_load_tables` must know the skipping indexes of the table:
-- `optimize_functions_to_subcolumns` must not rewrite an expression that an index uses.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, a Array(String), INDEX idx length(a) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1, ['a']);

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.t WHERE length(a) = 1
SETTINGS force_data_skipping_indices = 'idx', optimize_functions_to_subcolumns = 1, use_skip_indexes = 1;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
