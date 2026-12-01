-- Tests that CREATE TABLE of a ClusteredVectorMergeTree table creates the table or leaves nothing behind: limits on the result of the
-- query neither stop it before the table exists nor cut the training short, and when the hidden objects can not all be created (the limit on the number of tables
-- of the database), none of them is left.

SET allow_experimental_clustered_vector_merge_tree = 1;

CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);

SELECT 'Result limits';
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id
SETTINGS max_block_size = 1, max_result_rows = 1, max_result_bytes = 1, result_overflow_mode = 'break', limit = 1 FORMAT Null;
EXISTS TABLE tab;
INSERT INTO tab (id, vec) VALUES (1, [1, 1]);
SELECT count() FROM tab;

SELECT 'Limit on the number of tables';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS max_tables = 2;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id; -- { serverError TOO_MANY_TABLES }
SELECT name FROM system.tables WHERE database = {CLICKHOUSE_DATABASE_1:String} ORDER BY name;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
