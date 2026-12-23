-- A column renamed because it is named like an action of the TTL must not take the generated
-- name of another column, otherwise the two inputs are merged and the TTL computes another value.
DROP TABLE IF EXISTS t_ttl_collision;
CREATE TABLE t_ttl_collision
(
    a Int64,
    `modulo(a, 2_UInt8)` Int64,
    __analyze_expression_column_0 Int64,
    d DateTime
)
ENGINE = MergeTree ORDER BY a
TTL d + toIntervalDay(`modulo(a, 2_UInt8)` + __analyze_expression_column_0 + a % 2);
INSERT INTO t_ttl_collision VALUES (1, 0, 1, now() - INTERVAL 1 DAY);
OPTIMIZE TABLE t_ttl_collision FINAL;
SELECT count() FROM t_ttl_collision;
DROP TABLE t_ttl_collision;

-- An `if` with a constant condition of type `Int8` is folded to its branch, as it always was, so such
-- tables keep loading.
DROP TABLE IF EXISTS t_dist_const_if;
CREATE TABLE t_dist_const_if (a UInt64, b UInt64)
ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'missing', if(toInt8(1), a, b));
DETACH TABLE t_dist_const_if;
ATTACH TABLE t_dist_const_if;
SELECT engine_full LIKE '%if(toInt8(1), a, b)%' FROM system.tables WHERE database = currentDatabase() AND name = 't_dist_const_if';
DROP TABLE t_dist_const_if;

SET enable_full_text_index = 1;
DROP TABLE IF EXISTS t_text_const_if;
CREATE TABLE t_text_const_if
(
    a UInt64,
    s String,
    INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, postprocessor = if(toInt8(1), lower(s), upper(s)))
)
ENGINE = MergeTree ORDER BY a;
INSERT INTO t_text_const_if VALUES (1, 'Hello');
DETACH TABLE t_text_const_if;
ATTACH TABLE t_text_const_if;
SELECT * FROM t_text_const_if;
DROP TABLE t_text_const_if;
