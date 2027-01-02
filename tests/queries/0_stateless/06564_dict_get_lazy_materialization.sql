-- The value `dictGet` returns for a row does not depend on the other rows, so it is looked up only for the rows that are left
-- after the `LIMIT` or after a cheap condition. The checks of the lookups return 1 if no other row is looked up.
SET max_threads = 1, enable_parallel_replicas = 0, allow_experimental_shuffle_query = 1, optimize_inverse_dictionary_lookup = 0;
SET query_plan_optimize_lazy_materialization = 1, query_plan_lazy_materialization_for_join = 1, query_plan_max_limit_for_lazy_materialization = 10;
SET query_plan_execute_functions_after_sorting = 0, optimize_read_in_order = 0;
SET short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 1;

CREATE TABLE t (k UInt64, z UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number, cityHash64(number), toString(number) FROM numbers(10000);
CREATE TABLE r (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO r SELECT number, sipHash64(number) FROM numbers(10000);

CREATE DICTIONARY d_06564 (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT number AS k, number AS v FROM numbers(10000)')) LIFETIME(0) LAYOUT(HASHED());

SELECT k, dictGet('d_06564', 'v', k), s FROM t SHUFFLE LIMIT 3 FORMAT Null;
SELECT 'SHUFFLE LIMIT', query_count = 3 FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_06564';
SYSTEM RELOAD DICTIONARY d_06564;

SELECT k, dictGet('d_06564', 'v', k), s FROM t ORDER BY z LIMIT 3 FORMAT Null;
SELECT 'ORDER BY LIMIT', query_count = 3 FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_06564';
SYSTEM RELOAD DICTIONARY d_06564;

SELECT v, s, w FROM (SELECT k, s, dictGet('d_06564', 'v', k) AS v FROM t) AS a JOIN r USING (k) ORDER BY w LIMIT 3 FORMAT Null;
SELECT 'JOIN ORDER BY LIMIT', query_count = 3 FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_06564';
SYSTEM RELOAD DICTIONARY d_06564;

SELECT count() FROM t WHERE dictGet('d_06564', 'v', k) < 5000 AND z % 100 = 0 FORMAT Null SETTINGS optimize_move_to_prewhere = 0;
SELECT 'cheap condition first', query_count = (SELECT countIf(z % 100 = 0) FROM t) FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_06564';

-- The values of `c_06564` change after 40 lookups, that is, after one lookup for each row of `small`.
-- A value that is also used below the `LIMIT` is not looked up again above it.
CREATE TABLE small (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO small SELECT number, toString(number) FROM numbers(40);
CREATE VIEW src AS
    SELECT number AS k, (SELECT sum(query_count) FROM system.dictionaries WHERE name = 'c_06564') >= 40 AS f FROM numbers(40);
CREATE DICTIONARY c_06564 (k UInt64, f UInt8) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(DIRECT());

-- The lookup in `d_06564` in the same query does not depend on it and is done only for the rows left after the `LIMIT`.
SYSTEM RELOAD DICTIONARY d_06564;
SELECT 'used by a join key', countIf(v != g), countIf(i != k), count(), any(s != '')
FROM (SELECT k, v, g, s, i FROM (SELECT k, s, dictGet('c_06564', 'f', k) AS v, dictGet('d_06564', 'v', k) AS i FROM small) AS a JOIN (SELECT number AS g FROM numbers(2)) AS b ON v = g ORDER BY k LIMIT 9);
SELECT 'independent lookups', query_count FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_06564';
SYSTEM RELOAD DICTIONARY c_06564;
SYSTEM RELOAD DICTIONARY d_06564;
SELECT 'used by another column', countIf(v != x), countIf(i != k), count(), any(s != '')
FROM (SELECT k, v, x, s, i FROM (SELECT k, s, dictGet('c_06564', 'f', k) AS v, if(v = 1, rand() * 0 + 1, 0) AS x, dictGet('d_06564', 'v', k) AS i FROM small) AS a JOIN r USING (k) ORDER BY w LIMIT 9);
SELECT 'independent lookups', query_count FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_06564';

DROP DICTIONARY c_06564;
DROP VIEW src;
DROP TABLE small;
DROP DICTIONARY d_06564;
DROP TABLE r;
DROP TABLE t;
