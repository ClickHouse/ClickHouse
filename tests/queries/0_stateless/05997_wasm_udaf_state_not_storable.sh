#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the fast test build has no WebAssembly runtime.
# no-msan: the same limit as for the other WebAssembly tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Functions and modules are global objects, so their names have the database name as a prefix.
P="${CLICKHOUSE_DATABASE}_"
MODULE="${P}aggregate_abi"

${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" < "${CUR_DIR}/wasm/aggregate_abi.wasm"

${CLICKHOUSE_CLIENT} << EOF
-- The state cannot be written to disk or sent to another server.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;
SET enable_parallel_replicas = 0;

CREATE AGGREGATE FUNCTION ${P}avg LANGUAGE WASM FROM '${MODULE}' :: 'avg'
    ARGUMENTS (x Float64) STATE Tuple(Float64, UInt64) RETURNS Float64 SETTINGS serialization_format = 'RowBinary';

CREATE TABLE src (k UInt64, d DateTime, x Float64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src SELECT number % 3, '2020-01-01 00:00:00', number FROM numbers(10);

SELECT '-- a state cannot be in a table';
CREATE TABLE t (k UInt64, s AggregateFunction(${P}avg, Float64)) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TABLE t (k UInt64, s AggregateFunction(${P}avg, Float64)) ENGINE = Memory; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TABLE t (k UInt64, s Array(Tuple(UInt8, AggregateFunction(${P}avg, Float64)))) ENGINE = Memory; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TABLE t (k UInt64, s AggregateFunction(any, AggregateFunction(${P}avg, Float64))) ENGINE = Memory; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TABLE t ENGINE = Memory AS SELECT ${P}avgState(x) AS s FROM src; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TEMPORARY TABLE t AS SELECT ${P}avgState(x) AS s FROM src; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
ALTER TABLE src ADD COLUMN s AggregateFunction(${P}avg, Float64); -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }

SELECT '-- a state cannot be a column of a view';
CREATE VIEW v AS SELECT k, ${P}avgState(x) AS s FROM src GROUP BY k; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE MATERIALIZED VIEW mv ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, ${P}avgState(x) AS s FROM src GROUP BY k; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }

SELECT '-- a projection and a TTL keep states';
ALTER TABLE src ADD PROJECTION p (SELECT k, ${P}avg(x) GROUP BY k); -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TABLE t (k UInt64, x Float64, PROJECTION p (SELECT k, ${P}avg(x) GROUP BY k)) ENGINE = MergeTree ORDER BY k; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_TABLES }
CREATE TABLE t (k UInt64, d DateTime, x Float64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY GROUP BY k SET x = ${P}avg(x); -- { serverError BAD_TTL_EXPRESSION }
-- The state of \`any\` holds a state of the function. Without the setting, another check of the TTL expression fails first.
SET allow_suspicious_ttl_expressions = 1;
CREATE TABLE t (k UInt64, d DateTime, x Float64, y Float64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY GROUP BY k SET y = finalizeAggregation(any(initializeAggregation('${P}avgState', x))); -- { serverError BAD_TTL_EXPRESSION }
SET allow_suspicious_ttl_expressions = 0;

SELECT '-- a view with a final result is correct';
CREATE VIEW v AS SELECT k, ${P}avg(x) AS a FROM src GROUP BY k;
SELECT * FROM v ORDER BY k;
DROP VIEW v;

SELECT '-- a state cannot leave the query';
SELECT toString(${P}avgState(x)) FROM src; -- { serverError NOT_IMPLEMENTED }
SELECT CAST('' AS AggregateFunction(${P}avg, Float64)); -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM (SELECT ${P}avgState(x) AS s FROM src GROUP BY k) GROUP BY s; -- { serverError NOT_IMPLEMENTED }
-- External aggregation that writes states. The adaptive aggregator writes rows, so it has no such limit.
SELECT number AS k, ${P}avg(number) FROM numbers(200000) GROUP BY k FORMAT Null
SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, group_by_two_level_threshold = 1, enable_adaptive_aggregator = 0; -- { serverError NOT_IMPLEMENTED }
-- The second replica sends states to the initiator.
SELECT ${P}avg(x) FROM remote('127.0.0.{1,2}', currentDatabase(), src) SETTINGS prefer_localhost_replica = 0; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the state stays inside the query';
SELECT k, finalizeAggregation(s) FROM (SELECT k, ${P}avgState(x) AS s FROM src GROUP BY k) ORDER BY k;
SELECT finalizeAggregation((SELECT ${P}avgState(x) FROM src));
SELECT ${P}avgMerge(s) FROM (SELECT ${P}avgState(x) AS s FROM src GROUP BY k);

DROP TABLE src;
DROP FUNCTION ${P}avg;
EOF

# The query on the other shard can still run after the initiator fails. It holds the function, and so the module.
for _ in {1..60}
do
    error=$(${CLICKHOUSE_CLIENT} --query "DELETE FROM system.webassembly_modules WHERE name = '${MODULE}'" 2>&1) && break
    sleep 0.5
done
echo -n "$error"
