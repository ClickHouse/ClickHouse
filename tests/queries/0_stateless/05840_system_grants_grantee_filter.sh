#!/usr/bin/env bash

set -eo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each run gets its own access storage, including under the parallel flaky check.
${CLICKHOUSE_LOCAL} --multiquery <<'SQL'
CREATE USER alice;
CREATE ROLE team;
GRANT SELECT ON db.readable TO alice;
GRANT INSERT ON db.writable TO team;

SELECT user_name, role_name, access_type FROM system.grants
WHERE user_name = 'alice' AND database = 'db';

SELECT user_name, role_name, access_type FROM system.grants
WHERE (user_name IN ('alice', 'missing', NULL)
       OR 'team' = role_name)
  AND database = 'db'
ORDER BY access_type::String DESC;

SELECT count() FROM system.grants
WHERE user_name = 'alice' AND role_name = 'team';

SELECT count() FROM system.grants
WHERE database = 'db'
  AND (user_name = 'alice' OR table = 'writable');

SELECT count() FROM system.grants WHERE role_name = 'missing';

SELECT count() FROM system.grants WHERE 'team' = role_name AND database = 'db';

-- A shared set must still be available for primary key pruning on the other branch.
SET rewrite_in_to_join = 0, use_index_for_in_with_subqueries = 1;
CREATE TABLE grants_pk (name String) ENGINE = MergeTree ORDER BY name SETTINGS index_granularity = 8192;
INSERT INTO grants_pk SELECT toString(number) FROM numbers(30000);
SELECT count() FROM
(
    SELECT user_name AS name FROM system.grants
    UNION ALL
    SELECT name FROM grants_pk
)
WHERE name IN (SELECT '42')
SETTINGS force_primary_key = 1;

-- Neither a sort below `LIMIT 0` nor `EXPLAIN PLAN` should execute these subqueries.
SELECT * FROM system.grants
WHERE user_name IN (SELECT toString(number) FROM numbers(100))
ORDER BY user_name LIMIT 0
SETTINGS max_rows_in_set = 2, exact_rows_before_limit = 0;

SET use_index_for_in_with_subqueries = 0, ignore_format_null_for_explain = 0;
EXPLAIN PLAN SELECT * FROM system.grants
WHERE user_name IN (SELECT toString(throwIf(number = 0)) FROM numbers(1)) FORMAT Null;
EXPLAIN PLAN SELECT * FROM system.grants
WHERE user_name NOT IN (SELECT toString(throwIf(number = 0)) FROM numbers(1)) FORMAT Null;
SQL

# The name of the grantless role cannot be converted to the array key type.
${CLICKHOUSE_LOCAL} --multiquery <<'SQL'
CREATE ROLE `[[1]]`, empty_role;
GRANT SELECT ON system.one TO `[[1]]`;
SELECT role_name FROM system.grants
WHERE role_name IN (SELECT [[1]])
SETTINGS transform_null_in = 0, rewrite_in_to_join = 0,
    short_circuit_function_evaluation_for_nulls = 1,
    short_circuit_function_evaluation_for_nulls_threshold = 0;
SQL

# Check both the result and rows read. The subquery contributes one row.
# For a mutable set only the lower bound is stable, since built-in grants can vary.
${CLICKHOUSE_LOCAL} --multiquery <<'SQL' | jq -r '
    [.data[0].cnt, (if .data[0].mutable then (.statistics.rows_read > 1) else .statistics.rows_read end)] | @tsv'
CREATE USER alice, bob;
CREATE ROLE team;
GRANT SELECT ON db.t TO alice, bob;
GRANT INSERT ON db.t TO team;
SET rewrite_in_to_join = 0, output_format_write_statistics = 1;
SELECT count() AS cnt FROM system.grants WHERE user_name = 'alice' FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name = 'alice' AND role_name IS NULL FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name IN ('alice', 'missing') FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name IN (SELECT 'alice') FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name = 'alice' OR role_name = 'team' FORMAT JSON;

CREATE TABLE grantee_names (name String) ENGINE = Set;
INSERT INTO grantee_names VALUES ('alice');
SELECT count() AS cnt, true AS mutable FROM system.grants WHERE user_name IN grantee_names FORMAT JSON;
SQL
