#!/usr/bin/env bash
set -eo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Eight grantees including the default user. Five distinct keys exceed the old half-size cutoff.
${CLICKHOUSE_LOCAL} --multiquery <<'SQL' | jq -r '[.data[0].cnt, .statistics.rows_read] | @tsv'
CREATE USER alice, bob, carol, dan, eve;
CREATE ROLE readers, writers;
GRANT SELECT ON db.t TO alice, bob;
GRANT INSERT ON db.t TO readers, writers;
GRANT readers TO carol, dan, eve;
SET rewrite_in_to_join = 0, transform_null_in = 0, output_format_write_statistics = 1;

SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'alice', 'missing1', 'missing2', 'missing3', 'missing4', NULL) FORMAT JSON;
SELECT count() AS cnt FROM system.grants
WHERE role_name IN ('readers', 'missing1', 'missing2', 'missing3', 'missing4') FORMAT JSON;

-- The name lookup must preserve the final filter and cannot restrict just one branch of an `OR`.
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob') AND table = 'other' FORMAT JSON;
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob') OR role_name = 'writers' FORMAT JSON;

-- Only Alice has direct grants among the four names. The subquery reads four rows.
SELECT count() AS cnt FROM system.grants
WHERE user_name IN (SELECT ['alice', 'carol', 'dan', 'eve'][number + 1] FROM numbers(4)) FORMAT JSON;
SQL
