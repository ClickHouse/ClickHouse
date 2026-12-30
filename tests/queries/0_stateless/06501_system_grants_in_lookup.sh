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

-- Only Alice has a direct grant in the intersection. Check both orders and a nested `OR`.
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'carol') AND user_name IN ('alice', 'bob', 'carol', 'dan') FORMAT JSON;
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob', 'carol', 'dan') AND user_name IN ('alice', 'carol') FORMAT JSON;
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob') AND (user_name = 'alice' OR role_name = 'writers') FORMAT JSON;

-- The subquery contributes one additional row.
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob') AND user_name IN (SELECT 'alice') FORMAT JSON;

-- Equally sized lists must be intersected before expanding grants, even when the intersection is empty.
GRANT SELECT ON db.t TO carol;
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob') AND user_name IN ('alice', 'carol') FORMAT JSON;
SELECT count() AS cnt FROM system.grants
WHERE user_name IN ('alice', 'bob') AND user_name IN ('carol', 'dan') FORMAT JSON;
SQL

# Check whether only the matching row was read. The total number of built-in grants can vary.
short="'alice', 'a', 'b', 'c', 'd', 'e', 'f', 'g'"
printf -v missing ", 'missing%s'" {1..999}
${CLICKHOUSE_LOCAL} --multiquery <<SQL | jq -r '[.data[0].cnt, (.statistics.rows_read == 1)] | @tsv'
CREATE USER alice, bob;
GRANT SELECT ON db.t TO alice, bob;
SET rewrite_in_to_join = 0, output_format_write_statistics = 1;

-- Eight names can use direct lookup. A duplicate still counts towards the input length.
SELECT count() AS cnt FROM system.grants WHERE user_name IN (${short}) FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name IN (${short}, 'alice') FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name IN ('alice'${missing}) FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name IN ('alice'${missing}, 'other') FORMAT JSON;

-- With 18 grantees including the default user, nine keys are exactly half, ten exceed it.
CREATE ROLE r1, r2, r3, r4, r5, r6, r7, r8, r9, r10, r11, r12, r13, r14, r15;
SELECT count() AS cnt FROM system.grants WHERE user_name IN (${short}, 'h') FORMAT JSON;
SELECT count() AS cnt FROM system.grants WHERE user_name IN (${short}, 'h', 'i') FORMAT JSON;
SQL
