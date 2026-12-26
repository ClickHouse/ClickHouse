#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="user04926_${db}_$RANDOM"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t VALUES (1);
    CREATE VIEW v AS SELECT k FROM t;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY k AS SELECT k FROM t;
    DETACH VIEW v;
    DETACH VIEW mv;
    ATTACH VIEW v;
    ATTACH MATERIALIZED VIEW mv;
    INSERT INTO t VALUES (2);
    SELECT * FROM v ORDER BY k;
    SELECT * FROM mv;

    DETACH VIEW v;
    DETACH VIEW mv;
    ATTACH VIEW v FORMAT Null PARALLEL WITH ATTACH MATERIALIZED VIEW mv SETTINGS max_threads = 1 FORMAT Null;
    SELECT count() FROM v;
    SELECT count() FROM mv;
    SELECT formatQuerySingleLine('ATTACH MATERIALIZED VIEW mv ON CLUSTER c SETTINGS distributed_ddl_task_timeout = 0');
    SELECT formatQuerySingleLine('ATTACH VIEW v ON CLUSTER c INTO OUTFILE \'f\' FORMAT Null');

    ATTACH OR REPLACE VIEW v; -- { clientError SYNTAX_ERROR }
    ATTACH SQL SECURITY INVOKER VIEW v; -- { clientError SYNTAX_ERROR }
    DETACH TABLE t;
    ATTACH VIEW t; -- { serverError INCORRECT_QUERY }
    ATTACH TABLE t;

    DETACH VIEW v;
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT SELECT, CREATE VIEW ON $db.* TO $user;
"

echo "=== access"
$CLICKHOUSE_CLIENT --user "$user" -q "ATTACH VIEW $db.v" 2>&1 | grep -q "grant CREATE TABLE ON .*(ACCESS_DENIED)" && echo "ACCESS_DENIED"
$CLICKHOUSE_CLIENT -q "GRANT CREATE TABLE ON $db.* TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "ATTACH VIEW $db.v"
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM v;
    DROP USER $user;
    DROP VIEW v;
    DROP VIEW mv;
    DROP TABLE t;
"

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT

echo "=== ignore_empty_sql_security_in_create_view_query = 0"
$CLICKHOUSE_LOCAL --path="${dir}/sql_security" -q "
    SELECT getServerSetting('ignore_empty_sql_security_in_create_view_query');
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    CREATE VIEW v AS SELECT k FROM t;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY k AS SELECT k FROM t;
    INSERT INTO t VALUES (1);
    DETACH VIEW v;
    ATTACH VIEW v;
    DETACH VIEW mv;
    ATTACH MATERIALIZED VIEW mv;
    SELECT * FROM v;
    SELECT count() FROM mv;
" -- --ignore_empty_sql_security_in_create_view_query=0

# `RESTORE` runs a backup entry with only `ATTACH [MATERIALIZED] VIEW db.name` as a `CREATE` without `SELECT`.
echo "=== view without SELECT"
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")
$CLICKHOUSE_LOCAL -q "
    CREATE TABLE src (x UInt64) ENGINE = Memory;
    CREATE TABLE dst (x UInt64) ENGINE = Memory;
    CREATE VIEW v AS SELECT x FROM src;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT x FROM src;
    BACKUP TABLE v, TABLE mv TO File('${dir}/backup/') FORMAT Null;
" "${local_args[@]}"
printf 'ATTACH VIEW default.v' > "${dir}/backup/metadata/default/v.sql"
printf 'ATTACH MATERIALIZED VIEW default.mv' > "${dir}/backup/metadata/default/mv.sql"
$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE v AS v_restored FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError INCORRECT_QUERY }
    RESTORE TABLE mv AS mv_restored FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError INCORRECT_QUERY }
" "${local_args[@]}"
$CLICKHOUSE_LOCAL --enable_json_ast_dialect=1 --dialect=clickhouse_json \
    -q '{"type":"CreateQuery","table":"jv","table_ast":{"type":"Identifier","name":"jv"},"is_ordinary_view":true}' "${local_args[@]}" 2>&1 \
    | grep -oE "SELECT query is not specified for View\. \(INCORRECT_QUERY\)"
