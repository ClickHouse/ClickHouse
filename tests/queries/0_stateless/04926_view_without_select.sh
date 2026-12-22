#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A view definition without SELECT is rejected with INCORRECT_QUERY. It is reachable through a backup entry with the short
# `ATTACH [MATERIALIZED] VIEW db.name` (`RESTORE` runs it as `CREATE`) and through a `clickhouse_json` AST without `select`.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE src (x UInt64) ENGINE = Memory;
    CREATE TABLE dst (x UInt64) ENGINE = Memory;
    CREATE VIEW v AS SELECT x FROM src;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT x FROM src;
    BACKUP TABLE v, TABLE mv TO File('${dir}/backup/') FORMAT Null;
    " "${local_args[@]}"

echo "=== RESTORE"
printf 'ATTACH VIEW default.v' > "${dir}/backup/metadata/default/v.sql"
printf 'ATTACH MATERIALIZED VIEW default.mv' > "${dir}/backup/metadata/default/mv.sql"
$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE v AS v_restored FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError INCORRECT_QUERY }
    RESTORE TABLE mv AS mv_restored FROM File('${dir}/backup/') SETTINGS structure_only = 1 FORMAT Null; -- { serverError INCORRECT_QUERY }
    " "${local_args[@]}"

echo "=== clickhouse_json"
for json in \
    '{"type":"CreateQuery","table":"jv","table_ast":{"type":"Identifier","name":"jv"},"is_ordinary_view":true}' \
    '{"type":"CreateQuery","table":"jmv","table_ast":{"type":"Identifier","name":"jmv"},"is_materialized_view":true,"targets":{"type":"ViewTargets","targets":[{"kind":"To","table_database":"","table_name":"dst"}]}}' \
    '{"type":"CreateQuery","table":"jmvi","table_ast":{"type":"Identifier","name":"jmvi"},"is_materialized_view":true,"targets":{"type":"ViewTargets","targets":[{"kind":"To","inner_engine":{"type":"Storage","engine":{"type":"Function","name":"Memory","no_empty_args":true,"kind":"TABLE_ENGINE"}}}]}}'
do
    $CLICKHOUSE_LOCAL --enable_json_ast_dialect=1 --dialect=clickhouse_json -q "$json" "${local_args[@]}" 2>&1 \
        | grep -oE "SELECT query is not specified for [A-Za-z]+\. \(INCORRECT_QUERY\)"
done

$CLICKHOUSE_LOCAL -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name" "${local_args[@]}"
