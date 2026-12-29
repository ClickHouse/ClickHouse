#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The expressions of projections, data skipping indices and constraints name the table's columns,
# so system tables show them only with `SHOW COLUMNS` on the table, as `DESCRIBE` and `SHOW CREATE TABLE` require.

db="${CLICKHOUSE_DATABASE}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER IF EXISTS ${user};
    DROP TABLE IF EXISTS ${db}.t_alias;
    DROP TABLE IF EXISTS ${db}.t_objects;
    DROP TABLE IF EXISTS ${db}.t_implicit;

    CREATE TABLE ${db}.t_objects
    (
        id UInt64,
        secret String,
        PROJECTION p (SELECT id, secret ORDER BY secret),
        INDEX idx_minmax secret TYPE minmax,
        INDEX idx_text secret TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(secret)),
        CONSTRAINT c_secret CHECK length(secret) < 100
    )
    ENGINE = MergeTree ORDER BY id
    SETTINGS add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;

    CREATE TABLE ${db}.t_implicit (id UInt64, secret UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS add_minmax_index_for_numeric_columns = 1;

    CREATE TABLE ${db}.t_alias ENGINE = Alias('${db}', 't_objects');

    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT(id) ON ${db}.t_objects TO ${user};
    GRANT SELECT(id) ON ${db}.t_implicit TO ${user};
    GRANT SELECT ON ${db}.t_alias TO ${user};
    GRANT SELECT ON system.projections TO ${user};
    GRANT SELECT ON system.data_skipping_indices TO ${user};
    GRANT SELECT ON system.constraints TO ${user};
    GRANT SELECT ON system.columns TO ${user};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
    GRANT TABLE ENGINE ON Memory TO ${user};
"

function probe()
{
    ${CLICKHOUSE_CLIENT} "$@" --multiquery --query "
        SELECT 'projection', name, query, sorting_key FROM system.projections WHERE database = '${db}' AND table = 't_objects';
        SELECT 'index', name, type, type_full, expr FROM system.data_skipping_indices WHERE database = '${db}' AND table = 't_objects' ORDER BY name;
        SELECT 'implicit', arraySort(groupArray(name)) FROM system.data_skipping_indices WHERE database = '${db}' AND table = 't_implicit';
        SELECT 'constraint', name, type, expression FROM system.constraints WHERE database = '${db}' AND table = 't_objects';
        SELECT 'alias', name, query FROM system.projections WHERE database = '${db}' AND table = 't_alias';
        SELECT 'alias index', name, expr FROM system.data_skipping_indices WHERE database = '${db}' AND table = 't_alias' ORDER BY name;
        SELECT 'alias constraint', name, expression FROM system.constraints WHERE database = '${db}' AND table = 't_alias';
    "
}

echo "admin"
probe

echo "column-scoped grants"
probe --user "${user}"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SHOW CREATE TABLE ${db}.t_objects" 2>&1 | grep -o -m1 ACCESS_DENIED
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT arraySort(groupArray(name)) FROM system.columns WHERE database = '${db}' AND table = 't_objects'"

echo "own temporary table"
${CLICKHOUSE_CLIENT} --user "${user}" --multiquery --query "
    CREATE TEMPORARY TABLE tmp_c (y UInt8, CONSTRAINT c_y CHECK y > 0);
    SELECT name, expression FROM system.constraints WHERE database = '' AND table = 'tmp_c';
"

${CLICKHOUSE_CLIENT} --multiquery --query "
    GRANT SHOW COLUMNS ON ${db}.t_objects TO ${user};
    GRANT SHOW COLUMNS ON ${db}.t_implicit TO ${user};
"

echo "SHOW COLUMNS"
probe --user "${user}"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER ${user};
    DROP TABLE ${db}.t_alias;
    DROP TABLE ${db}.t_objects;
    DROP TABLE ${db}.t_implicit;
"
