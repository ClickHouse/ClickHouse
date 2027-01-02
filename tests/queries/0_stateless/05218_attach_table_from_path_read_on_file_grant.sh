#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database
# no-object-storage: the query attaches a directory on the local disk, and there the table data lives on
# object storage.
# no-replicated-database: a Replicated database enqueues the query before the path is resolved against
# `user_files`, and the DDL worker then rejects the path as outside of `user_files`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A server refuses `ATTACH TABLE ... FROM '<dir>'` with a full definition: it creates no table and leaves the
# directory staged in `user_files` in place.

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
staged_root="${CLICKHOUSE_TEST_UNIQUE_NAME}_staged"
staged_table_dir="${staged_root}/data/staging/protected"

# Stage a MergeTree table directory in `user_files` with clickhouse-local, as an admin or a migration
# workflow would do. An Ordinary database keeps the table directory at a known place.
${CLICKHOUSE_LOCAL} --path "${USER_FILES_PATH}/${staged_root}" --allow_deprecated_database_ordinary=1 --query "
    CREATE DATABASE staging ENGINE = Ordinary;
    CREATE TABLE staging.protected (id UInt64, secret UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO staging.protected VALUES (1, 424242);
"

${CLICKHOUSE_CLIENT} <<EOF
DROP TABLE IF EXISTS stolen;
DROP USER IF EXISTS $user;
CREATE USER $user;
GRANT CREATE TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.stolen TO $user;
GRANT TABLE ENGINE ON MergeTree TO $user;
EOF

attach_query="ATTACH TABLE stolen FROM '${staged_table_dir}/' (id UInt64, secret UInt64) ENGINE = MergeTree ORDER BY id"

# The query is refused before it touches the directory.
check_refused_and_untouched()
{
    if ${CLICKHOUSE_CLIENT} --user "$user" --query "$attach_query" 2>&1 | grep -qF "$1"; then
        echo "refused: $1"
    else
        echo "UNEXPECTED: the attach was not refused with: $1"
    fi
    ${CLICKHOUSE_CLIENT} --query "SELECT 'tables named stolen:', count() FROM system.tables WHERE database = currentDatabase() AND name = 'stolen'"
    if [ -d "${USER_FILES_PATH}/${staged_table_dir}" ]; then
        echo "staged directory is still in place"
    else
        echo "UNEXPECTED: the staged directory is gone"
    fi
}
check_refused_and_untouched "(SUPPORT_IS_DISABLED)"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER $user;
EOF
rm -rf "${USER_FILES_PATH:?}/${staged_root}"
