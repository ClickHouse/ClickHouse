#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/udt-local.XXXXXX")
trap 'rm -rf -- "${work_dir:?}"' EXIT

${CLICKHOUSE_LOCAL} --path "${work_dir}/source" --multiquery <<'SQL'
    SET async_insert = 0;
    CREATE TYPE KeyId AS String;
    CREATE TABLE orders
    (
        LOCAL TYPE KeyId AS UInt64 CHECK VALUE > 0,
        id KeyId,
        other KeyId,
        CONSTRAINT udt_id_check_1 CHECK id != other
    )
    ENGINE = MergeTree ORDER BY id;
    DROP TYPE KeyId;
    INSERT INTO orders VALUES (7, 8);
    INSERT INTO orders VALUES (0, 8); -- { serverError VIOLATED_CONSTRAINT }
    INSERT INTO orders VALUES (7, 0); -- { serverError VIOLATED_CONSTRAINT }
    INSERT INTO orders VALUES (7, 7); -- { serverError VIOLATED_CONSTRAINT }
    ALTER TABLE orders DROP CONSTRAINT udt_id_check_2; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE duplicate (LOCAL TYPE T AS Int64, LOCAL TYPE T AS String, x T) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE unused (LOCAL TYPE T AS Int64, x String) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (LOCAL TYPE T AS UInt64 CHECK rand() > 0, x T) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE ordinary (type Int64, local UInt64) ENGINE = Memory;
    CREATE TABLE labels (LOCAL TYPE Label AS String, id UInt64, label Label) ENGINE = MergeTree ORDER BY id;
    ALTER TABLE labels DROP COLUMN label;
SQL

ddl=$(${CLICKHOUSE_LOCAL} --path "${work_dir}/source" --query 'SHOW CREATE TABLE orders FORMAT TSVRaw')
[[ "$ddl" == *'LOCAL TYPE KeyId AS UInt64 CHECK VALUE > 0'* && "$ddl" != *'udt_id_check_2'* ]]

${CLICKHOUSE_LOCAL} --path "${work_dir}/target" --multiquery <<SQL
    SET async_insert = 0;
    CREATE TYPE KeyId AS UInt64 CHECK VALUE > 10;
    ${ddl};
    CREATE TABLE copied AS orders;
    DROP TYPE KeyId;
    INSERT INTO copied VALUES (7, 8);
SQL

${CLICKHOUSE_LOCAL} --path "${work_dir}/target" --multiquery <<'SQL'
    SET async_insert = 0;
    INSERT INTO copied VALUES (0, 8); -- { serverError VIOLATED_CONSTRAINT }
    SELECT id, other, toTypeName(id) FROM copied;
    SELECT name, type, declared_type FROM system.columns WHERE database = currentDatabase() AND table = 'copied' ORDER BY position;
    SELECT count() FROM system.constraints WHERE database = currentDatabase() AND table = 'copied';
SQL

# The final partial batch must be checked, even if the preceding predicates are identical.
definitions=''
columns=''
for i in {1..64}; do
    definitions+="LOCAL TYPE Key$i AS UInt64 CHECK VALUE > 0, "
    columns+="k$i Key$i, "
done
${CLICKHOUSE_LOCAL} --multiquery <<SQL
    CREATE TABLE invalid_tail (${definitions} LOCAL TYPE LastId AS UInt64 CHECK VALUE + 1, ${columns} tail LastId) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE valid_tail (${definitions} LOCAL TYPE LastId AS UInt64 CHECK VALUE > 1, ${columns} tail LastId) ENGINE = Memory;
    SELECT count() FROM system.constraints WHERE database = currentDatabase() AND table = 'valid_tail';
SQL
