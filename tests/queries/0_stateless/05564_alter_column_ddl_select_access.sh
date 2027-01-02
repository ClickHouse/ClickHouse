#!/usr/bin/env bash

# ALTER RENAME COLUMN needs SELECT on the renamed column, and ALTER MODIFY COLUMN that changes the type of a column
# needs SELECT on that column. `ADD ENUM VALUES` and a column that the same ALTER adds need nothing new. Through an
# Alias table they also need it on the column of the target table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB=${CLICKHOUSE_DATABASE}
U_PARTIAL="u_partial_${DB}"
U_SUB="u_sub_${DB}"
U_ALIAS="u_alias_${DB}"
U_NEW="u_new_${DB}"

# `GRANT` refuses to combine `ALTER RENAME COLUMN` with `SELECT` on a part of the columns, so the users that try to
# rename `secret` have no `SELECT` on its table.
${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${U_PARTIAL}, ${U_SUB}, ${U_ALIAS}, ${U_NEW};

    CREATE TABLE t (id UInt64, secret String, other String, p Tuple(secret String, pub String), e Enum8('a' = 1)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t VALUES (1, 'S1', 'o1', ('PS1', 'P1'), 'a');
    CREATE TABLE ta (id UInt64, secret String, other String, p Tuple(secret String, pub String)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO ta VALUES (1, 'S1', 'o1', ('PS1', 'P1'));

    SET allow_experimental_alias_table_engine = 1;
    -- an Alias over an existing Alias is refused, so the chain is created from its outer end
    CREATE TABLE ta_alias2 ENGINE = Alias('ta_alias');
    CREATE TABLE ta_alias ENGINE = Alias('ta');

    CREATE USER ${U_PARTIAL};
    GRANT SELECT, ALTER RENAME COLUMN(other), ALTER MODIFY COLUMN ON ${DB}.t TO ${U_PARTIAL};
    REVOKE SELECT(secret, e) ON ${DB}.t FROM ${U_PARTIAL};
    CREATE USER ${U_SUB};
    GRANT SELECT(id, \`p.pub\`), ALTER MODIFY COLUMN ON ${DB}.t TO ${U_SUB};
    CREATE USER ${U_ALIAS};
    GRANT SELECT, ALTER ON ${DB}.ta_alias TO ${U_ALIAS};
    GRANT SELECT, ALTER ON ${DB}.ta_alias2 TO ${U_ALIAS};
    GRANT ALTER ON ${DB}.* TO ${U_ALIAS};
    CREATE USER ${U_NEW};
    GRANT ALTER ADD COLUMN, ALTER RENAME COLUMN, ALTER MODIFY COLUMN ON ${DB}.t TO ${U_NEW};
"

DENIED_RE="to have the grant SELECT\\(([^)]*)\\) ON ${DB}\\.([a-z_0-9]+)"

# check <user> <label> <query>
check()
{
    local user=$1 label=$2 query=$3
    local out rc=0
    echo "-- ${label}"
    out=$(${CLICKHOUSE_CLIENT} --user "${user}" --query "${query}" 2>&1) || rc=$?
    if [ "${rc}" -eq 0 ] && [ -z "${out}" ]; then
        echo "OK"
    elif [[ "${out}" == *ACCESS_DENIED* ]] && [[ "${out}" =~ ${DENIED_RE} ]]; then
        echo "ACCESS_DENIED SELECT(${BASH_REMATCH[1]}) ON ${BASH_REMATCH[2]}"
    else
        echo "UNEXPECTED: ${out%%$'\n'*}"
    fi
}

check "${U_PARTIAL}" "type change" "ALTER TABLE t MODIFY COLUMN secret LowCardinality(String)"
check "${U_PARTIAL}" "same type" "ALTER TABLE t MODIFY COLUMN secret String CODEC(ZSTD(1))"
check "${U_PARTIAL}" "no type" "ALTER TABLE t MODIFY COLUMN secret CODEC(LZ4)"
check "${U_PARTIAL}" "add enum values" "ALTER TABLE t MODIFY COLUMN e ADD ENUM VALUES ('b' = 2)"
check "${U_PARTIAL}" "enum type change" "ALTER TABLE t MODIFY COLUMN e Enum8('a' = 1, 'b' = 2, 'c' = 3)"
check "${U_NEW}" "rename" "ALTER TABLE t RENAME COLUMN secret TO s2"
check "${U_PARTIAL}" "rename, readable column" "ALTER TABLE t RENAME COLUMN other TO other2"
check "${U_PARTIAL}" "type change, readable column" "ALTER TABLE t MODIFY COLUMN other2 LowCardinality(String)"
check "${U_SUB}" "type change, granted subcolumn" "ALTER TABLE t MODIFY COLUMN p Tuple(String, String)"
check "${U_NEW}" "add, then rename it" "ALTER TABLE t ADD COLUMN c UInt8, RENAME COLUMN c TO d"
check "${U_NEW}" "add, then change its type" "ALTER TABLE t ADD COLUMN f UInt8, MODIFY COLUMN f UInt16"
check "${U_NEW}" "add a nested column, then rename its element" \
    "ALTER TABLE t ADD COLUMN n Nested(a UInt32), RENAME COLUMN n.a TO n.b"
check "${U_NEW}" "add an existing column if not exists, then rename it" \
    "ALTER TABLE t ADD COLUMN IF NOT EXISTS secret String, RENAME COLUMN secret TO s5"
check "${U_ALIAS}" "alias table, type change" "ALTER TABLE ta_alias MODIFY COLUMN secret LowCardinality(String)"
check "${U_ALIAS}" "alias chain, rename" "ALTER TABLE ta_alias2 RENAME COLUMN secret TO s4"
check "${U_ALIAS}" "alias table, rename" "ALTER TABLE ta_alias RENAME COLUMN secret TO s3"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${DB}.ta TO ${U_ALIAS}"
check "${U_ALIAS}" "alias table, rename, readable column" "ALTER TABLE ta_alias RENAME COLUMN other TO other2"

echo "-- schema"
${CLICKHOUSE_CLIENT} --query "SELECT table, name, type FROM system.columns WHERE database = currentDatabase() AND table IN ('t', 'ta') ORDER BY table, position"
echo "-- data"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM t"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ta"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER ${U_PARTIAL}, ${U_SUB}, ${U_ALIAS}, ${U_NEW};
    DROP TABLE ta_alias2;
    DROP TABLE ta_alias;
    DROP TABLE ta;
    DROP TABLE t;
"
