#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A user who may modify the column `c` but may not read the table gets `ACCESS_DENIED` for a `DEFAULT` inside a
# tuple element that reads `c.a`, whether `c.a` is an independent column or the subcolumn of `c` itself, so the
# error does not tell whether the table has a column `c.a`.

user="user_06502_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    CREATE TABLE t_present (id UInt8, \`c.a\` UInt8, c Tuple(a UInt8, b UInt8)) ENGINE = Memory;
    CREATE TABLE t_absent (id UInt8, c Tuple(a UInt8, b UInt8)) ENGINE = Memory;
    GRANT ALTER MODIFY COLUMN(c) ON ${CLICKHOUSE_DATABASE}.t_present TO $user;
    GRANT ALTER MODIFY COLUMN(c) ON ${CLICKHOUSE_DATABASE}.t_absent TO $user;
"

for table in t_present t_absent
do
    $CLICKHOUSE_CLIENT --user "$user" -q "ALTER TABLE ${CLICKHOUSE_DATABASE}.$table MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT \`c.a\`)" 2>&1 \
        | grep -o -m1 'ACCESS_DENIED\|BAD_ARGUMENTS'
done

$CLICKHOUSE_CLIENT -m -q "
    DROP USER $user;
    DROP TABLE t_present;
    DROP TABLE t_absent;
"
