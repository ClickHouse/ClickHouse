#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-replicated-database: the named collection is created on one replica only, so the other replicas cannot create the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table of a `lazy_load_tables` database is not built after the database is loaded, so the dependency on its
# named collection is registered from the stored definition. This works only for engines that declare support
# of named collections; `MSSQL` and `Oracle` resolve their first argument through a named collection as well.

DB="${CLICKHOUSE_DATABASE}_1"

for ENGINE in MSSQL Oracle
do
    if [ "${ENGINE}" = MSSQL ]; then DB_KEY="database = 'd'"; else DB_KEY="service_name = 's'"; fi
    NC="nc_${ENGINE}_${CLICKHOUSE_DATABASE}"
    ${CLICKHOUSE_CLIENT} --enable_mssql 1 --enable_oracle 1 -m -q "
    CREATE NAMED COLLECTION ${NC} AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', ${DB_KEY}, table = 't';
    CREATE DATABASE ${DB} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE ${DB}.t (id UInt64) ENGINE = ${ENGINE}(${NC});
    DETACH DATABASE ${DB};
    ATTACH DATABASE ${DB};
    "

    echo "${ENGINE}"
    ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION ${NC}" 2>&1 | grep -o -m1 "NAMED_COLLECTION_IS_USED"

    ${CLICKHOUSE_CLIENT} -m -q "
    DROP DATABASE ${DB} SYNC;
    DROP NAMED COLLECTION ${NC};
    SELECT count() FROM system.named_collections WHERE name = '${NC}';
    "
done
