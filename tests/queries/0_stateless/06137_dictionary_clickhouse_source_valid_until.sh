#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: slow, waits until an authentication method expires.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A local ClickHouse dictionary source authenticates its user once; its queries fail like the queries of a session
# once the authentication method expires.

db="${CLICKHOUSE_DATABASE}"
expiring="expiring_${db}"
valid="valid_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.d_direct SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_hashed SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_valid SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_definer SYNC;
        DROP USER IF EXISTS ${expiring}, ${valid};
    "
}

trap cleanup EXIT
cleanup

# Prints the name of the error, or the output of the query.
run()
{
    local output
    output=$("$@" 2>&1)
    echo "${output}" | grep -o -m1 -E 'USER_EXPIRED|AUTHENTICATION_FAILED' || echo "${output}"
}

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO ${db}.src VALUES (1, 'a');

    CREATE USER ${expiring} IDENTIFIED WITH plaintext_password BY 'p';
    CREATE USER ${valid} IDENTIFIED WITH plaintext_password BY 'p' VALID UNTIL '2999-01-01 00:00:00';
    GRANT SELECT ON ${db}.src TO ${expiring}, ${valid};

    CREATE DICTIONARY ${db}.d_direct (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(USER '${expiring}' PASSWORD 'p' DB '${db}' TABLE 'src')) LAYOUT(DIRECT());

    CREATE DICTIONARY ${db}.d_hashed (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(USER '${expiring}' PASSWORD 'p' DB '${db}' TABLE 'src')) LAYOUT(HASHED()) LIFETIME(MIN 1 MAX 1);

    CREATE DICTIONARY ${db}.d_valid (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(USER '${valid}' PASSWORD 'p' DB '${db}' TABLE 'src')) LAYOUT(DIRECT());

    -- Plan-based parallel replicas run the source query on the replicas, which authenticate the definer again
    -- and refuse an expired one.
    CREATE DICTIONARY ${db}.d_definer (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(DB '${db}' TABLE 'src')) LAYOUT(DIRECT())
    SETTINGS(parallel_replicas_plan_based = 0)
    DEFINER = ${expiring} SQL SECURITY DEFINER;
"

# SYSTEM RELOAD DICTIONARY creates the source anew, so its user authenticates within the lifetime set just before.
# A slow machine may not reload and look up within the lifetime: retry with a longer one.
echo "-- before the expiry"
for lifetime in 4 8 16 32
do
    ${CLICKHOUSE_CLIENT} --query "ALTER USER ${expiring} VALID FOR INTERVAL ${lifetime} SECOND"
    before=$({ ${CLICKHOUSE_CLIENT} --query "SYSTEM RELOAD DICTIONARY ${db}.d_direct" \
        && ${CLICKHOUSE_CLIENT} --query "SYSTEM RELOAD DICTIONARY ${db}.d_hashed" \
        && ${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_direct', 'v', toUInt64(1)), dictGet('${db}.d_hashed', 'v', toUInt64(1))"; } 2>&1)
    [[ "${before}" == $'a\ta' ]] && break
done
echo "${before}"

# Wait until the authentication method has expired by the clock of the server.
for _ in $(seq 1 200)
do
    [[ "$(${CLICKHOUSE_CLIENT} --query "SELECT now() > valid_until[1] FROM system.users WHERE name = '${expiring}'")" == 1 ]] && break
    sleep 0.5
done
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${db}.src VALUES (2, 'b')"

echo "-- a lookup after the expiry fails"
run ${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_direct', 'v', toUInt64(2))"

echo "-- a user whose authentication method has not expired"
run ${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_valid', 'v', toUInt64(2))"

echo "-- SQL SECURITY DEFINER: nobody authenticates"
run ${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${db}.d_definer', 'v', toUInt64(2))"

# Updates of a dictionary do not overlap, and every update after the expiry fails.
echo "-- a periodic update after the expiry fails"
get_failed="SELECT last_exception LIKE '%USER_EXPIRED%' FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_hashed'"
for _ in $(seq 1 120)
do
    [[ "$(${CLICKHOUSE_CLIENT} --query "${get_failed}")" == 1 ]] && break
    sleep 0.5
done
${CLICKHOUSE_CLIENT} --query "${get_failed}"
