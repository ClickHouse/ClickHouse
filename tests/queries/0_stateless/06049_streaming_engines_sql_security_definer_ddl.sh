#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, zookeeper
# Tag no-fasttest: the engines are not built in the fast test
# Tag no-replicated-database: users are not replicated, so the definers exist on one replica only
# Tag zookeeper: S3Queue and AzureQueue keep their state in Keeper

# DDL and access control of `SQL SECURITY` on the RabbitMQ, NATS, Pulsar, S3Queue and AzureQueue engines.
# No broker or object storage is contacted: the tables of the message queues are attached with a full
# definition, which does not need the broker, and no materialized view reads any of the tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The tables of the message queues log that they cannot connect.
CLICKHOUSE_CLIENT=$(echo "${CLICKHOUSE_CLIENT}" | sed 's/'"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"'/--send_logs_level=fatal/g')

u="u_${CLICKHOUSE_DATABASE}"
nc="nc_${CLICKHOUSE_DATABASE}"
keeper_path="/clickhouse/${CLICKHOUSE_DATABASE}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
engines="RabbitMQ NATS Pulsar S3Queue AzureQueue"
message_engines="RabbitMQ NATS Pulsar"

declare -A connection=(
    [RabbitMQ]="rabbitmq_host_port = '127.0.0.1:1', rabbitmq_username = 'u', rabbitmq_password = 'p', rabbitmq_exchange_name = 'x', rabbitmq_format = 'ProtobufSingle'"
    [NATS]="nats_url = '127.0.0.1:1', nats_subjects = 's', nats_format = 'ProtobufSingle', nats_startup_connect_tries = 1, nats_reconnect_wait = 1"
    [Pulsar]="pulsar_service_url = 'pulsar://127.0.0.1:1', pulsar_topic_list = 't', pulsar_group_name = 'g', pulsar_format = 'ProtobufSingle'"
)
declare -A schema_setting=([RabbitMQ]="rabbitmq_schema" [NATS]="nats_schema" [Pulsar]="pulsar_schema")

cleanup()
{
    for e in $engines; do
        for t in t nc1 nc2; do
            $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${e}_${t} SYNC" 2>/dev/null
        done
        $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${nc}_${e}" 2>/dev/null
        $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${u}_${e}_1, ${u}_${e}_2, ${u}_${e}_3, ${u}_${e}_4, '${u}_${e}_3:definer'" 2>/dev/null
    done
}
trap cleanup EXIT

# Prints the expected error code if the command fails with it and with a message containing the
# given text, or the whole output otherwise.
expect_error()
{
    local code=$1
    local text=$2
    shift 2
    local out
    out=$("$@" 2>&1)
    if [[ "$out" == *"($code)"* && "$out" == *"$text"* ]]; then echo "$code"; else echo "unexpected: $out"; fi
}

has_definer()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT position(create_table_query, 'DEFINER = $2 SQL SECURITY DEFINER') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

# An `Atomic` database attaches a table with a full definition only with its UUID; `Ordinary` has none.
uuid_clause()
{
    if [ "$($CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = currentDatabase()")" != "Ordinary" ]; then
        echo "UUID '$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")'"
    fi
}

# Prints the statement that creates the table `$2` of the engine `$1`, with the engine arguments `$3` and the clauses `$4`.
create_table()
{
    local e=$1 t=$2 args=$3 clauses=$4
    case $e in
        S3Queue)
            echo "CREATE TABLE $t (x String) ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_$t/*', NOSIGN, 'CSV')
                  SETTINGS mode = 'unordered', keeper_path = '${keeper_path}_$t' $clauses" ;;
        AzureQueue)
            echo "CREATE TABLE $t (x String) ENGINE = AzureQueue('abfss://cont@acc.dfs.core.windows.net/${CLICKHOUSE_DATABASE}_$t/*.csv', 'sv=1&sig=2')
                  SETTINGS mode = 'unordered', keeper_path = '${keeper_path}_$t' $clauses" ;;
        *)
            echo "ATTACH TABLE $t $(uuid_clause) (x String) ENGINE = $e$args $clauses" ;;
    esac
}

for e in $engines; do
    t="${e}_t"
    $CLICKHOUSE_CLIENT -q "CREATE USER ${u}_${e}_1, ${u}_${e}_2, ${u}_${e}_4"
    $CLICKHOUSE_CLIENT -q "CREATE USER ${u}_${e}_3 IN memory"

    echo "-- $e: a definer cannot be dropped while a table uses it"
    $CLICKHOUSE_CLIENT --enable_pulsar 1 -q "$(create_table "$e" "$t" "" "${connection[$e]:+SETTINGS ${connection[$e]}} DEFINER = ${u}_${e}_1 SQL SECURITY DEFINER")"
    has_definer "$t" "${u}_${e}_1"
    expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_${e}_1"

    echo "-- $e: ALTER moves the dependency"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE $t MODIFY SQL SECURITY DEFINER DEFINER = ${u}_${e}_2"
    has_definer "$t" "${u}_${e}_2"
    $CLICKHOUSE_CLIENT -q "DROP USER ${u}_${e}_1" && echo "dropped"

    echo "-- $e: SQL SECURITY NONE is not supported"
    expect_error BAD_ARGUMENTS "SQL SECURITY NONE is not supported by the $e engine" $CLICKHOUSE_CLIENT -q "ALTER TABLE $t MODIFY SQL SECURITY NONE"

    echo "-- $e: SQL SECURITY INVOKER removes the definer"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE $t MODIFY SQL SECURITY INVOKER"
    $CLICKHOUSE_CLIENT -q "DROP USER ${u}_${e}_2" && echo "dropped"

    echo "-- $e: DROP TABLE releases the definer"
    # The definer of an ephemeral user is stored as a copy, which is removed when no table uses it any more.
    $CLICKHOUSE_CLIENT -q "ALTER TABLE $t MODIFY SQL SECURITY DEFINER DEFINER = ${u}_${e}_3"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.users WHERE name = '${u}_${e}_3:definer'"
    $CLICKHOUSE_CLIENT -q "DROP TABLE $t SYNC"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.users WHERE name = '${u}_${e}_3:definer'"
    $CLICKHOUSE_CLIENT -q "DROP USER ${u}_${e}_3" && echo "dropped"
done

for e in $message_engines; do
    echo "-- $e: a definer is refused with a schema from the named collection"
    $CLICKHOUSE_CLIENT -q "
        CREATE NAMED COLLECTION ${nc}_${e} AS ${connection[$e]}, format_schema_source = 'query', ${schema_setting[$e]} = 'SELECT 1'"
    expect_error BAD_ARGUMENTS "schema from the named collection" $CLICKHOUSE_CLIENT --enable_pulsar 1 -q "
        $(create_table "$e" "${e}_nc1" "(${nc}_${e})" "DEFINER = ${u}_${e}_4 SQL SECURITY DEFINER")"

    echo "-- $e: ALTER cannot add a definer when the schema comes from the named collection"
    $CLICKHOUSE_CLIENT --enable_pulsar 1 -q "$(create_table "$e" "${e}_nc1" "(${nc}_${e})" "")"
    expect_error BAD_ARGUMENTS "schema from the named collection" $CLICKHOUSE_CLIENT -q "
        ALTER TABLE ${e}_nc1 MODIFY SQL SECURITY DEFINER DEFINER = ${u}_${e}_4"
    $CLICKHOUSE_CLIENT -q "DROP TABLE ${e}_nc1 SYNC"

    echo "-- $e: a schema in the table definition wins over the named collection"
    $CLICKHOUSE_CLIENT --enable_pulsar 1 -q "
        $(create_table "$e" "${e}_nc2" "(${nc}_${e})" "SETTINGS format_schema = 'SELECT 2' DEFINER = ${u}_${e}_4 SQL SECURITY DEFINER")"
    has_definer "${e}_nc2" "${u}_${e}_4"
    $CLICKHOUSE_CLIENT -q "DROP TABLE ${e}_nc2 SYNC"
done

echo "-- S3Queue: a settings alter cannot be combined with MODIFY SQL SECURITY"
$CLICKHOUSE_CLIENT -q "$(create_table S3Queue S3Queue_t "" "")"
$CLICKHOUSE_CLIENT -q "ALTER TABLE S3Queue_t MODIFY SETTING polling_min_timeout_ms = 1234"
$CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = currentDatabase() AND table = 'S3Queue_t' AND name = 'polling_min_timeout_ms'"
expect_error SUPPORT_IS_DISABLED "cannot be combined with other alters" $CLICKHOUSE_CLIENT -q "
    ALTER TABLE S3Queue_t MODIFY SQL SECURITY INVOKER, MODIFY SETTING polling_min_timeout_ms = 1"
