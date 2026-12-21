#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: SFTP requires libssh, which is not in the fast test build.
# no-replicated-database: that mode installs a replicated access storage, which widens `GRANT READ ON SFTP`
# to `READ` and `WRITE` (https://github.com/ClickHouse/ClickHouse/issues/111402), so the user would get
# the grant for the `SFTP` engine one step earlier than the test expects.

# The files of an SFTP server are read only with the `READ ON SFTP` grant, whatever the way to them is:
# the `sftp` and `sftpCluster` table functions and the `url` table function with an `sftp://` URL.
# A table with the `SFTP` engine is created only with the grant for this engine, which the `READ` and `WRITE`
# grants for the source give together, as for the engines of the other sources.
# The grants are checked before anything is sent to the server, also when the query needs only the structure.
# Nothing listens on the port of the URL, so a query that is let through fails to connect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06058_${CLICKHOUSE_DATABASE}"
url="sftp://reader@127.0.0.1:1/file.csv"

# The grant for the `url` table function does not open the way to an SFTP server.
${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO $user;
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT READ ON URL TO $user;
"

# Prints what a query of the user ends with: the grant that it lacks, the failure to connect, or success.
function run()
{
    local output
    if output=$(${CLICKHOUSE_CLIENT} --user "$user" --query "$2" 2>&1)
    then
        echo "$1: OK"
    else
        echo "$1: $(echo "$output" | grep -o -m1 "necessary to have the grant [A-Z ]* ON SFTP\|NETWORK_ERROR" || echo "unexpected: ${output:0:300}")"
    fi
}

function run_table_functions()
{
    run "sftp" "SELECT * FROM sftp('$url', 'CSV', 'x UInt8')"
    run "sftp, the structure is specified" "DESCRIBE TABLE sftp('$url', 'CSV', 'x UInt8')"
    run "sftp, the structure is inferred" "DESCRIBE TABLE sftp('$url', 'CSV')"
    run "url" "SELECT * FROM url('$url', 'CSV', 'x UInt8')"
    run "url, the structure is specified" "DESCRIBE TABLE url('$url', 'CSV', 'x UInt8')"
    run "url, the structure is inferred" "DESCRIBE TABLE url('$url', 'CSV')"
    run "sftpCluster" "SELECT * FROM sftpCluster('test_shard_localhost', '$url', 'CSV', 'x UInt8')"
    run "sftpCluster, the structure is inferred" "DESCRIBE TABLE sftpCluster('test_shard_localhost', '$url', 'CSV')"
}

function run_table_engine()
{
    run "SFTP table engine" "CREATE TABLE ${CLICKHOUSE_DATABASE}.sftp_table (x UInt8) ENGINE = SFTP('$url', 'CSV')"
    run "SFTP table engine, the structure is inferred" "CREATE TABLE ${CLICKHOUSE_DATABASE}.sftp_table_inferred ENGINE = SFTP('$url', 'CSV')"
}

echo "--- Without the grants"
run_table_functions
run_table_engine

echo "--- With READ ON SFTP"
${CLICKHOUSE_CLIENT} --query "GRANT READ ON SFTP TO $user"
run_table_functions
run_table_engine

echo "--- With READ, WRITE ON SFTP"
${CLICKHOUSE_CLIENT} --query "GRANT WRITE ON SFTP TO $user"
run_table_engine

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.sftp_table;
    DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.sftp_table_inferred;
    DROP USER IF EXISTS $user;
"
