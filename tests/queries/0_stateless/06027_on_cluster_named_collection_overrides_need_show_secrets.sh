#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Replacing a key stored in a named collection requires `SHOW NAMED COLLECTIONS SECRETS` on it. The hosts of
# `ON CLUSTER` cannot know which keys the collection of the initiator stores, so there any key passed with the
# collection, and any `SETTINGS` of an engine that takes a collection, requires it.

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS url = 'http://localhost:11111/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv', format = 'TSV';
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT TABLE ENGINE ON URL TO $user;
    GRANT READ, WRITE ON URL TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT NAMED COLLECTION ON $nc TO $user;"

# Prints the missing grant or whether the table was created.
create_table()
{
    local label=$1 engine=$2
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
            CREATE TABLE $db.t $on_cluster (x UInt32) ENGINE = $engine FORMAT Null" 2>&1 \
            | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/")
        echo "$label, $where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'")}"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
    done
}

create_all()
{
    create_table "a stored key" "URL($nc, url = 'http://localhost:11111/other.tsv')"
    create_table "a key that is not stored" "URL($nc, compression_method = 'none')"
    create_table "settings" "URL($nc) SETTINGS input_format_tsv_crlf_end_of_line = 1"
}

echo "without SHOW NAMED COLLECTIONS SECRETS"
create_all

echo "with SHOW NAMED COLLECTIONS SECRETS"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc TO $user"
create_all
