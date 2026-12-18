#!/usr/bin/env bash
# Tags: no-darwin

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

pool='<pool_size>1</pool_size><shared_memory_size>65536</shared_memory_size>'
{
    shm_function shm_partition executable_pool "$pool<deterministic>true</deterministic>" shm_udf.py
    shm_function shm_secondary executable_pool "$pool" shm_udf.py
} | shm_functions

scrubbed="SELECT sum(value) FROM system.events WHERE event = 'ExecutableUDFSharedMemoryScrubbedBytes';"

function insert_as_user()
{
    echo "INSERT INTO FUNCTION url('http://127.0.0.1:' || toString(getServerPort('http_port'))
        || '/?user=$1&async_insert=0&query=INSERT+INTO+borrower_test.p+FORMAT+TSV', TSV, 'n UInt64') VALUES ($2);"
}

echo '--- stored partition expression'
shm_local_listening "
    CREATE DATABASE borrower_test ENGINE = Memory;
    CREATE TABLE borrower_test.p (n UInt64) ENGINE = MergeTree PARTITION BY shm_partition(n) ORDER BY tuple();
    CREATE USER second_reader IDENTIFIED WITH no_password;
    GRANT INSERT ON borrower_test.p TO other, second_reader;
    $(insert_as_user other 1)
    $scrubbed
    $(insert_as_user second_reader 2)
    $scrubbed
    SELECT count() FROM borrower_test.p;
"

# Pass the bound TCP address through a view parameter so `remote` receives a string literal.
read_forwarded="SELECT result FROM borrower_test.forwarded(addr = ''127.0.0.1:'' || toString(getServerPort(''tcp_port'')))"

echo '--- secondary queries under one cluster account'
shm_local_listening "
    SYSTEM START LISTEN TCP;
    CREATE DATABASE borrower_test ENGINE = Memory;
    CREATE USER second_reader IDENTIFIED WITH no_password;
    CREATE VIEW borrower_test.worker SQL SECURITY INVOKER AS SELECT shm_secondary(number) AS result FROM numbers(1);
    CREATE VIEW borrower_test.forwarded SQL SECURITY INVOKER AS
        SELECT result FROM remote({addr:String}, borrower_test.worker)
        SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0;
    GRANT SELECT ON borrower_test.forwarded TO second_reader;
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO other, second_reader;
    $(shm_as_user other "$read_forwarded")
    $scrubbed
    $(shm_as_user second_reader "$read_forwarded")
    $scrubbed
" --tcp_port 0
