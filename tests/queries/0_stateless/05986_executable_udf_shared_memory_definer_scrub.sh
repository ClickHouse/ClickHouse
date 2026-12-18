#!/usr/bin/env bash
# Tags: no-darwin

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

shm_function shm_echo executable_pool '<pool_size>1</pool_size><shared_memory_size>65536</shared_memory_size>' shm_udf.py | shm_functions

scrubbed="SELECT sum(value) FROM system.events WHERE event = 'ExecutableUDFSharedMemoryScrubbedBytes';"
read_view="SELECT result FROM definer_test.v"
shm_local_listening "
    CREATE DATABASE definer_test ENGINE = Memory;
    CREATE USER view_owner IDENTIFIED WITH no_password;
    CREATE USER second_reader IDENTIFIED WITH no_password;
    CREATE VIEW definer_test.v DEFINER = view_owner SQL SECURITY DEFINER AS
        SELECT shm_echo(number) AS result FROM numbers(1);
    GRANT SELECT ON definer_test.v TO second_reader;
    $(shm_as_user other "$read_view")
    $(shm_as_user other "$read_view")
    $scrubbed
    $(shm_as_user second_reader "$read_view")
    $scrubbed
    $(shm_as_user second_reader "$read_view")
    $scrubbed
"
