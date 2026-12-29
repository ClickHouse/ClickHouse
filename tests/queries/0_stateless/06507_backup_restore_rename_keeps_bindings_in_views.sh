#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# BACKUP and RESTORE of a database under a new name rename the tables in the views of another database.
# A column or a string on the right side of an IN is not a table, so every view returns 1 before and after.
# `a` is dropped before the last queries, so a view that still reads one of its tables fails.

function results()
{
    local query="SELECT '$1'"
    for view in not_in_v global_in_v path_in_v string_in_v table_in_v param_v; do
        query+=", (SELECT r FROM $1.${view})"
    done
    echo "${query};"
}

${CLICKHOUSE_LOCAL} -m -q "
    CREATE DATABASE a ENGINE = Atomic;
    CREATE DATABASE ext ENGINE = Atomic;
    CREATE TABLE a.arr (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO a.arr VALUES (5);
    CREATE VIEW a.param AS SELECT {n:UInt64} AS x;
    CREATE VIEW ext.not_in_v AS SELECT NOT (1 NOT IN a.arr) AS r FROM (SELECT [1] AS arr) AS a;
    CREATE VIEW ext.global_in_v AS SELECT 1 GLOBAL IN a.arr AS r FROM (SELECT [1] AS arr) AS a;
    CREATE VIEW ext.path_in_v AS SELECT 1 IN a.n.arr AS r FROM (SELECT tuple([1])::Tuple(arr Array(UInt64)) AS n) AS a;
    CREATE VIEW ext.string_in_v AS SELECT 'a.arr' IN 'a.arr' AS r;
    CREATE VIEW ext.table_in_v AS SELECT 5 IN a.arr AS r;
    CREATE VIEW ext.param_v AS SELECT x AS r FROM a.param(n = 1);
    CREATE VIEW ext.remote_v (r UInt64) AS SELECT x AS r FROM remote('127.0.0.2', view(SELECT x FROM a.arr));
    $(results ext)

    BACKUP DATABASE a, DATABASE ext TO Memory('original') FORMAT Null;
    RESTORE DATABASE a AS b, DATABASE ext AS restored FROM Memory('original') FORMAT Null;
    BACKUP DATABASE a AS c, DATABASE ext AS backed_up TO Memory('renamed') FORMAT Null;
    RESTORE ALL FROM Memory('renamed') FORMAT Null;
    DROP DATABASE a;

    $(results restored)
    $(results backed_up)
    SELECT database, extract(create_table_query, 'view\\(.*') FROM system.tables WHERE (database = 'restored' OR database = 'backed_up') AND name = 'remote_v' ORDER BY database FORMAT TSVRaw;
"
