#!/usr/bin/env bash

# The result of an invalidate query is not always a full column: a column of a `MergeTree` table with many default
# values is read as a sparse column. The result was written to text by the serialization of the type, which works only
# with a full column, and the first periodic check of the dictionary ended in a segmentation fault.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# 127.0.0.2 is not a local address for the dictionary source, so the invalidate query of `dict_remote` is sent
# through `RemoteQueryExecutor`, like for a source on another server.

# A local source runs the invalidate query in the default database of its user, not in `DB`, so the table is qualified.
$CLICKHOUSE_CLIENT --query "
CREATE TABLE dict_src (id UInt64, val String, tag String, pair Tuple(String, UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO dict_src SELECT number, 'v' || number, if(number = 0, 'first', ''), (if(number = 0, 'first', ''), 0) FROM numbers(1000);

-- The column \`tag\` and the elements of the tuple \`pair\` are sparse.
SELECT column, serialization_kind = 'Sparse' OR has(subcolumns.serializations, 'Sparse') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'dict_src' AND active AND column IN ('tag', 'pair') ORDER BY column;

CREATE DICTIONARY dict_local (id UInt64, val String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'dict_src' INVALIDATE_QUERY 'SELECT tag FROM $CLICKHOUSE_DATABASE.dict_src LIMIT 1'))
LAYOUT(FLAT())
LIFETIME(1);

CREATE DICTIONARY dict_local_tuple (id UInt64, val String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'dict_src' INVALIDATE_QUERY 'SELECT pair FROM $CLICKHOUSE_DATABASE.dict_src LIMIT 1'))
LAYOUT(FLAT())
LIFETIME(1);

CREATE DICTIONARY dict_remote (id UInt64, val String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST '127.0.0.2' PORT tcpPort() USER 'default' DB currentDatabase() TABLE 'dict_src' INVALIDATE_QUERY 'SELECT tag FROM dict_src LIMIT 1'))
LAYOUT(FLAT())
LIFETIME(1);

SELECT dictGet('dict_local', 'val', toUInt64(1)), dictGet('dict_local_tuple', 'val', toUInt64(1)), dictGet('dict_remote', 'val', toUInt64(1));
"

function wait_until()
{
    local deadline=$((SECONDS + 60))
    while [ "$($CLICKHOUSE_CLIENT --query "$1")" != "1" ] && [ $SECONDS -lt $deadline ]
    do
        sleep 1
    done
}

DICT_INFO="FROM system.dictionaries WHERE database = currentDatabase()"

# The first periodic check always reloads: there is no previous response of the invalidate query to compare with.
# The reloaded dictionary is a new object, so its \`query_count\` is 0 again (the \`dictGet\` above made it 1).
wait_until "SELECT sum(query_count) = 0 $DICT_INFO"

$CLICKHOUSE_CLIENT --query "
SELECT name, status, query_count, last_exception $DICT_INFO ORDER BY name;
SELECT dictGet('dict_local', 'val', toUInt64(2)), dictGet('dict_local_tuple', 'val', toUInt64(2)), dictGet('dict_remote', 'val', toUInt64(2));
"
