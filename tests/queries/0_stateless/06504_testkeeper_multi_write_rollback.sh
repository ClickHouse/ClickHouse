#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A [Zoo]Keeper write transaction is all-or-nothing: when one of its operations fails, the operations
# before it are undone and the ones after it are not applied at all.
#
# `KeeperMap` turns one inserted block into one such transaction, with one `create` per row, and with
# `keeper_map_strict_mode = 1` the row of a key that is already there makes its own `create` fail:
# "If the key exists, and setting `keeper_map_strict_mode` is set to `true`, an exception is thrown"
# (docs/reference/engines/table-engines/special/keepermap.mdx, "Inserts"). The rows of the other keys
# are new, so without the undo they would stay behind as the applied part of a failed insert.
#
# The three tables differ only in which of the three keys is inserted beforehand (`kept_first` gets
# `k1`, `kept_second` gets `k2`, `kept_third` gets `k3`), and each one then gets the same three-row
# block. The engine builds the transaction out of an unordered container, so which position the
# failing `create` takes is not predictable from the query; over the three tables it takes each of
# the three positions, so one of them always has operations before the failure and one of them always
# has operations after it. Each table must keep exactly the row it started with: the key that was
# there keeps its old value, and no key of the failed insert is added.
#
# `implementation = testkeeper` runs the coordination service inside the process, so the test needs
# no external [Zoo]Keeper, no port and no shared namespace. That also means the whole test has to run
# in a single `clickhouse-local`: the service is gone with the process. `--ignore-error` is what lets
# the queries after a failing insert still run; the failure itself is read back as the name of its
# error code and the number of times it was raised, not from the message, which is discarded.

config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
cat > "$config" <<EOF
<clickhouse>
    <keeper_map_path_prefix>/${CLICKHOUSE_TEST_UNIQUE_NAME}</keeper_map_path_prefix>
    <zookeeper>
        <implementation>testkeeper</implementation>
    </zookeeper>
</clickhouse>
EOF

${CLICKHOUSE_LOCAL} --config-file="$config" \
    --path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_d" --ignore-error --query "
    SET keeper_map_strict_mode = 1;

    CREATE TABLE kept_first (key String, value UInt64) ENGINE = KeeperMap('/kept_first') PRIMARY KEY key;
    CREATE TABLE kept_second (key String, value UInt64) ENGINE = KeeperMap('/kept_second') PRIMARY KEY key;
    CREATE TABLE kept_third (key String, value UInt64) ENGINE = KeeperMap('/kept_third') PRIMARY KEY key;

    INSERT INTO kept_first VALUES ('k1', 1);
    INSERT INTO kept_second VALUES ('k2', 2);
    INSERT INTO kept_third VALUES ('k3', 3);

    INSERT INTO kept_first VALUES ('k1', 11), ('k2', 12), ('k3', 13);
    INSERT INTO kept_second VALUES ('k1', 21), ('k2', 22), ('k3', 23);
    INSERT INTO kept_third VALUES ('k1', 31), ('k2', 32), ('k3', 33);

    SELECT 'kept_first', key, value FROM kept_first ORDER BY key;
    SELECT 'kept_second', key, value FROM kept_second ORDER BY key;
    SELECT 'kept_third', key, value FROM kept_third ORDER BY key;
    SELECT 'failed inserts', name, value FROM system.errors WHERE name = 'KEEPER_EXCEPTION';
" 2>/dev/null

rm -f "$config"
rm -rf "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_d"
