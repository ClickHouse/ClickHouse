#!/usr/bin/env bash
# Tags: long, no-shared-merge-tree
# no-shared-merge-tree: it records even a metadata-only ALTER in system.mutations

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RENAME COLUMN` through an Alias, raced by renames of the target, must fail with user errors only.
function race_rename()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS al; DROP TABLE IF EXISTS tgt;
        CREATE TABLE tgt (x UInt64, c UInt32) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE al ENGINE = Alias('tgt');
        INSERT INTO tgt SELECT number, number FROM numbers(100);"
    local through_alias="" direct=""
    for _ in {1..8}; do
        through_alias+="ALTER TABLE al RENAME COLUMN c TO b; ALTER TABLE al RENAME COLUMN b TO c;"
        direct+="ALTER TABLE tgt RENAME COLUMN c TO z; ALTER TABLE tgt RENAME COLUMN z TO c;"
    done
    # Two renames of one table can wait for each other's locks until the timeout, keep it short.
    $CLICKHOUSE_CLIENT --lock_acquire_timeout 1 --ignore-error -q "$through_alias" 2>&1 | grep -c 'LOGICAL_ERROR' &
    $CLICKHOUSE_CLIENT --lock_acquire_timeout 1 --ignore-error -q "$direct" > /dev/null 2>&1 &
    wait
    # Exactly one of `c`, `b` and `z` exists.
    $CLICKHOUSE_CLIENT -q "
        ALTER TABLE tgt RENAME COLUMN IF EXISTS b TO c;
        ALTER TABLE tgt RENAME COLUMN IF EXISTS z TO c;
        SELECT groupArray(name) FROM system.columns WHERE database = currentDatabase() AND table = 'tgt';
        SELECT count(), sum(c) FROM tgt;"
}

# A compound `ALTER` through an Alias must not keep an `IF NOT EXISTS` skip decided before a concurrent `ALTER` of the target dropped the column.
function race_add_rename()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS al; DROP TABLE IF EXISTS tgt;
        CREATE TABLE tgt (x UInt64, c UInt32) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE al ENGINE = Alias('tgt');
        INSERT INTO tgt SELECT number, number FROM numbers(100);"
    local through_alias="" direct=""
    for _ in {1..8}; do
        through_alias+="ALTER TABLE al ADD COLUMN IF NOT EXISTS c UInt32, RENAME COLUMN c TO d; ALTER TABLE al DROP COLUMN IF EXISTS d;"
        direct+="ALTER TABLE tgt DROP COLUMN IF EXISTS c; ALTER TABLE tgt ADD COLUMN IF NOT EXISTS c UInt32;"
    done
    $CLICKHOUSE_CLIENT --lock_acquire_timeout 1 --ignore-error -q "$through_alias" 2>&1 | grep -c 'LOGICAL_ERROR' &
    $CLICKHOUSE_CLIENT --lock_acquire_timeout 1 --ignore-error -q "$direct" > /dev/null 2>&1 &
    wait
    $CLICKHOUSE_CLIENT -q "
        ALTER TABLE al DROP COLUMN IF EXISTS d;
        ALTER TABLE tgt ADD COLUMN IF NOT EXISTS c UInt32;
        ALTER TABLE al ADD COLUMN IF NOT EXISTS c UInt32, RENAME COLUMN c TO d;
        SELECT has(groupArray(name), 'd') FROM system.columns WHERE database = currentDatabase() AND table = 'tgt';
        SELECT count() FROM tgt;"
}

# `DROP COLUMN IF EXISTS` through an Alias must not drop a column that a row policy of the alias reads, when a concurrent `ALTER` of the target adds it.
function race_drop_policy()
{
    local via=$1
    # `al2` is created before `al`, because an Alias of an existing Alias is refused.
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS al2; DROP TABLE IF EXISTS al; DROP TABLE IF EXISTS tgt;
        CREATE TABLE tgt (x UInt64) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE al2 ENGINE = Alias('al');
        CREATE TABLE al ENGINE = Alias('tgt');
        INSERT INTO tgt SELECT number FROM numbers(100);
        DROP ROW POLICY IF EXISTS p ON $via;
        CREATE ROW POLICY p ON $via USING c > 0 TO ALL;"
    local through_alias="" direct=""
    for _ in {1..32}; do
        through_alias+="ALTER TABLE $via DROP COLUMN IF EXISTS c;"
    done
    for i in {1..8}; do
        direct+="ALTER TABLE tgt ADD COLUMN c UInt32; ALTER TABLE tgt RENAME COLUMN c TO c$i;"
    done
    $CLICKHOUSE_CLIENT --lock_acquire_timeout 1 --ignore-error -q "$through_alias" > "$CLICKHOUSE_TMP/race_drop_policy_$via.log" 2>&1 &
    $CLICKHOUSE_CLIENT --lock_acquire_timeout 1 --ignore-error -q "$direct" > /dev/null 2>&1 &
    wait
    $CLICKHOUSE_CLIENT -q "
        SELECT '$via', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'tgt' AND command LIKE '%DROP COLUMN%';
        DROP ROW POLICY p ON $via;
        DROP TABLE al2;"
}

# `ADD ENUM VALUES` through an Alias must not be refused because a concurrent ALTER of the target made a new value the default.
function race_default()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS al; DROP TABLE IF EXISTS tgt;
        CREATE TABLE tgt (x UInt64, e Enum16('v0' = 0)) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE al ENGINE = Alias('tgt');"
    local through_alias="" direct=""
    for i in {1..12}; do
        through_alias+="ALTER TABLE al MODIFY COLUMN e ADD ENUM VALUES ('a$i' = $((1000 + i)));"
        direct+="ALTER TABLE tgt MODIFY COLUMN e Enum16('v0' = 0, 'd$i' = $i) DEFAULT 'd$i';"
    done
    $CLICKHOUSE_CLIENT --enable_shared_storage_snapshot_in_query 1 -q "$through_alias" &
    $CLICKHOUSE_CLIENT -q "$direct" &
    wait
    $CLICKHOUSE_CLIENT -q "
        SELECT type LIKE '%''d12'' = 12%', default_expression FROM system.columns
        WHERE database = currentDatabase() AND table = 'tgt' AND name = 'e';"
}

race_rename
race_add_rename
race_drop_policy al
race_drop_policy al2
race_default
