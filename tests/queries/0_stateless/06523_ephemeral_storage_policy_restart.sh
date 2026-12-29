#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Issue #148026: A table persisting `storage_policy = '__<configured_disk>'`
# must still load cleanly after restart even when no `disk = '<configured_disk>'`
# table remains to pre-register `__<configured_disk>`.

mkdir -p "$CLICKHOUSE_TMP"
data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/data_${CLICKHOUSE_DATABASE}_148026_XXXXXX")
trap 'rm -rf "$data_dir"' EXIT

# Variant A: CREATE with `disk = 'default'`, persist `storage_policy = '__default'`,
# permanently detach the triggering table, then reopen.
$CLICKHOUSE_LOCAL --path "$data_dir/a" --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_trigger (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'default';
    CREATE TABLE db.t_poison (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__default';
    INSERT INTO db.t_poison VALUES (1), (2);
    DETACH TABLE db.t_trigger PERMANENTLY;
"
$CLICKHOUSE_LOCAL --path "$data_dir/a" --query "SELECT 'variant_a', x FROM db.t_poison ORDER BY x"

# Variant B: Failed CREATE leaks `__default` in the same process, persist `storage_policy = '__default'`, then reopen.
# Write stderr/stdout to a file instead of piping into `grep -m1` so `grep` cannot exit early
# and kill `clickhouse-local` with SIGPIPE before the subsequent CREATE/INSERT queries run.
$CLICKHOUSE_LOCAL --path "$data_dir/b" --ignore-error --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_fail (x Nullable(UInt8)) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'default', allow_nullable_key = 0;
    CREATE TABLE db.t_poison (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__default';
    INSERT INTO db.t_poison VALUES (42);
" > "$data_dir/b.log" 2>&1 || true
grep -o -m1 'ILLEGAL_COLUMN' "$data_dir/b.log"
$CLICKHOUSE_LOCAL --path "$data_dir/b" --query "SELECT 'variant_b', x FROM db.t_poison"

# Variant C: ALTER TABLE ... MODIFY SETTING storage_policy = '__default', then reopen.
$CLICKHOUSE_LOCAL --path "$data_dir/c" --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_alter (x UInt8) ENGINE = MergeTree ORDER BY x;
    ALTER TABLE db.t_alter MODIFY SETTING storage_policy = '__default';
    INSERT INTO db.t_alter VALUES (7);
"
$CLICKHOUSE_LOCAL --path "$data_dir/c" --query "
    SELECT 'variant_c', (SELECT x FROM db.t_alter), (SELECT storage_policy FROM system.tables WHERE database = 'db' AND name = 't_alter')
"

# Variant D: Direct `storage_policy = '__default'` on a fresh instance (MergeTree + isolated cold Log) + reopen.
$CLICKHOUSE_LOCAL --path "$data_dir/d" --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_direct (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__default';
    CREATE TABLE db.t_disk (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'default';
    CREATE TABLE db.t_log (x UInt8) ENGINE = Log SETTINGS storage_policy = '__default';
    INSERT INTO db.t_direct VALUES (10);
    INSERT INTO db.t_disk VALUES (20);
    INSERT INTO db.t_log VALUES (30);
"
$CLICKHOUSE_LOCAL --path "$data_dir/d" --query "
    SELECT 'variant_d_policy', name, storage_policy FROM system.tables WHERE database = 'db' ORDER BY name;
    SELECT 'variant_d_rows', (SELECT sum(x) FROM db.t_direct), (SELECT sum(x) FROM db.t_disk), (SELECT sum(x) FROM db.t_log);
"
$CLICKHOUSE_LOCAL --path "$data_dir/d_log" --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_log_cold (x UInt8) ENGINE = Log SETTINGS storage_policy = '__default';
    INSERT INTO db.t_log_cold VALUES (31);
"
$CLICKHOUSE_LOCAL --path "$data_dir/d_log" --query "SELECT 'variant_d_log_cold', x FROM db.t_log_cold"

# Variant E: Empty suffix, unknown disk, and registered inline custom disk must still fail with UNKNOWN_POLICY.
$CLICKHOUSE_LOCAL --path "$data_dir/e" --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_empty (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__';
" > "$data_dir/e1.log" 2>&1 || true
grep -o -m1 'UNKNOWN_POLICY' "$data_dir/e1.log"
$CLICKHOUSE_LOCAL --path "$data_dir/e" --query "
    CREATE TABLE db.t_missing (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__nonexistent_disk_148026';
" > "$data_dir/e2.log" 2>&1 || true
grep -o -m1 'UNKNOWN_POLICY' "$data_dir/e2.log"
mkdir -p "$data_dir/e_custom/db_disk"
$CLICKHOUSE_LOCAL --path "$data_dir/e_custom_data" --query "
    CREATE DATABASE db_custom ENGINE = Atomic SETTINGS disk = disk(name = 'custom_148026', type = 'local', path = '$data_dir/e_custom/db_disk/');
    SELECT 'variant_e_custom_disk', count() FROM system.disks WHERE name = 'custom_148026';
    CREATE TABLE db_custom.t_custom (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__custom_148026';
" -- --custom_local_disks_base_directory="$data_dir/e_custom/" > "$data_dir/e3.out" 2> "$data_dir/e3.err" || true
cat "$data_dir/e3.out"
grep -o -m1 'UNKNOWN_POLICY' "$data_dir/e3.err"

# Variant F: Named configured disk + explicitly configured `__*` policy must not be shadowed.
mkdir -p "$data_dir/f_disk_extra" "$data_dir/f_disk_other"
cat > "$data_dir/f_config.xml" <<EOF
<clickhouse>
    <storage_configuration>
        <disks>
            <disk_extra>
                <type>local</type>
                <path>$data_dir/f_disk_extra/</path>
            </disk_extra>
            <disk_other>
                <type>local</type>
                <path>$data_dir/f_disk_other/</path>
            </disk_other>
        </disks>
        <policies>
            <__disk_other>
                <volumes>
                    <main>
                        <disk>disk_extra</disk>
                    </main>
                </volumes>
            </__disk_other>
        </policies>
    </storage_configuration>
</clickhouse>
EOF

$CLICKHOUSE_LOCAL --config-file "$data_dir/f_config.xml" --path "$data_dir/f" --query "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t_trig (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'disk_extra';
    CREATE TABLE db.t_extra (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__disk_extra';
    CREATE TABLE db.t_cfg (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__disk_other';
    INSERT INTO db.t_extra VALUES (30);
    INSERT INTO db.t_cfg VALUES (50);
    DETACH TABLE db.t_trig PERMANENTLY;
"
$CLICKHOUSE_LOCAL --config-file "$data_dir/f_config.xml" --path "$data_dir/f" --query "
    SELECT 'variant_f_extra', x FROM db.t_extra;
    SELECT 'variant_f_cfg', x FROM db.t_cfg;
    SELECT 'variant_f_cfg_disks', disks FROM system.storage_policies WHERE policy_name = '__disk_other';
"
