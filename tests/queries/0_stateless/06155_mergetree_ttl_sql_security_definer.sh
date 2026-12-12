#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-ordinary-database, no-shared-merge-tree
# Tag no-fasttest: runs longer than a new test may in the fast test
# Tag no-replicated-database: users are not replicated, so a definer exists on one replica only
# Tag no-ordinary-database: the definer of a table is tracked by its UUID
# Tag no-shared-merge-tree: the SQL SECURITY clause is supported by the MergeTree engines of this repository only

# The TTL of a MergeTree table with `SQL SECURITY DEFINER` reads other tables as the definer in merges and mutations.
# The probe rows are expired when inserted, so TTL merges are stopped until the definer has the access the case needs.

# Creation of a database with Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
u="u_${CLICKHOUSE_DATABASE}"
probes="(id UInt32, d DateTime DEFAULT now() - INTERVAL 2 DAY)"
probes_ttl="TTL d + INTERVAL 1 DAY WHERE id IN (SELECT id FROM ${db}.src)"
groups="(k UInt32, x UInt32, v UInt64, d DateTime DEFAULT now() - INTERVAL 2 DAY)"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "KILL MUTATION WHERE database = '${db}' SYNC FORMAT Null" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS ${u}_p1 ON ${db}.src" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS ${u}_p2 ON ${db}.src" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS ${db}.dict" 2>/dev/null
    for t in $($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '${db}'" 2>/dev/null); do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${db}.$t SYNC" 2>/dev/null
    done
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db}_ord SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${u}_def, ${u}_ins, ${u}_alt, ${u}_ord, ${u}_gone, ${u}_eph, '${u}_eph:definer', ${u}_ttl" 2>/dev/null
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

# Creates a table of 20 probe rows as the definer, two parts, with the TTL merges stopped.
create_probes()
{
    local name=$1
    local settings=$2
    $CLICKHOUSE_CLIENT --user "${u}_def" -q "
        CREATE TABLE $name $probes ENGINE = MergeTree ORDER BY id $probes_ttl
        SETTINGS ttl_only_drop_parts = 0, $settings DEFINER = CURRENT_USER SQL SECURITY DEFINER"
    $CLICKHOUSE_CLIENT -q "SYSTEM STOP TTL MERGES $name"
    $CLICKHOUSE_CLIENT --user "${u}_def" -q "INSERT INTO $name (id) SELECT number FROM numbers(10)"
    $CLICKHOUSE_CLIENT --user "${u}_def" -q "INSERT INTO $name (id) SELECT number + 10 FROM numbers(10)"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (id UInt32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO src VALUES (3), (7), (13);
    CREATE TABLE j (k UInt32, v UInt64) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO j VALUES (1, 100), (2, 200);
    CREATE USER ${u}_def, ${u}_ins, ${u}_alt, ${u}_ord;
    GRANT SELECT, INSERT, ALTER, OPTIMIZE, CREATE TABLE, DROP TABLE ON ${db}.* TO ${u}_def;
    GRANT TABLE ENGINE ON MergeTree TO ${u}_def;
"

echo "-- merges run the TTL as the definer"
create_probes t1 "min_bytes_for_wide_part = 0"
has_definer t1 "${u}_def"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_def"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.src FROM ${u}_def"
$CLICKHOUSE_CLIENT -q "SYSTEM START TTL MERGES t1"
expect_error ACCESS_DENIED "${db}.src" $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t1 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t1"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.src TO ${u}_def"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t1 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t1"

echo "-- with the row policies of the definer"
create_probes t2 "min_bytes_for_wide_part = 1000000000"
$CLICKHOUSE_CLIENT -q "
    CREATE ROW POLICY ${u}_p1 ON ${db}.src USING id != 7 TO ${u}_def;
    CREATE ROW POLICY ${u}_p2 ON ${db}.src USING 1 TO ALL EXCEPT ${u}_def;
    SYSTEM START TTL MERGES t2;
    OPTIMIZE TABLE t2 FINAL;
    SELECT groupArray(id) FROM (SELECT id FROM t2 WHERE id IN (3, 7, 13) ORDER BY id);
    DROP ROW POLICY ${u}_p1 ON ${db}.src;
    DROP ROW POLICY ${u}_p2 ON ${db}.src;
"

echo "-- dictGet runs as the definer"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dsrc (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO dsrc VALUES (3, 100), (7, 100), (13, 100);
    CREATE DICTIONARY dict (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'dsrc' DB '${db}')) LAYOUT(FLAT()) LIFETIME(0);
    GRANT dictGet ON ${db}.dict TO ${u}_def;
"
$CLICKHOUSE_CLIENT --user "${u}_def" -q "
    CREATE TABLE t12 $probes ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY WHERE dictGet('${db}.dict', 'v', toUInt64(id)) = 100
    SETTINGS ttl_only_drop_parts = 0, min_bytes_for_wide_part = 0 DEFINER = CURRENT_USER SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP TTL MERGES t12"
$CLICKHOUSE_CLIENT --user "${u}_def" -q "INSERT INTO t12 (id) SELECT number FROM numbers(10)"
$CLICKHOUSE_CLIENT --user "${u}_def" -q "INSERT INTO t12 (id) SELECT number + 10 FROM numbers(10)"
$CLICKHOUSE_CLIENT -q "REVOKE dictGet ON ${db}.dict FROM ${u}_def"
$CLICKHOUSE_CLIENT -q "SYSTEM START TTL MERGES t12"
expect_error ACCESS_DENIED "dictGet" $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t12 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t12"
$CLICKHOUSE_CLIENT -q "GRANT dictGet ON ${db}.dict TO ${u}_def"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t12 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t12"

echo "-- mutations run the TTL as the definer"
create_probes t3_compact "min_bytes_for_wide_part = 1000000000, materialize_ttl_recalculate_only = 0"
create_probes t3_wide "min_bytes_for_wide_part = 0, materialize_ttl_recalculate_only = 0"
create_probes t3_recalculate "min_bytes_for_wide_part = 0, materialize_ttl_recalculate_only = 1"
create_probes t3_compact_recalculate "min_bytes_for_wide_part = 1000000000, materialize_ttl_recalculate_only = 1"
# A column TTL rewrites only its column, and an UPDATE of a compact part rewrites all columns and recalculates a TTL without a target.
$CLICKHOUSE_CLIENT --user "${u}_def" -q "
    CREATE TABLE t3_column (id UInt32, d DateTime DEFAULT now() - INTERVAL 2 DAY, v UInt64 DEFAULT 1 TTL d + toIntervalDay(joinGet('${db}.j', 'v', toUInt32(1)) - 99))
    ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, materialize_ttl_recalculate_only = 0 DEFINER = CURRENT_USER SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT --user "${u}_def" -q "
    CREATE TABLE t3_recompress $probes ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(joinGet('${db}.j', 'v', toUInt32(1)) - 99) RECOMPRESS CODEC(ZSTD(1))
    SETTINGS min_bytes_for_wide_part = 1000000000 DEFINER = CURRENT_USER SQL SECURITY DEFINER"
for t in t3_column t3_recompress; do
    $CLICKHOUSE_CLIENT -q "SYSTEM STOP TTL MERGES $t"
    $CLICKHOUSE_CLIENT --user "${u}_def" -q "INSERT INTO $t (id) SELECT number FROM numbers(20)"
done
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.src FROM ${u}_def"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.j FROM ${u}_def"
for t in t3_compact t3_wide t3_recalculate t3_compact_recalculate t3_column t3_recompress; do
    mutation="MATERIALIZE TTL"
    [ $t = t3_recompress ] && mutation="UPDATE d = d WHERE 1"
    expect_error UNFINISHED ACCESS_DENIED $CLICKHOUSE_CLIENT -q "ALTER TABLE $t $mutation SETTINGS mutations_sync = 2"
    $CLICKHOUSE_CLIENT -q "KILL MUTATION WHERE database = currentDatabase() AND table = '$t' SYNC FORMAT Null"
    $CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM $t"
done
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.src TO ${u}_def"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.j TO ${u}_def"
create_probes t3_granted "min_bytes_for_wide_part = 0, materialize_ttl_recalculate_only = 0"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t3_granted MATERIALIZE TTL SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t3_granted"

echo "-- INSERT runs the TTL as the inserting user"
create_probes t4 "min_bytes_for_wide_part = 0"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${db}.t4 TO ${u}_ins"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.src FROM ${u}_def"
$CLICKHOUSE_CLIENT -q "INSERT INTO t4 (id) VALUES (100)" && echo "inserted"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.src TO ${u}_def"
expect_error ACCESS_DENIED "${db}.src" $CLICKHOUSE_CLIENT --user "${u}_ins" -q "INSERT INTO t4 (id) VALUES (101)"

echo "-- GROUP BY ... SET runs as the definer, the same as without one"
# An aggregate argument, and an assignment after the aggregation. Both are idempotent, so another TTL merge changes nothing.
for kind in argument assignment; do
    if [ $kind = argument ]; then set_part="v = max(joinGet('${db}.j', 'v', k))"; else set_part="v = greatest(max(v), joinGet('${db}.j', 'v', k) + 1)"; fi
    $CLICKHOUSE_CLIENT --user "${u}_def" -q "
        CREATE TABLE g_$kind $groups ENGINE = MergeTree ORDER BY (k, x) TTL d + INTERVAL 1 DAY GROUP BY k SET $set_part
        SETTINGS min_bytes_for_wide_part = 0 DEFINER = CURRENT_USER SQL SECURITY DEFINER"
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE g_${kind}_twin $groups ENGINE = MergeTree ORDER BY (k, x) TTL d + INTERVAL 1 DAY GROUP BY k SET $set_part
        SETTINGS min_bytes_for_wide_part = 0"
    for t in g_$kind g_${kind}_twin; do
        $CLICKHOUSE_CLIENT -q "SYSTEM STOP TTL MERGES $t"
        $CLICKHOUSE_CLIENT -q "INSERT INTO $t (k, x, v) VALUES (1, 1, 10), (1, 2, 20), (2, 1, 5), (2, 2, 6)"
    done
done
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.j FROM ${u}_def"
for kind in argument assignment; do
    $CLICKHOUSE_CLIENT -q "SYSTEM START TTL MERGES g_$kind"
    expect_error ACCESS_DENIED "${db}.j" $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE g_$kind FINAL"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM g_$kind"
done
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.j TO ${u}_def"
for kind in argument assignment; do
    $CLICKHOUSE_CLIENT -q "SYSTEM START TTL MERGES g_${kind}_twin"
    $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE g_$kind FINAL"
    $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE g_${kind}_twin FINAL"
    $CLICKHOUSE_CLIENT -q "
        SELECT groupArray((k, v)), groupArray((k, v)) = (SELECT groupArray((k, v)) FROM (SELECT k, v FROM g_${kind}_twin ORDER BY k))
        FROM (SELECT k, v FROM g_$kind ORDER BY k)"
done

echo "-- refusals"
expect_error BAD_ARGUMENTS "INVOKER" $CLICKHOUSE_CLIENT -q "CREATE TABLE t6 $probes ENGINE = MergeTree ORDER BY id SQL SECURITY INVOKER"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t6 $probes ENGINE = MergeTree ORDER BY id"
expect_error BAD_ARGUMENTS "INVOKER" $CLICKHOUSE_CLIENT -q "ALTER TABLE t6 MODIFY SQL SECURITY INVOKER"
expect_error ACCESS_DENIED "ALLOW SQL SECURITY NONE" $CLICKHOUSE_CLIENT --user "${u}_def" -q "
    CREATE TABLE t6_none $probes ENGINE = MergeTree ORDER BY id SQL SECURITY NONE"
expect_error ACCESS_DENIED "SET DEFINER" $CLICKHOUSE_CLIENT --user "${u}_def" -q "
    CREATE TABLE t6_other $probes ENGINE = MergeTree ORDER BY id DEFINER = ${u}_ins SQL SECURITY DEFINER"
expect_error NOT_IMPLEMENTED "cannot be combined" $CLICKHOUSE_CLIENT -q "ALTER TABLE t6 MODIFY DEFINER = ${u}_def, MODIFY COMMENT 'c'"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t6_immutable (id UInt32) ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(
        name = '06155_${db}',
        type = object_storage, object_storage_type = local, metadata_type = plain_rewritable,
        enable_hard_links = 0,
        path = '${CLICKHOUSE_DISKS_FILES}/06155/${db}/')"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t6_immutable MODIFY DEFINER = ${u}_def"
has_definer t6_immutable "${u}_def"
expect_error SUPPORT_IS_DISABLED "immutable disk" $CLICKHOUSE_CLIENT -q "ALTER TABLE t6_immutable ADD COLUMN c UInt8"

echo "-- writing the TTL needs the grants of the clause"
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${u}_ttl;
    GRANT SELECT, ALTER TTL, ALTER ADD COLUMN, ALTER MODIFY COLUMN ON ${db}.* TO ${u}_ttl;
    CREATE TABLE t13 (id UInt32, d DateTime, v UInt64) ENGINE = MergeTree ORDER BY id DEFINER = ${u}_def SQL SECURITY DEFINER;
    CREATE TABLE t13_none (id UInt32, d DateTime) ENGINE = MergeTree ORDER BY id SQL SECURITY NONE;
    CREATE TABLE t13_plain (id UInt32, d DateTime) ENGINE = MergeTree ORDER BY id;
"
expect_error ACCESS_DENIED "SET DEFINER" $CLICKHOUSE_CLIENT --user "${u}_ttl" -q "ALTER TABLE t13 MODIFY TTL d + INTERVAL 1 DAY"
expect_error ACCESS_DENIED "SET DEFINER" $CLICKHOUSE_CLIENT --user "${u}_ttl" -q "ALTER TABLE t13 ADD COLUMN c UInt8 TTL d + INTERVAL 1 DAY"
expect_error ACCESS_DENIED "SET DEFINER" $CLICKHOUSE_CLIENT --user "${u}_ttl" -q "ALTER TABLE t13 MODIFY COLUMN v UInt64 TTL d + INTERVAL 1 DAY"
expect_error ACCESS_DENIED "ALLOW SQL SECURITY NONE" $CLICKHOUSE_CLIENT --user "${u}_ttl" -q "ALTER TABLE t13_none MODIFY TTL d + INTERVAL 1 DAY"
$CLICKHOUSE_CLIENT --user "${u}_ttl" -q "ALTER TABLE t13_plain MODIFY TTL d + INTERVAL 1 DAY" && echo "modified"
$CLICKHOUSE_CLIENT --user "${u}_def" -q "ALTER TABLE t13 MODIFY TTL d + INTERVAL 1 DAY" && echo "modified"
$CLICKHOUSE_CLIENT -q "GRANT SET DEFINER ON ${u}_def TO ${u}_ttl"
$CLICKHOUSE_CLIENT --user "${u}_ttl" -q "ALTER TABLE t13 MODIFY TTL d + INTERVAL 2 DAY" && echo "modified"

echo "-- ALTER sets the definer of an existing table"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t7 $probes ENGINE = MergeTree ORDER BY id $probes_ttl SETTINGS ttl_only_drop_parts = 0, min_bytes_for_wide_part = 0;
    SYSTEM STOP TTL MERGES t7;
    INSERT INTO t7 (id) SELECT number FROM numbers(10);
    INSERT INTO t7 (id) SELECT number + 10 FROM numbers(10);
    ALTER TABLE t7 MODIFY DEFINER = ${u}_def;
    CREATE TABLE t7_full $probes ENGINE = MergeTree ORDER BY id;
    ALTER TABLE t7_full MODIFY SQL SECURITY DEFINER DEFINER = ${u}_def;
"
has_definer t7 "${u}_def"
has_definer t7_full "${u}_def"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.src FROM ${u}_def"
$CLICKHOUSE_CLIENT -q "DETACH TABLE t7"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE t7"
has_definer t7 "${u}_def"
expect_error ACCESS_DENIED "${db}.src" $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t7 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t7"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t7 MODIFY SQL SECURITY NONE"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t7 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t7"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${db}.src TO ${u}_def"

echo "-- a definer cannot be dropped while a table uses it"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t8 $probes ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t8 MODIFY DEFINER = ${u}_alt"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_alt"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t8 MODIFY SQL SECURITY NONE"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_alt" && echo "dropped"
$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE ${db}_ord ENGINE = Ordinary"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}_ord.t8 $probes ENGINE = MergeTree ORDER BY id DEFINER = ${u}_ord SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "RENAME TABLE ${db}_ord.t8 TO ${db}.t8_from_ordinary"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_ord"
$CLICKHOUSE_CLIENT -q "DROP TABLE t8_from_ordinary SYNC"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_ord" && echo "dropped"
$CLICKHOUSE_CLIENT -q "CREATE USER ${u}_gone"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}_ord.t11 (id UInt32) ENGINE = MergeTree ORDER BY id DEFINER = ${u}_gone SQL SECURITY DEFINER"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${db}_ord.t11 VALUES (1)"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${db}_ord.t11 VALUES (2)"
$CLICKHOUSE_CLIENT -q "ALTER TABLE ${db}_ord.t11 ADD COLUMN c UInt8"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_gone" && echo "dropped"
# A merge that runs no TTL expression does not need the definer.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE ${db}_ord.t11 FINAL SETTINGS optimize_throw_if_noop = 1"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM ${db}_ord.t11"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = '${db}_ord' AND table = 't11' AND active"

echo "-- ReplicatedMergeTree keeps the definer in the local metadata"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE r9 $probes ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_ttl_definer', 'r1') ORDER BY id $probes_ttl
    SETTINGS ttl_only_drop_parts = 0, min_bytes_for_wide_part = 0 DEFINER = ${u}_ins SQL SECURITY DEFINER;
    SYSTEM STOP TTL MERGES r9;
    INSERT INTO r9 (id) SELECT number FROM numbers(20);
"
expect_error HAVE_DEPENDENT_OBJECTS "" $CLICKHOUSE_CLIENT -q "DROP USER ${u}_ins"
$CLICKHOUSE_CLIENT -q "ALTER TABLE r9 MODIFY DEFINER = ${u}_def"
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_ins" && echo "dropped"
has_definer r9 "${u}_def"
$CLICKHOUSE_CLIENT -q "DETACH TABLE r9"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE r9"
has_definer r9 "${u}_def"
# The definer the table was created with cannot read the table the TTL reads.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE r9 FINAL SETTINGS alter_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM r9"

echo "-- DROP TABLE releases the definer"
for t in $($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND create_table_query LIKE '%DEFINER = ${u}_def %'"); do
    $CLICKHOUSE_CLIENT -q "DROP TABLE $t SYNC"
done
$CLICKHOUSE_CLIENT -q "DROP USER ${u}_def" && echo "dropped"
# The definer of an ephemeral user is stored as a copy, which is removed when no table uses it any more.
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${u}_eph IN memory;
    CREATE TABLE t10 (id UInt32) ENGINE = MergeTree ORDER BY id DEFINER = ${u}_eph SQL SECURITY DEFINER;
    CREATE TABLE r10 (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_ttl_definer_eph', 'r1') ORDER BY id
    DEFINER = ${u}_eph SQL SECURITY DEFINER;
    SELECT count() FROM system.users WHERE name = '${u}_eph:definer';
    DROP TABLE t10 SYNC;
    SELECT count() FROM system.users WHERE name = '${u}_eph:definer';
    DROP TABLE r10 SYNC;
    SELECT count() FROM system.users WHERE name = '${u}_eph:definer';
"
