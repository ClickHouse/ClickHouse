#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE_1}"

# The creation of an Ordinary database emits a warning.
$CLICKHOUSE_CLIENT --send_logs_level=fatal --allow_deprecated_database_ordinary=1 -q "DROP DATABASE IF EXISTS ${DB}; CREATE DATABASE ${DB} ENGINE = Ordinary"

# A full-definition ATTACH is validated like CREATE.
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${DB}.t_direct (x UInt8, c0 UInt8 ALIAS c0) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${DB}.t_self (x UInt8, c0 Nullable(UInt8) ALIAS c0.null) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${DB}.t_mutual (x UInt8, c0 Nullable(UInt8) ALIAS c1.null, c1 Nullable(UInt8) ALIAS c0) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${DB}.t_dead (x Int32, a Int32 ALIAS if(0, b, 1), b Int32 ALIAS arraySum(arrayMap(z -> z + a, [2])), c Int32 ALIAS if(0, d, 1), d Int32 ALIAS q + ((x + c) AS q)) ENGINE = Memory; -- { serverError CYCLIC_ALIASES }"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB}"

# Emulates a stored table definition that CREATE would reject in a clickhouse-local data directory: a
# table is created, the columns of its stored definition are replaced with `$2`, and the next start loads it.
stored()
{
    $CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/05546_data" -q "CREATE TABLE $1 (x UInt8) ENGINE = Memory"
    $CLICKHOUSE_LOCAL --param_metadata="${CLICKHOUSE_TMP:?}/05546_data/metadata/default/$1.sql" --param_copy="${CLICKHOUSE_TMP:?}/05546_data.sql" --param_columns="$2" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
            SELECT replaceOne(raw_blob, '\`x\` UInt8', {columns:String}) FROM file({metadata:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
}

stored t_direct 'x UInt8, c0 UInt8 ALIAS c0'
stored t_self 'x UInt8, c0 Nullable(IPv6) ALIAS c0.null'
stored t_mutual 'x UInt8, c0 Nullable(UInt8) ALIAS c1.null, c1 Nullable(UInt8) ALIAS c0'
stored t_ok 'x UInt8, arr Array(UInt8), a Tuple(n Nullable(UInt8)) ALIAS tuple(x), b Nullable(UInt8) ALIAS a.n, c0 Array(UInt8) ALIAS arrayMap(c0 -> c0 * 2, arr)'
stored t_probe 'x UInt8, a UInt8 ALIAS t_probe.x, t_probe UInt8 ALIAS a, `n.a` UInt64 ALIAS length(n), `n.b` Array(UInt8)'
stored t_dead 'x Int32, a Int32 ALIAS if(0, b, 1), b Int32 ALIAS arraySum(arrayMap(z -> z + a, [2])), c Int32 ALIAS if(0, d, 1), d Int32 ALIAS q + ((x + c) AS q)'
stored t_own 'x UInt8, `n.s` Array(String), a UInt8 ALIAS t_own.x, b UInt8 ALIAS default.t_own.a, c UInt64 ALIAS length(t_own.n), d String ALIAS toString(tuple(t_own.*))'
stored t_sub 'x UInt8, s UInt8 ALIAS (SELECT max(x) FROM t_own)'

# A stored definition is not validated again, so the cycle is found when the column is read.
$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/05546_data" -m -q "
SELECT c0 FROM t_direct; -- { serverError CYCLIC_ALIASES }

SELECT c0 FROM t_self; -- { serverError CYCLIC_ALIASES }
SELECT if(0, c0, NULL), c0 FROM t_self; -- { serverError CYCLIC_ALIASES }
SELECT multiIf(0, c0, NULL), c0 FROM t_self; -- { serverError CYCLIC_ALIASES }
SELECT c5 FROM format(CSV, 'c0 Int32, c5 String ALIAS c5.size', '1'); -- { serverError CYCLIC_ALIASES }
CREATE TABLE r (x UInt8, k Nullable(IPv6)) ENGINE = Memory;
SELECT x, c0 AS k FROM t_self JOIN r USING (x, k) SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1; -- { serverError CYCLIC_ALIASES }
CREATE TABLE m (x UInt8, c0 Nullable(IPv6)) ENGINE = Merge(currentDatabase(), '^t_self$');
SELECT c0 FROM m; -- { serverError CYCLIC_ALIASES }

SELECT c0 FROM t_mutual; -- { serverError CYCLIC_ALIASES }

-- The \`ALIAS\` columns in the custom key are replaced with their expressions, which cannot terminate here.
SELECT count() FROM t_mutual SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_count = 2, parallel_replica_offset = 0,
    cluster_for_parallel_replicas = '', automatic_parallel_replicas_mode = 0, parallel_replicas_custom_key = 'c0', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError BAD_ARGUMENTS }

-- Not cycles.
INSERT INTO t_ok (x, arr) VALUES (3, [1, 2]);
SELECT a, b, c0 FROM t_ok;

-- \`t_probe.x\` and \`n\` first probe the columns \`t_probe\` and \`n.a\`, whose types do not match.
INSERT INTO t_probe (x, \`n.b\`) VALUES (7, [1, 2]);
SELECT t_probe FROM t_probe;
SELECT a FROM t_probe;
SELECT \`n.a\` FROM t_probe;

-- The cycles go through a branch of \`if\` that is not taken: \`b\` and \`d\` are resolved again after the error in that branch.
INSERT INTO t_dead (x) VALUES (7);
SELECT a, b FROM t_dead;
SELECT c, d FROM t_dead;

-- An expression can name its own table, whatever the query calls the table.
INSERT INTO t_own (x, \`n.s\`) VALUES (7, ['p', 'q']);
SELECT a, b, c, d FROM t_own;
SELECT a FROM t_own AS q;
SELECT l.a, r.b, l.c, r.c, r.d FROM t_own AS l JOIN t_own AS r ON l.x = r.x;
SELECT a, tuple(1)::Tuple(x UInt8) AS t_own FROM t_own;

-- The names from \`WITH\` are not visible in a subquery of an expression.
INSERT INTO t_sub (x) VALUES (1);
SELECT s FROM t_sub SETTINGS enable_scopes_for_with_statement = 0;
WITH 100 AS x SELECT s FROM t_sub SETTINGS enable_scopes_for_with_statement = 0;
WITH 100 AS x SELECT s FROM t_sub SETTINGS enable_scopes_for_with_statement = 1;

-- A stored table with a cycle can still be altered, backed up and restored, but no new cyclic column can be made from it.
ALTER TABLE t_self ADD COLUMN y UInt8 ALIAS x + 1;
ALTER TABLE t_self ADD COLUMN z Nullable(IPv6) ALIAS c0; -- { serverError CYCLIC_ALIASES }
CREATE TABLE t_copy AS t_mutual; -- { serverError CYCLIC_ALIASES }
BACKUP TABLE t_self TO Memory('05546') FORMAT Null;
RESTORE TABLE t_self AS t_restored FROM Memory('05546') FORMAT Null;
INSERT INTO t_restored (x) VALUES (1);
SELECT y FROM t_restored;
"
rm -rf "${CLICKHOUSE_TMP:?}/05546_data" "${CLICKHOUSE_TMP:?}/05546_data.sql"
