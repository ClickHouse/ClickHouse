#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# The default of a column is computed later without the user, so `RESTORE` checks the rights for the objects that the
# defaults in the backup read, as `CREATE` does. It does not analyze the defaults, so these objects need not exist.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
policy="policy_${CLICKHOUSE_TEST_UNIQUE_NAME}"
udf="udf_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} <<EOL
SET allow_deprecated_error_prone_window_functions = 1;
SET enable_time_series_table = 1;
CREATE TABLE $db.src (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.src VALUES (1, 'secret');
CREATE DICTIONARY $db.d (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '$db' TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE $db.j (id UInt64, value String, other String) ENGINE = Join(ANY, LEFT, id);
INSERT INTO $db.j VALUES (1, 'secret', 'other');
CREATE TABLE $db.t_dict (id UInt64, v String DEFAULT dictGetString('$db.d', 'value', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_dict_identifier (id UInt64, v String DEFAULT dictGetString($db.d, 'value', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_dict_existing (id UInt64, v String DEFAULT dictGetString('$db.d', 'value', id)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t_dict_existing VALUES (1, 'a');
CREATE TABLE $db.t_join (id UInt64, v String DEFAULT joinGet('$db.j', 'value', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_time_series ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(joinGet('$db.j', 'value', toUInt64(1))));
CREATE TABLE $db.t_join_folded (id UInt64, v String DEFAULT joinGet(concat('$db', '.j'), 'value', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_join_alias (id UInt64, v String DEFAULT joinGet(arrayElement(['$db.j'] AS names, length(names)), 'value', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_has_column (id UInt64, v UInt8 DEFAULT hasColumnInTable(currentDatabase(), 'src', 'value')) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_unqualified (id UInt64, v String DEFAULT joinGet('j', 'value', id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.ids (id UInt64) ENGINE = Set;
CREATE TABLE $db.t_in (id UInt64, v UInt8 DEFAULT id IN $db.ids) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.ids_alias ENGINE = Alias('$db', 'ids');
CREATE TABLE $db.t_in_alias (id UInt64, v UInt8 DEFAULT id IN $db.ids_alias) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.ids_mt (id UInt64, m UInt64 MATERIALIZED id + 1) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_in_mt (id UInt64, v UInt8 DEFAULT id IN $db.ids_mt) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_in_column (id UInt64, n Nested(v UInt64), v UInt8 DEFAULT id IN n.v) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.nb_src (ngram String, class_id UInt32, count UInt64) ENGINE = MergeTree ORDER BY ngram;
CREATE DICTIONARY $db.nb (ngram String, class_id UInt32 DEFAULT 0, count UInt64 DEFAULT 0) PRIMARY KEY ngram SOURCE(CLICKHOUSE(DB '$db' TABLE 'nb_src')) LAYOUT(NAIVE_BAYES(class_attribute 'class_id' n 1 mode 'token')) LIFETIME(0);
CREATE TABLE $db.t_bayes (text String, cls UInt32 DEFAULT naiveBayesClassifier('$db.nb', text)) ENGINE = MergeTree ORDER BY text;
CREATE TABLE $db.t_ai (x String, y String DEFAULT aiGenerate(x)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_plain (id UInt64, v String DEFAULT concat('id ', toString(id)), d Int64 MATERIALIZED runningDifference(id)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.t_compose (a Array(UInt64), v Array(UInt64) DEFAULT arrayMap(plus(_, 1) | multiply(_, 2), a)) ENGINE = MergeTree ORDER BY a;
CREATE TABLE $db.t_lambda (x UInt64, y UInt64 DEFAULT arraySum(arrayMap((a -> a + 1) AS f, [x])) + f(x)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_lambda_builtin (x UInt64, y UInt64 DEFAULT arraySum(arrayMap((a -> a + 1) AS getMacro, [x])) + getMacro(x) + arraySum(arrayMap(getMacro, [x]))) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_lambda_hidden (x UInt64, y String DEFAULT toString(arrayMap(b -> arrayMap((a -> a + 1) AS getMacro, [b]), [x])) || getMacro('test')) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_centroids (vec Array(Float64), c UInt32 DEFAULT assignCentroid(vec, CAST([[0., 0.], [1., 2.]], 'Array(Array(Float64))'))) ENGINE = MergeTree ORDER BY vec;
CREATE TABLE $db.t_centroids_alias (vec Array(Float64), centers Array(Array(Float64)) ALIAS [[0., 0.], [1., 2.]], c UInt32 DEFAULT assignCentroid(vec, centers)) ENGINE = MergeTree ORDER BY vec;
CREATE TABLE $db.t_lambda_nested (x UInt64, y Array(UInt64) DEFAULT arrayMap(x -> arraySum(arrayMap((a -> a + 1) AS f, [x])) + f(x), [x])) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_by_name (x UInt64, a Array(UInt64), y Array(UInt64) DEFAULT arrayMap(negate | abs, arrayPartialSort(x, a))) ENGINE = MergeTree ORDER BY x;
CREATE FUNCTION $udf AS a -> getMacro('test');
CREATE TABLE $db.t_macro_udf (x UInt64, y Array(String) DEFAULT arrayMap($udf, [x])) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_macro_compose (x UInt64, y Array(String) DEFAULT if(length(arrayMap(getMacro -> 1, [1])) = 1, arrayMap((a -> 'test') | getMacro, [x]), [])) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_macro (x UInt64, y String DEFAULT getMacro('test')) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_macro_public (x UInt64, y String DEFAULT getMacro('replica')) ENGINE = MergeTree ORDER BY x;
BACKUP TABLE $db.t_join_alias, TABLE $db.t_lambda_builtin, TABLE $db.t_lambda_hidden, TABLE $db.t_centroids_alias, TABLE $db.t_lambda_nested, TABLE $db.t_by_name, TABLE $db.t_macro_udf, TABLE $db.t_macro_compose, TABLE $db.t_lambda, TABLE $db.t_centroids, TABLE $db.t_macro, TABLE $db.t_macro_public, TABLE $db.t_dict, TABLE $db.t_dict_identifier, TABLE $db.t_dict_existing, TABLE $db.t_time_series, TABLE $db.t_compose, TABLE $db.t_join, TABLE $db.t_unqualified, TABLE $db.t_in, TABLE $db.t_in_alias, TABLE $db.t_in_mt, TABLE $db.t_in_column, TABLE $db.t_bayes, TABLE $db.t_ai, TABLE $db.t_join_folded, TABLE $db.t_has_column, TABLE $db.t_plain TO $backup FORMAT Null;
CREATE USER $user;
GRANT CREATE TABLE, SHOW TABLES, SHOW COLUMNS, INSERT ON $db.* TO $user;
GRANT TABLE ENGINE ON * TO $user;
GRANT CLUSTER ON *.* TO $user;
GRANT READ ON DISK TO $user;
EOL

function restore()
{
    echo "$1 AS $2${3:+ $3}"
    ${CLICKHOUSE_CLIENT} --user "$user" --enable_time_series_table 1 -q "RESTORE TABLE $db.$1 AS $db.$2 $3 FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ACCESS_DENIED"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = '$2'"
}

# Restores into a table that already exists.
function restore_into()
{
    echo "$1 INTO $2"
    ${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.$1 AS $db.$2 FROM $backup SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1 FORMAT Null" 2>&1 | grep -o -m1 "ACCESS_DENIED"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM $db.$2"
}

echo "--- no grants"
restore t_dict dict_1
restore t_dict_identifier dict_identifier_1
restore t_join join_1
# The inner tables of a `TimeSeries` table have defaults too.
restore t_time_series time_series_1
restore t_in in_1
restore t_bayes bayes_1
# A function can check a privilege when it is created.
restore t_ai ai_1
# `hasColumnInTable` checks the privilege only when it is executed.
restore t_has_column has_column_1
restore t_dict dict_2 "ON CLUSTER test_shard_localhost"
# A function that the settings of the session disable is not an obstacle.
restore t_plain plain_1
# A name on the right side of `IN` that is a column of the table itself reads no table.
restore t_in_column in_column_1
# The `f | g` operator is not a function.
restore t_compose compose_1
# A lambda function called by its alias is not a function that can be created later.
restore t_lambda lambda_1
restore t_lambda_nested lambda_nested_1
# The alias hides a function of the same name, but only inside of the lambda function where it is written.
restore t_lambda_builtin lambda_builtin_1
restore t_lambda_hidden lambda_hidden_1
# The second argument of `assignCentroid` names a dictionary only if it is not an array of centroids.
restore t_centroids centroids_1
restore t_centroids_alias centroids_alias_1
# `getMacro` requires a right to read a macro that is not public.
restore t_macro macro_1
restore t_macro_public macro_public_1
# A function can be called by its name only.
restore t_macro_udf macro_udf_1
restore t_macro_compose macro_compose_1
restore t_by_name by_name_1
# A default that the existing table already has is not created by the restore.
restore_into t_dict_existing t_dict_existing
restore_into t_dict_existing t_plain

# The columns that the function reads in an existing table are enough, as they are for `CREATE`.
echo "--- with grants for columns"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(id) ON $db.j TO $user"
restore t_join join_2
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(value) ON $db.j TO $user"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(id) ON $db.ids TO $user"
restore t_join join_2
restore t_in in_2
# The target of an `Alias` is read too.
${CLICKHOUSE_CLIENT} -q "REVOKE SELECT ON $db.ids FROM $user"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(id) ON $db.ids_alias TO $user"
restore t_in_alias in_alias_2
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(id) ON $db.ids TO $user"
restore t_in_alias in_alias_2
${CLICKHOUSE_CLIENT} -q "CREATE ROW POLICY $policy ON $db.ids USING id = 0 TO $user"
restore t_in_alias in_alias_3
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY $policy ON $db.ids"
# `IN` does not read the materialized columns of a table that is not a `Set`.
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(id) ON $db.ids_mt TO $user"
restore t_in_mt in_mt_2

echo "--- with grants"
${CLICKHOUSE_CLIENT} -q "GRANT dictGet ON $db.d TO $user"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON $db.j TO $user"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON $db.ids TO $user"
${CLICKHOUSE_CLIENT} -q "GRANT dictGet ON $db.nb TO $user"
restore t_dict dict_3
# The name of a dictionary or of a `Join` table can be an identifier.
restore t_dict_identifier dict_identifier_3
restore t_time_series time_series_3
restore t_bayes bayes_3
restore t_join join_3
restore t_in in_3
restore t_dict dict_4 "ON CLUSTER test_shard_localhost"
# A name without a database is resolved where the default is computed.
restore t_unqualified unqualified_1
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON *.* TO $user"
restore t_unqualified unqualified_2
restore t_macro macro_2
restore t_macro_udf macro_udf_2
restore t_macro_compose macro_compose_2
restore t_join_folded join_folded_2
restore t_join_alias join_alias_2
# A table is read in full when a default is computed, so a row policy would not be applied.
${CLICKHOUSE_CLIENT} -q "CREATE ROW POLICY $policy ON $db.j USING id = 0 TO $user"
restore t_join join_4
restore t_unqualified unqualified_3
# A name that is not a literal can be the name of any table.
restore t_join_folded join_folded_3
restore t_join_alias join_alias_3
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY $policy ON $db.j"
${CLICKHOUSE_CLIENT} <<EOL
INSERT INTO $db.dict_3 (id) VALUES (1);
INSERT INTO $db.join_3 (id) VALUES (1);
SELECT * FROM $db.dict_3;
SELECT * FROM $db.join_3;
EOL

echo "--- missing dictionary"
${CLICKHOUSE_CLIENT} <<EOL
DROP TABLE $db.t_dict;
DROP TABLE $db.t_dict_identifier;
DROP TABLE $db.t_dict_existing;
DROP TABLE $db.dict_3;
DROP TABLE $db.dict_identifier_3;
DROP TABLE $db.dict_4;
DROP DICTIONARY $db.d;
EOL
restore t_dict dict_5

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} -q "DROP FUNCTION $udf"

# A subquery cannot be checked. A function that does not exist can be created later and read anything, so it needs
# the rights for everything. `BACKUP` never writes them, so they are emulated by editing the metadata.
echo "--- edited backup"
dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

cat > "${dir}/limited.xml" <<EOL
<clickhouse>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
    <users>
        <default>
            <password/>
            <profile>default</profile>
            <quota>default</quota>
            <grants>
                <query>GRANT CREATE TABLE, SHOW TABLES, INSERT ON default.*</query>
                <query>GRANT dictGet, SELECT, SHOW COLUMNS ON *.*</query>
                <query>GRANT TABLE ENGINE ON *</query>
                <query>GRANT READ ON FILE</query>
            </grants>
        </default>
    </users>
</clickhouse>
EOL

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE t (x UInt64, v UInt64 DEFAULT sipHash64(x)) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t (x) VALUES (1);
    BACKUP TABLE t TO File('${dir}/backup/') FORMAT Null;
    " "${local_args[@]}"

cp "${dir}/backup/metadata/default/t.sql" "${dir}/t.sql.orig"

function edit_default()
{
    $CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/t.sql" --param_orig="${dir}/t.sql.orig" --param_expression="$1" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB')
            SELECT replaceOne(raw_blob, 'sipHash64(x)', {expression:String}) FROM file({orig:String}, 'RawBLOB')"
    grep -c -F "DEFAULT $1" "${dir}/backup/metadata/default/t.sql"
}

function restore_edited()
{
    $CLICKHOUSE_LOCAL -q "RESTORE TABLE t AS $1 FROM File('${dir}/backup/') FORMAT Null" "${local_args[@]}" "${@:2}" 2>&1 \
        | grep -o -m1 -E "THERE_IS_NO_DEFAULT_VALUE|ACCESS_DENIED"
    $CLICKHOUSE_LOCAL -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = '$1'" "${local_args[@]}"
}

edit_default 'sipHash64((SELECT 1))'
restore_edited restored_subquery

edit_default 'functionCreatedLater(x)'
restore_edited restored_limited --users_config="${dir}/limited.xml"
# It can also read a table without its row policy.
$CLICKHOUSE_LOCAL -q "CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id; CREATE ROW POLICY policy ON other USING id = 0 TO default" "${local_args[@]}"
restore_edited restored_policy
$CLICKHOUSE_LOCAL -q "DROP ROW POLICY policy ON other" "${local_args[@]}"
restore_edited restored_all
$CLICKHOUSE_LOCAL -q "SELECT x FROM restored_all" "${local_args[@]}"

# A table of an `Overlay` database is an alias of a table that can be hidden from the user.
echo "--- overlay"
sed 's/dictGet, SELECT, SHOW COLUMNS ON \*\.\*/SELECT, SHOW COLUMNS ON overlay.*/' "${dir}/limited.xml" > "${dir}/overlay.xml"
$CLICKHOUSE_LOCAL -q "
    CREATE DATABASE hidden;
    CREATE TABLE hidden.ids (id UInt64) ENGINE = Set;
    CREATE DATABASE overlay ENGINE = Overlay('hidden');
    " "${local_args[@]}"
edit_default 'x IN (overlay.ids)'
restore_edited restored_overlay --users_config="${dir}/overlay.xml"
edit_default "hasColumnInTable('overlay', 'ids', 'id')"
restore_edited restored_overlay --users_config="${dir}/overlay.xml"
restore_edited restored_overlay_all
