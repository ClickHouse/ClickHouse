#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: needs S3 (MinIO) and Avro.
# Tag no-replicated-database: without enable_read_write_grants, replicated access storage drops grant filters

# An Iceberg table function allowed only by a source grant with a filter, such as READ ON S3('<dir>/.*'), checks the
# grant for each file that it reads or writes, including the files that the metadata names in another directory or bucket.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
URL="http://localhost:11111/test/$DIR"
USER_DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
user="u_06074_${CLICKHOUSE_DATABASE}"
rm -rf "$USER_DIR"

# Prints the result of a query, or the name of its error.
run()
{
    local out
    if out=$($CLICKHOUSE_CLIENT "$@" 2>&1); then
        if [ -n "$out" ]; then echo "$out"; fi
    else
        local name
        name=$(grep -m1 '^Code: ' <<< "$out" | grep -oE '\([A-Z][A-Z0-9_]+\)' | tail -1 | tr -d '()')
        echo "${name:-unknown error}"
    fi
}

# Prints the file that the source grant refused, relative to the test directory.
denied_file() { $CLICKHOUSE_CLIENT "$@" 2>&1 | grep -m1 -oE "for the file '[^']*'" | sed "s#'.*$DIR/#'#"; }

# Prints the latest metadata file of the table $1.
latest_metadata()
{
    $CLICKHOUSE_CLIENT -q "SELECT * FROM s3(s3_conn, filename = '$DIR/$1/metadata/*.metadata.json', format = RawBLOB)
        ORDER BY toUInt64(extract(_file, '^v(\\d+)\\.')) DESC LIMIT 1 FORMAT RawBLOB"
}
write_object()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '$DIR/$1', format = RawBLOB)
        SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB"
}
# Prints the query that writes the result of `SELECT $2` to the object $1.
write_query()
{
    echo "INSERT INTO FUNCTION s3(s3_conn, filename = '$DIR/$1', format = RawBLOB) SETTINGS s3_truncate_on_insert = 1 SELECT $2;"
}
# Writes the metadata file $3 of the table $2: the metadata $1, edited by the Python code $4 on `m`.
edit_metadata()
{
    python3 -c "
import json, sys
m = json.load(sys.stdin)
$4
print(json.dumps(m))" <<< "$1" | write_object "$2/metadata/$3"
}
# Prints the queries that create the table t_$1 in the directory $2 and insert a row.
create_table()
{
    echo "CREATE TABLE t_$1 (s String, n Int64) ENGINE = IcebergS3(s3_conn, filename = '$DIR/$2/');
        INSERT INTO t_$1 VALUES ('$1', length('$1'));"
}

# The setup stops at its first failed step: the reads below would read the files that it did not write.
set -e -o pipefail
{
    create_table secret secret
    create_table own mine/own
    create_table wpath mine/wpath
    create_table def mine/def
    create_table vip mine/vip
    create_table whint mine/whint
    echo "CREATE TABLE t_empty (s String, n Int64) ENGINE = IcebergS3(s3_conn, filename = '$DIR/mine/empty/');"
} | $CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1
secret_metadata=$(latest_metadata secret)
# Copies of `secret` inside the user's directory, which keep the files of `secret`.
edit_metadata "$secret_metadata" mine/escape v1.metadata.json "m['location'] = m['location'].replace('/$DIR/secret', '/$DIR/mine/escape')"
edit_metadata "$secret_metadata" mine/foreign v1.metadata.json "
m['location'] = m['location'].replace('/$DIR/secret', '/$DIR/mine/foreign')
for s in m['snapshots']:
    s['manifest-list'] = 's3://other-bucket-06074' + s['manifest-list'][s['manifest-list'].index('/$DIR/'):]"
# The same, at a key whose separator is escaped, and at one that is not.
for t in pct pctok; do
    sep=$([ "$t" = pct ] && echo '%2F' || echo '/')
    edit_metadata "$secret_metadata" "mine/$t" v1.metadata.json "
m['location'] = m['location'].replace('/$DIR/secret', '/$DIR/mine/$t')
for s in m['snapshots']:
    s['manifest-list'] = 's3://other-bucket-06074/$DIR/allowed$sep' + s['manifest-list'].rsplit('/', 1)[1]"
done
manifest_list=$(python3 -c "
import json, sys
m = json.load(sys.stdin)
print([s for s in m['snapshots'] if s['snapshot-id'] == m['current-snapshot-id']][0]['manifest-list'].rsplit('/', 1)[1])" <<< "$secret_metadata")
manifests=$($CLICKHOUSE_CLIENT -q "SELECT replaceRegexpOne(manifest_path, '.*/', '')
    FROM s3(s3_conn, filename = '$DIR/secret/metadata/$manifest_list', format = Avro, structure = 'manifest_path String')")
# The other files of the tables below: the manifest list of `secret`, files at the paths of its manifests, version hints.
{
    for t in m reloc uuid; do
        write_query "mine/$t/metadata/$manifest_list" "* FROM s3(s3_conn, filename = '$DIR/secret/metadata/$manifest_list', format = RawBLOB)"
    done
    for manifest in $manifests; do
        write_query "mine/reloc/metadata/$manifest" "'not a manifest\n'"
    done
    for t in vh vhgone; do
        write_query "mine/$t/metadata/version-hint.text" "'2\n'"
    done
} | $CLICKHOUSE_CLIENT
# The manifest list of `m` is inside, its manifests are not. Without the record counts in the summary, `count()` reads them.
edit_metadata "$secret_metadata" mine/m v1.metadata.json "
m['location'] = m['location'].replace('/$DIR/secret', '/$DIR/mine/m')
for s in m['snapshots']:
    s['manifest-list'] = s['manifest-list'].replace('/$DIR/secret/', '/$DIR/mine/m/')
    s['summary'] = {k: v for k, v in s['summary'].items() if not k.startswith('total-') and not k.startswith('added-')}"
# A copy that keeps the location, UUID and manifest list of `secret`, with that manifest list copied in: its paths
# resolve inside its own directory, where the files that its manifest list names are not manifests.
edit_metadata "$secret_metadata" mine/reloc v1.metadata.json "
for s in m['snapshots']:
    s['summary'] = {k: v for k, v in s['summary'].items() if not k.startswith('total-') and not k.startswith('added-')}"
# `mine/uuid` holds only the manifest list of `secret`.
uuid=$(python3 -c "import json, sys; print(json.load(sys.stdin)['table-uuid'])" <<< "$secret_metadata")
# `mine/vh` holds two metadata files of the empty table and a version hint that names the second one.
empty_metadata=$(latest_metadata mine/empty)
for v in 1 2; do
    edit_metadata "$empty_metadata" mine/vh "v$v.metadata.json" "m['location'] = m['location'].replace('/$DIR/mine/empty', '/$DIR/mine/vh')"
done
empty_uuid=$(python3 -c "import json, sys; print(json.load(sys.stdin)['table-uuid'])" <<< "$empty_metadata")

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user, ${user}_w, ${user}_s, ${user}_top, ${user}_r, ${user}_vh, ${user}_hint, ${user}_slash, ${user}_pct, ${user}_wh, ${user}_rel;
    CREATE USER $user;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
    GRANT READ, WRITE ON S3('$URL/mine/.*') TO $user;
    GRANT READ ON FILE('$USER_DIR/mine/.*') TO $user;
    CREATE USER ${user}_s;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_s;
    GRANT READ ON S3('$URL/mine/.*') TO ${user}_s;
    GRANT READ ON S3('$URL/secret/.*') TO ${user}_s;
    CREATE USER ${user}_top;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_top;
    GRANT READ ON S3('$URL/mine/own/[^/]*') TO ${user}_top;
    GRANT READ ON S3('$URL/mine/empty/[^/]*') TO ${user}_top;
    CREATE USER ${user}_vh;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_vh;
    GRANT READ ON S3('$URL/mine/vh/(metadata/(v2[.]metadata[.]json)?)?') TO ${user}_vh;
    CREATE USER ${user}_hint;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_hint;
    GRANT READ ON S3('$URL/mine/(vh|vhgone)/(metadata/version-hint[.]text)?') TO ${user}_hint;
    CREATE USER ${user}_slash;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_slash;
    GRANT READ ON S3('$URL/mine/own(/.*)?') TO ${user}_slash;
    GRANT READ ON S3('$URL/mine/def|$URL/mine/defmetadata/.*|$URL/mine/defdata/.*') TO ${user}_slash;
    GRANT READ ON FILE('$USER_DIR/mine/o%41wn(/.*)?') TO ${user}_slash;
    GRANT READ ON FILE('$USER_DIR/mine/def|$USER_DIR/mine/defmetadata/.*|$USER_DIR/mine/defdata/.*') TO ${user}_slash;
    CREATE USER ${user}_pct;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_pct;
    GRANT READ ON S3('$URL/mine/.*') TO ${user}_pct;
    GRANT READ ON S3('s3://other-bucket-06074/$DIR/allowed/.*') TO ${user}_pct;
    CREATE USER ${user}_rel;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user}_rel;
    GRANT READ ON FILE('$DIR/mine/.*') TO ${user}_rel;
    CREATE USER ${user}_w;
    GRANT CREATE TEMPORARY TABLE ON *.*, READ ON S3 TO ${user}_w;
    GRANT WRITE ON S3('$URL/mine/.*') TO ${user}_w;
    CREATE USER ${user}_r;
    GRANT CREATE TEMPORARY TABLE ON *.*, WRITE ON S3 TO ${user}_r;
    GRANT READ ON S3('$URL/mine/.*') TO ${user}_r;
    CREATE USER ${user}_wh;
    GRANT CREATE TEMPORARY TABLE ON *.*, READ ON S3 TO ${user}_wh;
    GRANT WRITE ON S3('$URL/mine/whint/(|metadata/|metadata/.*[.](json|avro)|data/.*)') TO ${user}_wh;"
set +e +o pipefail
as_user() { run --user "$user" "$@"; }
f() { echo "icebergS3('$URL/mine/$1/', 'test', 'testtest')"; }
fs() { echo "icebergS3('$URL/mine/$1/', 'test', 'testtest', 'Parquet', 's String, n Int64')"; }

echo '-- an unfiltered grant reads the table, and the metadata cache holds its manifest list and manifests'
run -q "SELECT s FROM icebergS3(s3_conn, filename = '$DIR/secret/')"
echo '-- a filtered grant reads its own table, also with a JOIN and through viewIfPermitted'
as_user -q "SELECT s FROM $(f own)"
# A JOIN keeps the function from its cluster variant, so the analyzer passes it a copy of the query context.
as_user -q "SET parallel_replicas_for_cluster_engines = 1; SELECT s FROM $(f own) JOIN (SELECT 'own' AS s) USING s"
as_user -q "SELECT s FROM viewIfPermitted(SELECT * FROM system.users ELSE $(f own))"
echo '-- the manifest list is in another directory'
as_user -q "SELECT s FROM $(f escape)"
run -q "SELECT s FROM icebergS3(s3_conn, filename = '$DIR/mine/escape/')"
echo '-- the manifest list is in another directory, which the grant also covers'
run --user "${user}_s" -q "SELECT s FROM $(f escape)"
echo '-- a grant without WRITE describes the table'
run --user "${user}_s" -q "DESCRIBE $(f own)"
echo '-- the grant covers only the files directly in the table directory'
run --user "${user}_top" -q "SELECT s FROM $(f own)"
run --user "${user}_top" --query_id "06074_top_${CLICKHOUSE_DATABASE}" -q "DESCRIBE $(f own)"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log; SELECT ProfileEvents['S3ListObjects'] FROM system.query_log
    WHERE query_id = '06074_top_${CLICKHOUSE_DATABASE}' AND type != 'QueryStart'"
# A table without a snapshot has only the metadata file.
run --user "${user}_top" -q "DESCRIBE $(f empty)"
echo '-- the grant covers the latest metadata file, but not the version hint or the older metadata file'
run --user "${user}_vh" -q "DESCRIBE $(f vh)"
run --user "${user}_vh" -q "DESCRIBE icebergS3('$URL/mine/vh/', 'test', 'testtest', SETTINGS iceberg_use_version_hint = 1)"
run --user "${user}_vh" -q "DESCRIBE icebergS3('$URL/mine/vh/', 'test', 'testtest', SETTINGS iceberg_metadata_table_uuid = '$empty_uuid')"
echo '-- the grant covers only the version hint, whose metadata file exists in one directory and not in the other'
for t in vh vhgone; do
    denied_file --user "${user}_hint" -q "DESCRIBE icebergS3('$URL/mine/$t/', 'test', 'testtest', SETTINGS iceberg_use_version_hint = 1)"
done
echo '-- the manifest list is in another bucket'
as_user -q "SELECT s FROM $(f foreign)"
echo '-- the manifest list is in another bucket that the grant covers, at a key that escapes its separator, and at one that does not'
run --user "${user}_pct" -q "SELECT s FROM $(f pct)"
run --user "${user}_pct" -q "SELECT s FROM $(f pctok)"
echo '-- the URI of the table without the trailing slash'
run --user "${user}_slash" -q "SELECT s FROM icebergS3('$URL/mine/own', 'test', 'testtest')"
run --user "${user}_slash" -q "SELECT s FROM icebergS3('$URL/mine/def', 'test', 'testtest')"
echo '-- the structure, with the manifest list in the cache'
as_user -q "DESCRIBE $(f escape)"
as_user -q "DESCRIBE viewIfPermitted(SELECT * FROM system.users ELSE $(f escape))"
echo '-- the manifests, in the cache'
as_user -q "SELECT count() FROM $(f m)"
as_user -q "SELECT min(n), max(n) FROM $(f m) SETTINGS optimize_trivial_min_max_query = 1"
echo '-- a copy with the location and UUID of the table, whose manifests are in the cache'
as_user -q "SELECT count() FROM $(f reloc)"
as_user -q "SELECT min(n), max(n) FROM $(f reloc) SETTINGS optimize_trivial_min_max_query = 1"
echo '-- the UUID of the table, whose latest metadata file is in the cache'
run --iceberg_metadata_staleness_ms 3600000 -q "SELECT count() FROM icebergS3(s3_conn, filename = '$DIR/secret/', SETTINGS iceberg_metadata_table_uuid = '$uuid')"
as_user --iceberg_metadata_staleness_ms 3600000 -q "DESCRIBE icebergS3('$URL/mine/uuid/', 'test', 'testtest', SETTINGS iceberg_metadata_table_uuid = '$uuid')"
as_user --iceberg_metadata_staleness_ms 3600000 -q "SELECT count() FROM icebergS3('$URL/mine/uuid/', 'test', 'testtest', SETTINGS iceberg_metadata_table_uuid = '$uuid')"
echo '-- through a cluster'
as_user -q "SELECT s FROM icebergS3Cluster('test_shard_localhost', '$URL/mine/escape/', 'test', 'testtest')"
echo '-- through a cluster whose nodes run as the cluster user'
as_user -q "SELECT s FROM icebergS3Cluster('test_shard_localhost', '$URL/mine/own/', 'test', 'testtest')"
pr_query_id="06074_pr_${CLICKHOUSE_DATABASE}"
as_user --query_id "$pr_query_id" -q "SELECT s FROM $(f own) SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2,
    cluster_for_parallel_replicas = 'test_shard_localhost', parallel_replicas_for_cluster_engines = 1, parallel_replicas_mode = 'read_tasks',
    parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log; SELECT count() FROM system.query_log WHERE initial_query_id = '$pr_query_id' AND NOT is_initial_query
    AND endsWith(log_comment, currentDatabase())"
echo '-- through a cluster with an interserver secret, whose nodes run as the user'
as_user -q "SELECT s FROM icebergS3Cluster('test_cluster_interserver_secret', '$URL/mine/own/', 'test', 'testtest')"
as_user -q "SELECT s FROM icebergS3Cluster('test_cluster_interserver_secret', '$URL/mine/escape/', 'test', 'testtest')"

echo '-- an insert into a table whose metadata names a data directory elsewhere'
edit_metadata "$(latest_metadata mine/wpath)" mine/wpath v100.metadata.json "
m.setdefault('properties', {})['write.data.path'] = m['location'].replace('/$DIR/mine/wpath', '/$DIR/outside')"
as_user --allow_insert_into_iceberg 1 -q "INSERT INTO FUNCTION $(f wpath) VALUES ('x', 1)"
run -q "SELECT count() FROM s3(s3_conn, filename = '$DIR/outside/**', format = One)"
echo '-- the same insert through viewIfPermitted, by a user whose READ grant has no filter'
run --user "${user}_w" --allow_insert_into_iceberg 1 -q "INSERT INTO FUNCTION viewIfPermitted(SELECT * FROM system.users ELSE $(f wpath)) VALUES ('x', 1)"
run -q "SELECT count() FROM s3(s3_conn, filename = '$DIR/outside/**', format = One)"
echo '-- the same insert into a table whose files are all in the directory: viewIfPermitted resolves the structure for a read, unless it is given'
run --user "${user}_w" --allow_insert_into_iceberg 1 -q "INSERT INTO FUNCTION viewIfPermitted(SELECT * FROM system.users ELSE $(f vip)) VALUES ('x', 1)"
run --user "${user}_w" --allow_insert_into_iceberg 1 -q "INSERT INTO FUNCTION viewIfPermitted(SELECT * FROM system.users ELSE $(fs vip)) VALUES ('x', 1)"
run -q "SELECT count() FROM icebergS3(s3_conn, filename = '$DIR/mine/vip/')"
echo '-- an insert with a structure, by a user whose WRITE grant has no filter, into a table whose manifest list is elsewhere'
run --user "${user}_r" --allow_insert_into_iceberg 1 -q "INSERT INTO FUNCTION
    icebergS3('$URL/mine/escape/', 'test', 'testtest', 'Parquet', 's String, n Int64') VALUES ('x', 1)"
run -q "SELECT count() FROM icebergS3(s3_conn, filename = '$DIR/mine/escape/')"
echo '-- an insert by a user whose WRITE grant does not cover the version hint'
denied_file --user "${user}_wh" --allow_insert_into_iceberg 1 -q "INSERT INTO FUNCTION $(f whint) VALUES ('x', 1)"
run -q "SELECT count() FROM icebergS3(s3_conn, filename = '$DIR/mine/whint/')"

echo '-- local'
mkdir -p "$USER_DIR"
# `%41` is a part of the local path, not an escape.
$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 -q "
    CREATE TABLE t_local (s String) ENGINE = IcebergLocal('$USER_DIR/secret/');
    INSERT INTO t_local VALUES ('secret');
    CREATE TABLE t_local_own (s String) ENGINE = IcebergLocal('$USER_DIR/mine/o%41wn/');
    INSERT INTO t_local_own VALUES ('own');
    CREATE TABLE t_local_def (s String) ENGINE = IcebergLocal('$USER_DIR/mine/def/');
    INSERT INTO t_local_def VALUES ('def');
    CREATE TABLE t_local_rel (s String) ENGINE = IcebergLocal('$DIR/mine/rel/');
    INSERT INTO t_local_rel VALUES ('rel');"
mkdir -p "$USER_DIR/mine/escape/metadata"
python3 -c "
import glob, json, re
src = max(glob.glob('$USER_DIR/secret/metadata/*.metadata.json'), key=lambda f: int(re.search(r'v(\d+)\.', f).group(1)))
m = json.load(open(src))
m['location'] = m['location'].replace('$USER_DIR/secret', '$USER_DIR/mine/escape')
json.dump(m, open('$USER_DIR/mine/escape/metadata/v1.metadata.json', 'w'))"
as_user -q "SELECT s FROM icebergLocal('$USER_DIR/mine/escape/')"
run -q "SELECT s FROM icebergLocal('$USER_DIR/mine/escape/')"
echo '-- local, the path of the table without the trailing slash'
run --user "${user}_slash" -q "SELECT s FROM icebergLocal('$USER_DIR/mine/o%41wn')"
run --user "${user}_slash" -q "SELECT s FROM icebergLocal('$USER_DIR/mine/def')"
echo '-- local, a path relative to the user files'
run --user "${user}_rel" -q "SELECT s FROM icebergLocal('$DIR/mine/rel/')"
run --user "${user}_rel" -q "SELECT s FROM icebergLocal('$DIR/mine/escape/')"

echo '-- a table created from the function does not check the grant for its files'
$CLICKHOUSE_CLIENT -q "GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.*, TABLE ENGINE ON IcebergS3, SELECT ON ${CLICKHOUSE_DATABASE}.* TO $user"
as_user -q "CREATE TABLE ${CLICKHOUSE_DATABASE}.t_def_copy AS $(f def)"
as_user -q "CREATE TABLE ${CLICKHOUSE_DATABASE}.t_escape_copy AS $(f escape); SELECT 'created'"
edit_metadata "$(latest_metadata mine/def)" mine/def v100.metadata.json "
for s in m['snapshots']:
    s['manifest-list'] = s['manifest-list'].replace('/$DIR/mine/def/', '/$DIR/secret/').rsplit('/', 1)[0] + '/$manifest_list'"
run -q "SELECT s FROM ${CLICKHOUSE_DATABASE}.t_def_copy"

echo '-- the estimate of a join read, which an unfiltered grant has put in the cache'
estimate="--use_datalake_metadata_statistics=1 --use_iceberg_read_estimate_cache=1 --use_statistics=1
    --query_plan_optimize_join_order_randomize=0 --query_plan_optimize_join_order_limit=10
    --query_plan_optimize_join_order_algorithm=greedy --query_plan_join_swap_table=auto
    --use_hash_table_stats_for_join_reordering=0 --collect_hash_table_stats_during_joins=0
    --enable_join_runtime_filters=0 --enable_parallel_replicas=0"
explain_join="SELECT count() > 0 FROM (EXPLAIN keep_logical_steps = 1 SELECT s FROM $(f m) AS a JOIN (SELECT 'secret' AS s) AS b USING s)"
run $estimate -q "$explain_join"
run $estimate --query_id="${CLICKHOUSE_DATABASE}_06074_estimate_hit" -q "$explain_join"
run -q "SYSTEM FLUSH LOGS query_log"
run -q "SELECT ProfileEvents['IcebergReadEstimateCacheHits'] > 0 FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND query_id = '${CLICKHOUSE_DATABASE}_06074_estimate_hit'"
as_user $estimate -q "$explain_join"

$CLICKHOUSE_CLIENT -q "DROP USER $user, ${user}_w, ${user}_s, ${user}_top, ${user}_r, ${user}_vh, ${user}_hint, ${user}_slash, ${user}_pct, ${user}_wh, ${user}_rel"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_secret, t_own, t_wpath, t_def, t_vip, t_whint, t_empty, t_local, t_local_own, t_local_def, t_local_rel, t_def_copy, t_escape_copy"
rm -rf "$USER_DIR"
