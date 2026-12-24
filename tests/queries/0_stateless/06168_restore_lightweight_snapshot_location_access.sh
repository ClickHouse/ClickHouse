#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-shared-merge-tree, zookeeper
# Tag no-fasttest: requires S3
# Tag no-object-storage, no-shared-merge-tree: the object keys of a backup are read only into a table with
# `fsync_after_insert` on a local disk, so with object storage the part is never read from the named location.
# Tag zookeeper: the `ON CLUSTER` restore uses the distributed DDL queue.

# RESTORE reads a file that has an `object_key` in the backup's metadata from the endpoint and bucket that the metadata
# names, with the credentials of the backup. That location must be authorized like an explicit one: as an override
# of the named collection's `url`, and with the `READ ON S3` grant for the whole source.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
uniq=${CLICKHOUSE_TEST_UNIQUE_NAME}
user="u1_${uniq}"
user2="u2_${uniq}"
nc="nc_${uniq}"
s3_endpoint="http://localhost:11111"
s3="${s3_endpoint}/test"

# The setup stops at its first failed step: the restores below would read the objects that it did not write.
set -e
${CLICKHOUSE_CLIENT} -m -q "
DROP USER IF EXISTS ${user}, ${user2};
DROP NAMED COLLECTION IF EXISTS ${nc};
DROP NAMED COLLECTION IF EXISTS ${nc}_l;
DROP NAMED COLLECTION IF EXISTS ${nc}_a;
DROP NAMED COLLECTION IF EXISTS ${nc}_o;
CREATE TABLE ${db}.secret (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS fsync_after_insert = 1;
INSERT INTO ${db}.secret VALUES ('canary_04_lw');
BACKUP TABLE ${db}.secret TO S3('${s3}/${uniq}/secret', 'test', 'testtest') FORMAT Null;
DROP TABLE ${db}.secret SYNC;
"

# The backup `primary` has the metadata of `secret`, but each file of its part names the object of `secret` by its key.
# So it has no byte of the part itself.
manifest="${CLICKHOUSE_TMP}/${uniq}.backup"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM s3('${s3}/${uniq}/secret/.backup', 'test', 'testtest', 'RawBLOB') FORMAT RawBLOB" > "${manifest}"
objects=$(python3 - "${manifest}" "${s3_endpoint}" "test" "${uniq}/secret" <<'PY'
import sys
import xml.etree.ElementTree as ET

path, endpoint, bucket, prefix = sys.argv[1:5]
root = ET.parse(path).getroot()
contents = root.find("contents")
position = list(root).index(contents)
for i, (key, value) in enumerate((("original_endpoint", endpoint), ("original_namespace", bucket))):
    element = ET.Element(key)
    element.text = value
    root.insert(position + i, element)
for file in contents:
    name = file.findtext("name")
    data_file = file.findtext("data_file") or name
    if int(file.findtext("size")) == 0:
        continue
    if name.startswith("data/"):
        ET.SubElement(file, "object_key").text = f"{prefix}/{data_file}"
    else:
        print(data_file)
ET.ElementTree(root).write(path, encoding="utf-8")
PY
)
${CLICKHOUSE_CLIENT} --s3_truncate_on_insert 1 \
    -q "INSERT INTO FUNCTION s3('${s3}/${uniq}/primary/.backup', 'test', 'testtest', 'RawBLOB') FORMAT RawBLOB" < "${manifest}"
rm -f "${manifest}"
for object in ${objects}; do
    ${CLICKHOUSE_CLIENT} --s3_truncate_on_insert 1 -q "
    INSERT INTO FUNCTION s3('${s3}/${uniq}/primary/${object}', 'test', 'testtest', 'RawBLOB')
    SELECT * FROM s3('${s3}/${uniq}/secret/${object}', 'test', 'testtest', 'RawBLOB')"
done
set +e

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${nc} AS url = '${s3}/${uniq}/primary', access_key_id = 'test', secret_access_key = 'testtest';
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT READ ON S3 TO ${user};
GRANT NAMED COLLECTION ON ${nc} TO ${user};
GRANT CLUSTER ON *.* TO ${user};
CREATE USER ${user2} IDENTIFIED WITH no_password;
GRANT READ ON S3('${s3}/${uniq}/primary.*') TO ${user2};
"
for u in ${user} ${user2}; do
    ${CLICKHOUSE_CLIENT} -m -q "
    GRANT CREATE TABLE, INSERT, SELECT ON ${db}.* TO ${u};
    GRANT TABLE ENGINE ON MergeTree TO ${u};
    "
done

# Prints `allowed`, `denied` with the grant that the user lacks, or `refused` for a locked `url`.
function restore()
{
    local output
    if output=$(${CLICKHOUSE_CLIENT} --user "$1" --distributed_ddl_output_mode throw -q "$2" 2>&1); then
        echo "allowed"
    elif echo "${output}" | grep -q 'ACCESS_DENIED'; then
        echo "denied: $(echo "${output}" | grep -o -m1 -E 'grant [A-Z ]+ ON( S3)?' | head -1)"
    elif echo "${output}" | grep -q "Override not allowed for 'url'"; then
        echo "refused: override of url not allowed"
    else
        echo "unexpected: $(echo "${output}" | grep -o -m1 -E 'Code: [0-9]+' | head -1)"
    fi
}

echo '--- an explicit url override of the collection'
restore "${user}" "RESTORE TABLE ${db}.secret AS ${db}.d1 FROM S3(${nc}, url = '${s3}/${uniq}/secret') FORMAT Null"
echo '--- the same location named by the metadata'
restore "${user}" "RESTORE TABLE ${db}.secret AS ${db}.d2 FROM S3(${nc}) FORMAT Null"
restore "${user}" "RESTORE TABLE ${db}.secret AS ${db}.d2c ON CLUSTER test_shard_localhost FROM S3(${nc}) FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${db}' AND name IN ('d1', 'd2', 'd2c')"
echo '--- with SHOW NAMED COLLECTIONS SECRETS'
${CLICKHOUSE_CLIENT} -q "GRANT SHOW NAMED COLLECTIONS SECRETS ON ${nc} TO ${user}"
restore "${user}" "RESTORE TABLE ${db}.secret AS ${db}.d3 FROM S3(${nc}) FORMAT Null"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT s FROM ${db}.d3"
restore "${user}" "RESTORE TABLE ${db}.secret AS ${db}.d3c ON CLUSTER test_shard_localhost FROM S3(${nc}) FORMAT Null"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT s FROM ${db}.d3c"

echo '--- ON CLUSTER, a Backup database that opens it through the collection'
# The database inside is absent, so the Backup database loads no table: only the opening of its backup is checked.
${CLICKHOUSE_CLIENT} -m -q "
CREATE DATABASE ${db}_b ENGINE = Backup('${db}_absent', S3(${nc}));
BACKUP DATABASE ${db}_b TO S3('${s3}/${uniq}/outer', 'test', 'testtest') FORMAT Null;
DROP DATABASE ${db}_b SYNC;
"
restore default "RESTORE DATABASE ${db}_b AS ${db}_br ON CLUSTER test_shard_localhost FROM S3('${s3}/${uniq}/outer', 'test', 'testtest') FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${db}_br'"

echo '--- a collection whose url is NOT OVERRIDABLE'
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${nc}_l AS url = '${s3}/${uniq}/primary' NOT OVERRIDABLE, access_key_id = 'test', secret_access_key = 'testtest'"
restore default "RESTORE TABLE ${db}.secret AS ${db}.d5 FROM S3(${nc}_l) FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${db}' AND name = 'd5'"

echo '--- a collection whose url is OVERRIDABLE'
${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${nc}_o AS url = '${s3}/${uniq}/primary' OVERRIDABLE, access_key_id = 'test', secret_access_key = 'testtest';
GRANT NAMED COLLECTION ON ${nc}_o TO ${user};
"
restore "${user}" "RESTORE TABLE ${db}.secret AS ${db}.d6 FROM S3(${nc}_o) FORMAT Null"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT s FROM ${db}.d6"

echo '--- a Backup database opened through the collection after its url is locked'
# A Backup database opens its backup in its own context, which has no user: only the override lock applies there.
${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${nc}_a AS url = '${s3}/${uniq}/primary', access_key_id = 'test', secret_access_key = 'testtest';
CREATE DATABASE ${db}_a ENGINE = Backup('${db}_absent', S3(${nc}_a));
DETACH DATABASE ${db}_a;
ALTER NAMED COLLECTION ${nc}_a SET url = '${s3}/${uniq}/primary' NOT OVERRIDABLE;
"
restore default "ATTACH DATABASE ${db}_a"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name = '${db}_a'"
${CLICKHOUSE_CLIENT} -m -q "
ALTER NAMED COLLECTION ${nc}_a SET url = '${s3}/${uniq}/primary' OVERRIDABLE;
ATTACH DATABASE IF NOT EXISTS ${db}_a;
"

echo '--- an explicit url, with READ ON S3 filtered to the url'
restore "${user2}" "RESTORE TABLE ${db}.secret AS ${db}.d4 FROM S3('${s3}/${uniq}/primary', 'test', 'testtest') FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${db}' AND name = 'd4'"
echo '--- with READ ON S3'
${CLICKHOUSE_CLIENT} -q "GRANT READ ON S3 TO ${user2}"
restore "${user2}" "RESTORE TABLE ${db}.secret AS ${db}.d4b FROM S3('${s3}/${uniq}/primary', 'test', 'testtest') FORMAT Null"
${CLICKHOUSE_CLIENT} --user "${user2}" -q "SELECT s FROM ${db}.d4b"

${CLICKHOUSE_CLIENT} -m -q "
DROP DATABASE IF EXISTS ${db}_a SYNC;
DROP DATABASE IF EXISTS ${db}_br SYNC;
DROP DATABASE IF EXISTS ${db}_b SYNC;
DROP USER ${user}, ${user2};
DROP NAMED COLLECTION ${nc};
DROP NAMED COLLECTION ${nc}_l;
DROP NAMED COLLECTION ${nc}_a;
DROP NAMED COLLECTION ${nc}_o;
"
