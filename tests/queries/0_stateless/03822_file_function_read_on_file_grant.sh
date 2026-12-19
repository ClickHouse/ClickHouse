#!/usr/bin/env bash
# Tags: no-replicated-database
# With a replicated access storage, the entity serialization round trip widens `GRANT READ ON FILE`
# to both `READ` and `WRITE` (see issue #111402), so the test would pass for the wrong reason.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_03822_${CLICKHOUSE_DATABASE}_$RANDOM"
missing_txt="missing_03822_${CLICKHOUSE_DATABASE}_$RANDOM.txt"
missing_csv="missing_03822_${CLICKHOUSE_DATABASE}_$RANDOM.csv"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
CREATE USER $user;
EOF

(( $(${CLICKHOUSE_CLIENT} --user $user --query "SELECT file('$missing_txt')" 2>&1 | grep -c "ACCESS_DENIED") >= 1 )) && echo "ACCESS_DENIED" || echo "UNEXPECTED";
(( $(${CLICKHOUSE_CLIENT} --user $user --query "DESCRIBE TABLE file('$missing_csv', 'CSV')" 2>&1 | grep -c "ACCESS_DENIED") >= 1 )) && echo "ACCESS_DENIED" || echo "UNEXPECTED";

${CLICKHOUSE_CLIENT} --query "GRANT READ ON FILE, CREATE TEMPORARY TABLE ON *.* TO $user";

(( $(${CLICKHOUSE_CLIENT} --user $user --query "SELECT file('$missing_txt')" 2>&1 | grep -c "FILE_DOESNT_EXIST") >= 1 )) && echo "FILE_DOESNT_EXIST" || echo "UNEXPECTED";
(( $(${CLICKHOUSE_CLIENT} --user $user --query "DESCRIBE TABLE file('$missing_csv', 'CSV')" 2>&1 | grep -c "CANNOT_STAT") >= 1 )) && echo "CANNOT_STAT" || echo "UNEXPECTED";

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $user";

# Without a FILE grant `file` lists nothing, so a path outside `user_files` gives the same error whether or not it matches.
u0="u0_03822_${CLICKHOUSE_DATABASE}_$RANDOM"
ur="ur_03822_${CLICKHOUSE_DATABASE}_$RANDOM"
uw="uw_03822_${CLICKHOUSE_DATABASE}_$RANDOM"
uf="uf_03822_${CLICKHOUSE_DATABASE}_$RANDOM"
no_match="/etc/no_such_file_03822_$RANDOM*"
dir="${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} <<EOF2
DROP USER IF EXISTS $u0, $ur, $uw, $uf;
CREATE USER $u0, $ur, $uw, $uf;
GRANT SELECT ON system.one TO $u0;
GRANT READ ON FILE, CREATE TEMPORARY TABLE ON *.* TO $ur;
GRANT WRITE ON FILE, CREATE TEMPORARY TABLE ON *.* TO $uw;
GRANT READ ON FILE('${CLICKHOUSE_USER_FILES_UNIQUE}/.*') TO $uf;
GRANT CREATE TEMPORARY TABLE ON *.* TO $uf;
EOF2

# Prints the error code, the missing grant, and whether the error names a file the query matched.
function probe()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$1" --query "$2" 2>&1)
    echo "$(grep -oE 'Code: [0-9]+' <<< "$output" | head -1) $(grep -oE '(READ|WRITE) ON FILE' <<< "$output" | head -1) $(grep -qE 'is not inside|passwd' <<< "$output" && echo listed || echo not-listed)"
}

echo "no grant, matching glob: $(probe "$u0" "SELECT * FROM file('/etc/pas*')")"
echo "no grant, nonmatching glob: $(probe "$u0" "SELECT * FROM file('$no_match')")"
echo "no grant, array: $(probe "$u0" "SELECT * FROM file(['/etc/pas*'])")"
echo "no grant, directory: $(probe "$u0" "SELECT * FROM file('/etc')")"
echo "no grant, url: $(probe "$u0" "SELECT * FROM url('file:///etc/pas*')")"
echo "no grant, fileCluster: $(probe "$u0" "SELECT * FROM fileCluster('test_shard_localhost', '/etc/pas*')")"
echo "no grant, describe: $(probe "$u0" "DESCRIBE TABLE file('/etc/pas*')")"
echo "no grant, insert: $(probe "$u0" "INSERT INTO FUNCTION file('/etc/pas*', 'CSV', 'x UInt8') SELECT 1")"
echo "filtered grant, matching glob: $(probe "$uf" "SELECT * FROM file('/etc/pas*')")"
echo "filtered grant, nonmatching glob: $(probe "$uf" "SELECT * FROM file('$no_match')")"

${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('$dir/data.csv', 'CSV', 'x UInt8') SELECT 5"
echo "read grant, user_files glob: $(${CLICKHOUSE_CLIENT} --user "$ur" --query "SELECT * FROM file('$dir/*.csv', 'CSV', 'x UInt8')" 2>&1)"
echo "read grant, insert: $(probe "$ur" "INSERT INTO FUNCTION file('$dir/r.csv', 'CSV', 'x UInt8') SELECT 1")"
${CLICKHOUSE_CLIENT} --user "$uw" --query "INSERT INTO FUNCTION file('$dir/w.csv', 'CSV', 'x UInt8') SELECT 7" 2>&1
echo "write grant, insert: $(${CLICKHOUSE_CLIENT} --query "SELECT * FROM file('$dir/w.csv', 'CSV', 'x UInt8')" 2>&1)"
echo "filtered grant, user_files: $(probe "$uf" "SELECT * FROM file('$dir/data.csv', 'CSV', 'x UInt8')")"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $u0, $ur, $uw, $uf"
rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"
