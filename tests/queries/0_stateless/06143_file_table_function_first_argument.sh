#!/usr/bin/env bash
# Covers the first-argument parser of the `file` table function
# (TableFunctionFile::parseFirstArguments): an Array(String) of paths is accepted by `file`
# but rejected by `fileCluster`; in clickhouse-local the names `stdout` and `stderr` address
# the default output streams; a negative file descriptor and a first argument that is
# neither a path nor a file descriptor are rejected.
# A file descriptor is only accepted by clickhouse-local, hence a shell test.
# Expected behaviour:
#   docs/reference/engines/table-engines/special/file.mdx:77 - in clickhouse-local the default
#     input/output streams are addressable by human-readable name.
#   docs/reference/functions/table-functions/fileCluster.mdx:32 - `fileCluster` takes a single
#     path, while the Array(String) form is documented for `file` in SELECT queries only
#     (src/TableFunctions/TableFunctionFile.cpp:216).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

echo -n 'array of paths, fileCluster: '
$CLICKHOUSE_CLIENT -q "SELECT * FROM fileCluster('test_shard_localhost', ['a.csv'], 'CSV', 'x UInt8')" 2>&1 | grep -oF -m1 'BAD_ARGUMENTS'

# Each INSERT writes one CSV row to a default output stream of clickhouse-local. Only the named
# stream is kept: for `stdout` the standard error is dropped, for `stderr` it replaces the
# standard output. So each row is seen on its own descriptor and nowhere else, and the test
# itself writes nothing to its own standard error.
echo -n 'stdout: '
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('stdout', 'CSV', 'x UInt16') SELECT 4242" 2>/dev/null | grep -x -m1 '4242'
echo -n 'stderr: '
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('stderr', 'CSV', 'x UInt16') SELECT 2424" 2>&1 >/dev/null | grep -x -m1 '2424'

echo -n 'negative file descriptor: '
$CLICKHOUSE_LOCAL -q "SELECT * FROM file(-1)" 2>&1 | grep -oF -m1 'BAD_ARGUMENTS'
echo -n 'first argument of type Float64: '
$CLICKHOUSE_LOCAL -q "SELECT * FROM file(1.5)" 2>&1 | grep -oF -m1 'BAD_ARGUMENTS'
