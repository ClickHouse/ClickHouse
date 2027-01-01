#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.

# EnginePredicate::canReferenceColumn decides whether a column reference may be handed to
# delta-kernel for data skipping. delta-kernel addresses a column by a *path*: it splits the name
# on '.' and walks the struct fields of the schema. ClickHouse column names are flat strings, so
# the two disagree for any name that contains a dot but is not a nested field, and for a name that
# is not in the Delta schema at all. Such a name must not be pushed down; the kernel would answer
# "unknown column" for it.
#
# The documented contract (docs/reference/engines/table-engines/integrations/deltalake.mdx and the
# `delta_lake_enable_engine_predicate` setting in src/Core/Settings.cpp: "Enables delta-kernel
# internal data pruning") is that the setting only prunes: an unpushable predicate may cost pruning
# but may never cost rows, and may never turn into an error. So every case below is asserted twice:
#
#   * the row count, which must stay the true answer whether or not the name was pushed, and
#   * the number of data files the Delta scan returned (the DeltaLakeScannedFiles profile event),
#     which is the only way to see *whether* the name was pushed. Row counts alone cannot tell a
#     pushed predicate from a dropped one, so without this a passing test would be vacuous.
#
# delta_lake_throw_on_engine_predicate_error = 1 is pinned on purpose: it turns a kernel-side
# rejection into a visible error instead of a silently dropped predicate, so a name that this
# function wrongly accepts fails the test loudly instead of only losing pruning.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_delta_colref"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"
mkdir -p "${ROOT}/t/_delta_log"

SET="delta_lake_enable_engine_predicate = 1, delta_lake_throw_on_engine_predicate_error = 1"

# Three columns that exercise the three shapes the function has to tell apart:
#   c0      a plain name, no dot                      -> pushable
#   t       a struct with one named field `a`         -> `t.a` is a real nested path, pushable
#   "t.b"   a top-level name that *looks* like a path -> not a field of `t`, must not be pushed
# Written by plain file() so no experimental Delta write path is involved; ClickHouse's own Delta
# writer emits stats with numRecords only, and a statsless table can never prune, which would make
# every file-count assertion vacuous. So the log below is hand-written with real per-column stats.
${CLICKHOUSE_LOCAL} --query "
    INSERT INTO FUNCTION file('${ROOT}/t/lo.parquet', Parquet, 'c0 Int32, t Tuple(a Int32), \`t.b\` Int32')
        SELECT number, tuple(number * 10), 1000 + number FROM numbers(5);
    INSERT INTO FUNCTION file('${ROOT}/t/hi.parquet', Parquet, 'c0 Int32, t Tuple(a Int32), \`t.b\` Int32')
        SELECT 100 + number, tuple(1000 + number * 10), 2000 + number FROM numbers(4);
"

# `t` is listed before `t.b` on purpose: the function scans the schema in order, so the struct is
# what the name `t.b` is matched against. In the other order it would stop at the exact-name match.
cat > "${ROOT}/t/_delta_log/00000000000000000000.json" <<EOF
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-t","format":{"provider":"parquet","options":{}},"schemaString":"{\\"type\\":\\"struct\\",\\"fields\\":[{\\"name\\":\\"c0\\",\\"type\\":\\"integer\\",\\"nullable\\":false,\\"metadata\\":{}},{\\"name\\":\\"t\\",\\"type\\":{\\"type\\":\\"struct\\",\\"fields\\":[{\\"name\\":\\"a\\",\\"type\\":\\"integer\\",\\"nullable\\":false,\\"metadata\\":{}}]},\\"nullable\\":false,\\"metadata\\":{}},{\\"name\\":\\"t.b\\",\\"type\\":\\"integer\\",\\"nullable\\":false,\\"metadata\\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}
{"add":{"path":"lo.parquet","partitionValues":{},"size":1262,"modificationTime":1700000000000,"dataChange":true,"stats":"{\\"numRecords\\":5,\\"minValues\\":{\\"c0\\":0,\\"t\\":{\\"a\\":0}},\\"maxValues\\":{\\"c0\\":4,\\"t\\":{\\"a\\":40}},\\"nullCount\\":{\\"c0\\":0,\\"t\\":{\\"a\\":0}}}"}}
{"add":{"path":"hi.parquet","partitionValues":{},"size":1241,"modificationTime":1700000000000,"dataChange":true,"stats":"{\\"numRecords\\":4,\\"minValues\\":{\\"c0\\":100,\\"t\\":{\\"a\\":1000}},\\"maxValues\\":{\\"c0\\":103,\\"t\\":{\\"a\\":1030}},\\"nullCount\\":{\\"c0\\":0,\\"t\\":{\\"a\\":0}}}"}}
EOF

# One fresh process per predicate, so DeltaLakeScannedFiles counts exactly this one query. The
# count is summed over the whole table rather than filtered to the event's own row: when the
# predicate skips every file the event never fires, so no row exists and a filtered query would
# print nothing instead of 0.
check() {
    ${CLICKHOUSE_LOCAL} --query "
        SELECT '${2}: ' || toString(count()) || ' rows' FROM deltaLakeLocal('${ROOT}/t') WHERE ${1} SETTINGS ${SET};
        SELECT '${2}: ' || toString(sumIf(value, event = 'DeltaLakeScannedFiles')) || ' files' FROM system.events;
    "
}

echo "-- a plain name and a named struct field are pushed down, so the stats skip files"
check "c0 >= 0" "c0 >= 0"
check "c0 = 3" "c0 = 3"
check "c0 = 300" "c0 = 300"
check "t.a = 30" "t.a = 30"
check "t.a = 3000" "t.a = 3000"

echo "-- a dotted top-level name is not a path into the struct it shadows: not pushed, still correct"
# The kernel would split "t.b" into the path t -> b, and `b` is not a field of the struct `t`, so
# it would reject the predicate. Here the discriminating assertion is that the query returns a
# result at all: with the setting above, a name wrongly handed to the kernel becomes an error.
check "\"t.b\" = 1003" "t.b = 1003"
check "\"t.b\" = 9999" "t.b = 9999"

echo "-- a name that is not in the Delta schema at all: not pushed either"
# `NOT <column>` is the one predicate shape that reaches this function with no literal next to the
# column (EnginePredicate.cpp, the `NameNot` case), so the name is the only thing that can be
# rejected: there is no literal type that could be refused first and hide the decision. No name in
# the schema is a prefix of _data_lake_snapshot_version, so the loop walks the whole schema without
# a match and drops the name. Had the name been accepted, the kernel would answer
# `Predicate references unknown column` for it -- the failure that
# 05857_delta_lake_cdf_filter_on_subcolumns.sh describes for `birthday.null` -- and the pinned
# throw setting above would turn that into a failed query instead of the counts below.
check "NOT _data_lake_snapshot_version" "not snapshot version"
check "NOT _data_lake_snapshot_version AND c0 = 3" "not snapshot version and c0 = 3"
check "NOT _data_lake_snapshot_version AND c0 = 300" "not snapshot version and c0 = 300"

echo "-- the same shape with a real plain name: accepted, pushed, and the answer is unchanged"
check "NOT c0" "not c0"

echo "-- the same answers with the engine predicate off, where no name is pushed at all"
SET="delta_lake_enable_engine_predicate = 0"
check "c0 = 3" "c0 = 3"
check "t.a = 30" "t.a = 30"
check "\"t.b\" = 1003" "t.b = 1003"
check "NOT _data_lake_snapshot_version AND c0 = 3" "not snapshot version and c0 = 3"
check "NOT c0" "not c0"
