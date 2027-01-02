#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, long, no-random-detach
# Tag no-random-detach: the background refresh of the refreshable materialized view fails while its source table is detached
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option).
# - long: several full Iceberg table-lifecycle scenarios; exempts the 180s flaky-check cap.
# - no-parallel: the drift scenarios rely on the server-global Iceberg metadata cache staying
#   warm (or being dropped) at a precise point; a concurrent SYSTEM DROP ICEBERG METADATA CACHE
#   or LRU eviction would refresh the cached schema and the drift would stop firing.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Part 4/5 of the Iceberg write/mutation/compaction schema-drift guard regression
# (issues #109835 / #109838): OPTIMIZE compaction (Compaction.cpp) - partition-spec drift and
# a leak-on-rejection check.
# Part 1 (INSERT sink) lives in 04365_iceberg_write_schema_drift_guards_insert_109838.sh.
# Part 2 (UPDATE/DELETE mutation) lives in 04369_iceberg_write_schema_drift_guards_mutation_109838.sh.
# Part 3 (OPTIMIZE compaction - schema/field-id drift) lives in
# 04371_iceberg_write_schema_drift_guards_compaction_109838.sh.
# Part 5 (metadata edge cases) lives in 04373_iceberg_write_schema_drift_guards_metadata_109838.sh.
# The Iceberg write paths map input block columns positionally onto schema fields, so a stale
# attached table or malformed metadata could abort the server (field_ids[] out of bounds) or
# silently commit data files with the wrong names/types/field-ids. Each scenario asserts a clean
# query error (not an abort) and that the server stays alive.
# Each scenario gets a fresh table name+path (see reset), removing cross-scenario cache coupling.

_scenario=0
TABLE="t_${CLICKHOUSE_DATABASE}_0"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

reset() {
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
    rm -rf "${TABLE_PATH}" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
    _scenario=$((_scenario + 1))
    TABLE="t_${CLICKHOUSE_DATABASE}_${_scenario}"
    TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
}

# Publish a new metadata version derived from the latest one, applying a python edit passed on stdin.
# The edit receives the parsed dict `m` and must leave the new version in `m`.
publish_next_metadata() {
    python3 - "${TABLE_PATH}/metadata" "$1"
}

# ============================================================================================
# OPTIMIZE compaction (Compaction.cpp): partition-spec drift
# ============================================================================================

# --- OPTIMIZE on a table whose default-spec-id resolves to no partition-specs entry: rejected -
# The default-spec-id check runs before writeDataFiles (which has no cleanup), so the rejection
# must not leave orphaned patched data files. Assert the data-file count is unchanged.
reset
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --query "
CREATE TABLE ${TABLE} (c0 Int32, c1 String) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_format_version=2, allow_experimental_iceberg_compaction=1;
INSERT INTO ${TABLE} SELECT number, 'x' FROM numbers(3);
ALTER TABLE ${TABLE} DELETE WHERE c0 = 0;
"
${CLICKHOUSE_CLIENT} --iceberg_metadata_staleness_ms=600000 --query "SELECT count() FROM ${TABLE}" > /dev/null
data_files_before=$(find "${TABLE_PATH}/data" -name '*.parquet' 2>/dev/null | wc -l)
publish_next_metadata optimize_default_spec_id_absent <<'PY'
import json, os, sys, glob
md = sys.argv[1]
vs = sorted(glob.glob(os.path.join(md, 'v*.metadata.json')),
            key=lambda p: int(''.join(filter(str.isdigit, os.path.basename(p).split('.')[0]))))
latest = vs[-1]
m = json.load(open(latest))
m['default-spec-id'] = 999
m['last-updated-ms'] = m.get('last-updated-ms', 0) + 60000
next_n = int(''.join(filter(str.isdigit, os.path.basename(latest).split('.')[0]))) + 1
tmp = os.path.join(md, '.tmp_next'); json.dump(m, open(tmp, 'w'))
os.rename(tmp, os.path.join(md, f'v{next_n}.metadata.json'))
PY
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --iceberg_metadata_staleness_ms=600000 \
    --query "OPTIMIZE TABLE ${TABLE}" 2>&1 | grep -oF "ICEBERG_SPECIFICATION_VIOLATION" | head -1
data_files_after=$(find "${TABLE_PATH}/data" -name '*.parquet' 2>/dev/null | wc -l)
[ "${data_files_before}" -eq "${data_files_after}" ] && echo "NO_LEAK" || echo "LEAKED_PATCHED_FILES"

# --- OPTIMIZE across a partition-spec evolution: rejected -------------------------------------
# The data file was written under the original partition spec, but a sibling engine evolved the
# default partition spec (new spec-id, different columns). writeMetadataFiles re-serializes every
# rewritten file under the CURRENT default spec only, so the file's partition values would be
# reinterpreted under the wrong columns/transforms (wrong metadata / out-of-bounds if arity grew).
# The per-file partition-fields check must reject this (`NOT_IMPLEMENTED`) before writeDataFiles runs.
reset
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --query "
CREATE TABLE ${TABLE} (c0 Int32, c1 String) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') PARTITION BY (c1) SETTINGS iceberg_format_version=2, allow_experimental_iceberg_compaction=1;
INSERT INTO ${TABLE} VALUES (1, 'a'), (2, 'b'), (3, 'a');
ALTER TABLE ${TABLE} DELETE WHERE c0 = 2;
"
${CLICKHOUSE_CLIENT} --iceberg_metadata_staleness_ms=600000 --query "SELECT count() FROM ${TABLE}" > /dev/null
publish_next_metadata optimize_partition_spec_evolution <<'PY'
import json, os, sys, glob, re
md = sys.argv[1]
vs = sorted(glob.glob(os.path.join(md, 'v*.metadata.json')),
            key=lambda p: int(re.search(r'v(\d+)', os.path.basename(p)).group(1)))
latest = vs[-1]
m = json.load(open(latest))
# Evolve the default partition spec: a new spec (spec-id 1) partitioning by c0 instead of c1.
m['partition-specs'].append({'spec-id': 1, 'fields': [
    {'field-id': 1002, 'name': 'c0', 'source-id': 1, 'transform': 'identity'}]})
m['default-spec-id'] = 1
m['last-updated-ms'] = m.get('last-updated-ms', 0) + 60000
next_n = int(re.search(r'v(\d+)', os.path.basename(latest)).group(1)) + 1
tmp = os.path.join(md, '.tmp_next'); json.dump(m, open(tmp, 'w'))
os.rename(tmp, os.path.join(md, f'v{next_n}.metadata.json'))
PY
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --iceberg_metadata_staleness_ms=600000 \
    --query "OPTIMIZE TABLE ${TABLE}" 2>&1 | grep -oF "NOT_IMPLEMENTED" | head -1

# --- OPTIMIZE without any evolution: still compacts -------------------------------------------
reset
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --allow_experimental_iceberg_compaction=1 --query "
CREATE TABLE ${TABLE} (c0 Int32, c1 String) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_format_version=2, allow_experimental_iceberg_compaction=1;
INSERT INTO ${TABLE} SELECT number, 'x' FROM numbers(3);
ALTER TABLE ${TABLE} DELETE WHERE c0 = 0;
"
paths_before=$(${CLICKHOUSE_CLIENT} --query "SELECT arrayStringConcat(groupUniqArray(_path), ',') FROM ${TABLE}")
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "
OPTIMIZE TABLE ${TABLE};
SELECT c0, c1, has(splitByChar(',', '${paths_before}'), _path) FROM ${TABLE} ORDER BY c0;
"

# ============================================================================================
# OPTIMIZE compaction (Compaction.cpp): histories the rewrite cannot rebuild
# ============================================================================================

# --- OPTIMIZE with live equality deletes: rejected, the deleted rows stay deleted -------------
# The rewrite applies only position deletes; without the check it brings back 99 deleted rows.
reset
cp -r "${CURDIR}/data_minio/deletes_db/eq_deletes_table" "${TABLE_PATH%/}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction=1"
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}" 2>&1 | grep -oF "NOT_IMPLEMENTED" | head -1
${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(id) FROM ${TABLE}"

# Three single-row inserts, a metadata edit passed as python on stdin (gets `m` and `chain`, the
# current snapshot's history oldest first), then a position delete of the row `c0 = $1`.
three_inserts_edit_then_delete() {
    local edit
    edit=$(cat)
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --query "
    CREATE TABLE ${TABLE} (c0 Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_format_version=2, allow_experimental_iceberg_compaction=1;
    INSERT INTO ${TABLE} VALUES (1);
    INSERT INTO ${TABLE} VALUES (2);
    INSERT INTO ${TABLE} VALUES (3);
    "
    python3 -c "
import json, os, re, sys
d = sys.argv[1]
n = max(int(x.group(1)) for f in os.listdir(d) if (x := re.fullmatch(r'v(\d+)\.metadata\.json', f)))
m = json.load(open(os.path.join(d, f'v{n}.metadata.json')))
parent = {s['snapshot-id']: s.get('parent-snapshot-id') for s in m['snapshots']}
chain = [m['current-snapshot-id']]
while parent.get(chain[-1]) in parent:
    chain.append(parent[chain[-1]])
chain.reverse()
exec(sys.argv[2])
m['last-updated-ms'] += 1000
json.dump(m, open(os.path.join(d, f'v{n + 1}.metadata.json'), 'w'))
" "${TABLE_PATH}/metadata" "${edit}"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DELETE WHERE c0 = $1"
}

optimize_then_show_refs_and_rows() {
    ${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}" 2>&1 | grep -oF "NOT_IMPLEMENTED" | head -1
    python3 -c "import json, sys; print(sorted(json.load(open(sys.argv[1]))['refs']))" "$(ls -v "${TABLE_PATH}"/metadata/v*.metadata.json | tail -1)"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
    ${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(c0)) FROM ${TABLE}"
}

# --- OPTIMIZE with a tag: rejected, the tag is kept (the rebuilt metadata has only `main`) ---
reset
three_inserts_edit_then_delete 2 <<'PY'
m['refs']['t'] = {'snapshot-id': chain[0], 'type': 'tag'}
PY
optimize_then_show_refs_and_rows

# --- OPTIMIZE after a rollback: rejected (the rebuild would make the rolled-back snapshot current)
reset
three_inserts_edit_then_delete 1 <<'PY'
m['current-snapshot-id'] = chain[1]
m['refs']['main']['snapshot-id'] = chain[1]
m['snapshot-log'].append({'snapshot-id': chain[1], 'timestamp-ms': m['last-updated-ms'] + 1000})
PY
optimize_then_show_refs_and_rows

# --- OPTIMIZE with `snapshots` not in commit order (the spec allows any): rejected, rows unchanged
reset
three_inserts_edit_then_delete 1 <<'PY'
m['snapshots'][1], m['snapshots'][2] = m['snapshots'][2], m['snapshots'][1]
PY
optimize_then_show_refs_and_rows

# --- OPTIMIZE keeps the retention policy of `main` (`expire_snapshots` reads it) -------------
reset
three_inserts_edit_then_delete 2 <<'PY'
m['refs']['main'].update({'min-snapshots-to-keep': 10, 'max-snapshot-age-ms': 86400000})
PY
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}"
python3 -c "
import json, sys
m = json.load(open(sys.argv[1]))
print([s['summary']['operation'] for s in m['snapshots']], sorted((k, v) for k, v in m['refs']['main'].items() if k != 'snapshot-id'))
" "$(ls -v "${TABLE_PATH}"/metadata/v*.metadata.json | tail -1)"

# --- OPTIMIZE keeps the refresh cursor: the next APPEND INCREMENTAL refresh appends only new rows
reset
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --query "
CREATE TABLE ${TABLE}_src (c0 Int32) ENGINE = MergeTree ORDER BY c0 SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE ${TABLE} (c0 Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_format_version = 2;
CREATE MATERIALIZED VIEW ${TABLE}_mv REFRESH EVERY 1 YEAR APPEND INCREMENTAL TO ${TABLE} EMPTY AS SELECT c0 FROM ${TABLE}_src;
INSERT INTO ${TABLE}_src VALUES (1), (2);
SYSTEM REFRESH VIEW ${TABLE}_mv;
SYSTEM WAIT VIEW ${TABLE}_mv;
ALTER TABLE ${TABLE} DELETE WHERE c0 = 1;
"
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}"
python3 -c "import json, sys; print([s['summary']['operation'] for s in json.load(open(sys.argv[1]))['snapshots']])" \
    "$(ls -v "${TABLE_PATH}"/metadata/v*.metadata.json | tail -1)"
${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
${CLICKHOUSE_CLIENT} --query "
INSERT INTO ${TABLE}_src VALUES (3);
SYSTEM REFRESH VIEW ${TABLE}_mv;
SYSTEM WAIT VIEW ${TABLE}_mv;
SELECT arraySort(groupArray(c0)) FROM ${TABLE};
DROP TABLE ${TABLE}_mv;
DROP TABLE ${TABLE}_src;
"

# --- OPTIMIZE keeps the writer's own summary properties (Spark streaming finds its last epoch
# through them) and recomputes the file metrics -----------------------------------------------
reset
three_inserts_edit_then_delete 1 <<'PY'
for epoch, snapshot_id in enumerate(chain):
    next(s for s in m['snapshots'] if s['snapshot-id'] == snapshot_id)['summary'].update(
        {'spark.sql.streaming.queryId': 'q', 'spark.sql.streaming.epochId': str(epoch)})
PY
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}"
python3 -c "
import json, sys
m = json.load(open(sys.argv[1]))
current = next(s for s in m['snapshots'] if s['snapshot-id'] == m['current-snapshot-id'])['summary']
print([s['summary']['operation'] for s in m['snapshots']], current.get('spark.sql.streaming.epochId'), current['total-records'])
" "$(ls -v "${TABLE_PATH}"/metadata/v*.metadata.json | tail -1)"

# --- OPTIMIZE of append A (with a Spark marker) -> position delete -> append B keeps A an ancestor
# of the current snapshot: the marker stays reachable through the parents and OPTIMIZE runs again
reset
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --query "
CREATE TABLE ${TABLE} (c0 Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_format_version=2, allow_experimental_iceberg_compaction=1;
INSERT INTO ${TABLE} VALUES (1), (2);
"
python3 -c "
import json, os, re, sys
d = sys.argv[1]
n = max(int(x.group(1)) for f in os.listdir(d) if (x := re.fullmatch(r'v(\d+)\.metadata\.json', f)))
m = json.load(open(os.path.join(d, f'v{n}.metadata.json')))
m['snapshots'][0]['summary'].update({'spark.sql.streaming.queryId': 'q', 'spark.sql.streaming.epochId': '0'})
m['last-updated-ms'] += 1000
json.dump(m, open(os.path.join(d, f'v{n + 1}.metadata.json'), 'w'))
" "${TABLE_PATH}/metadata"
${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=0 --query "
ALTER TABLE ${TABLE} DELETE WHERE c0 = 1;
INSERT INTO ${TABLE} VALUES (3);
"
optimize_then_show_ancestry_and_rows() {
    ${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}" 2>&1 | grep -oF "NOT_IMPLEMENTED" | head -1
    python3 -c "
import json, sys
m = json.load(open(sys.argv[1]))
by_id = {s['snapshot-id']: s for s in m['snapshots']}
s, ops, epoch = by_id.get(m['current-snapshot-id']), [], None
while s:
    ops.append(s['summary']['operation'])
    epoch = epoch or s['summary'].get('spark.sql.streaming.epochId')
    s = by_id.get(s.get('parent-snapshot-id'))
print(ops, epoch)
" "$(ls -v "${TABLE_PATH}"/metadata/v*.metadata.json | tail -1)"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
    ${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(c0)) FROM ${TABLE}"
}
optimize_then_show_ancestry_and_rows
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} DELETE WHERE c0 = 2"
optimize_then_show_ancestry_and_rows

# The server must still be alive after all scenarios (no abort).
${CLICKHOUSE_CLIENT} --query "SELECT 1"

reset
