#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: ATTACH ... UUID requires an Atomic database.
# no-replicated-database: a Replicated database rewrites the UUID of an ATTACHed table.
# escape_index_filenames defaulted to false before 26.1, so a table created on an older version can
# already hold two skip indices that resolve to the same base stream name. CREATE and a full-definition
# ATTACH reject that pair now, but a stored table must still load: refusing it would turn a data bug
# into a startup failure. The check logs an error instead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A fresh UUID per run keeps this test safe to run in parallel with itself.
uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")

# A table stored by an older version is emulated in a clickhouse-local data directory: it is created
# with placeholder index names, its stored definition is rewritten to the real ones, and the next
# start loads it.
data="${CLICKHOUSE_TMP:?}/04654_data"
local_query () { ${CLICKHOUSE_LOCAL} --path="${data}" "$@"; }
# $1: table, $2: its columns and indices, then pairs of a placeholder and the text that replaces it.
store_table () {
    local tbl="$1" body="$2" stored="raw_blob" found="1"
    shift 2
    while [ $# -gt 0 ]; do stored="replaceOne(${stored}, '$1', '$2')"; found="${found} AND position(raw_blob, '$1') > 0"; shift 2; done
    local_query -q "
        CREATE TABLE ${tbl} (${body}) ENGINE = MergeTree ORDER BY k
        SETTINGS escape_index_filenames = 0, allow_experimental_text_index_phrase_search = 1"
    ${CLICKHOUSE_LOCAL} --param_metadata="${data}/metadata/default/${tbl}.sql" --param_copy="${data}.sql" -q "
        SET engine_file_truncate_on_insert = 1;
        SELECT throwIf(NOT (${found}), 'a placeholder is missing') FROM file({metadata:String}, 'RawBLOB') FORMAT Null;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB') SELECT ${stored} FROM file({metadata:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
}

definition="(k UInt64, s String, w UInt64,
    INDEX a(s) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
    INDEX \`a.dct\` w TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS escape_index_filenames = 0"

${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_attach_collide"

# CREATE is rejected.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_attach_collide ${definition}" 2>&1 \
    | grep -c -m1 "BAD_ARGUMENTS"

# A full-definition ATTACH of the very same definition is validated like CREATE.
${CLICKHOUSE_CLIENT} -q "ATTACH TABLE t_attach_collide UUID '${uuid}' ${definition}" 2>&1 \
    | grep -c -m1 "collision in file name skp_idx_a.dct"

# The same definition stored by an older version loads, and the collision is reported as an error in the log.
store_table t_attach_collide "k UInt64, s String, w UInt64,
    INDEX a(s) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
    INDEX a_dct w TYPE set(100) GRANULARITY 1" 'INDEX a_dct' 'INDEX `a.dct`'
local_query --log-level=error --logger.console=1 -q "SELECT 1" 2>&1 \
    | grep -c -m1 "Table definition is incorrect.*collision in file name skp_idx_a.dct"

local_query -q "SELECT count() FROM t_attach_collide"
local_query -q "DROP TABLE t_attach_collide"

# An inert index type writes no files, so it can never collide with anything and must not be
# reported. Only a stored definition reaches an inert index: its validator rejects a fresh one
# outright. A non-inert index in the same shape is reported, which is what makes the negative
# assertion discriminating.
store_table t_inert "k UInt64, s String, w UInt64,
    INDEX a(s) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
    INDEX a_dct w > 0 TYPE minmax GRANULARITY 1" 'INDEX a_dct w > 0 TYPE minmax' 'INDEX `a.dct` w > 0 TYPE hypothesis'
local_query --log-level=error --logger.console=1 -q "SELECT 1" 2>&1 | grep -c "collision in file name"

local_query -q "SELECT count() FROM t_inert"
local_query -q "SELECT type FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_inert' AND name = 'a.dct'"
local_query -q "DROP TABLE t_inert"

store_table t_not_inert "k UInt64, s String, w UInt64,
    INDEX a(s) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
    INDEX a_dct w TYPE minmax GRANULARITY 1" 'INDEX a_dct' 'INDEX `a.dct`'
local_query --log-level=error --logger.console=1 -q "SELECT 1" 2>&1 | grep -c -m1 "collision in file name"

local_query -q "DROP TABLE t_not_inert"

# An index whose description stored-definition validation tolerates but whose creator rejects must not
# stop the table from loading. `bloomFilterIndexValidator` checks its arguments only for a fresh
# definition, while `bloomFilterIndexCreator` does an unconditional `safeGet<Float64>`, so an integer
# argument reaches the creator and throws BAD_GET. There is no colliding index here at all: the only
# reason this definition meets the check is that the check constructs every index.
store_table t_uncheckable "k UInt64, w UInt64,
    INDEX i w TYPE bloom_filter(0.5) GRANULARITY 1" 'bloom_filter(0.5)' 'bloom_filter(1)'
load_output=$(local_query --log-level=warning --logger.console=1 -q "SELECT 1" 2>&1)

# The creator's error is reported and the index is skipped, not propagated.
echo "${load_output}" | grep -c -m1 "Skipping index 'i' of type 'bloom_filter'"
echo "${load_output}" | grep -c -m1 "Bad get: has UInt64, requested Float64"
# The table loaded and is queryable.
local_query -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_uncheckable'"
local_query -q "SELECT count() FROM t_uncheckable"
local_query -q "DROP TABLE t_uncheckable"

# The same definition via CREATE is still rejected: there the validator checks the arguments, so
# tolerating construction failure for a stored definition does not let a malformed new one through.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_uncheckable (k UInt64, w UInt64,
        INDEX i w TYPE bloom_filter(1) GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k
" 2>&1 | grep -c -m1 "BAD_ARGUMENTS"

# Both bases are long enough to be replaced by a hash, so the reported name is the hashed one and the
# hint about `replace_long_file_name_to_hash` is appended. The expected hash is derived here rather
# than hardcoded, the way 02869_insert_filenames_collisions does it for columns.
long_name="a_text_index_with_a_deliberately_very_long_name"
expected_hash=$(${CLICKHOUSE_CLIENT} -q \
    "SELECT lower(hex(reverse(CAST(sipHash128('skp_idx_${long_name}.dct'), 'FixedString(16)'))))")

hashed_error=$(${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_hashed (k UInt64, s String, w UInt64,
        INDEX \`${long_name}\`(s) TYPE text(tokenizer = ngrams(3)) GRANULARITY 1,
        INDEX \`${long_name}.dct\` w TYPE set(100) GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k
    SETTINGS escape_index_filenames = 0, replace_long_file_name_to_hash = 1, max_file_name_length = 42
" 2>&1)

echo "${hashed_error}" | grep -c -m1 "BAD_ARGUMENTS"
echo "${hashed_error}" | grep -c -m1 "collision in file name ${expected_hash}"
# Anchored on the hint sentence: the bare setting name also appears in the echoed query text.
echo "${hashed_error}" | grep -c -m1 "see setting 'replace_long_file_name_to_hash'"

# A table that already holds a colliding pair must stay alterable - loading it and then freezing its
# schema would defeat the point - but only while the contested base keeps holding the same data files
# written by the same owners. The cases below pin both halves of that boundary.
text_and="k UInt64, s String, w UInt64,
    INDEX a(s) TYPE text(tokenizer = ngrams(3), support_phrase_search = 1) GRANULARITY 1,"

# 1. An ALTER that touches no index at all is accepted.
store_table t_alter_unrelated "${text_and} INDEX a_pos w TYPE minmax GRANULARITY 1" 'INDEX a_pos' 'INDEX `a.pos`'
local_query -q "ALTER TABLE t_alter_unrelated ADD COLUMN zz UInt8" 2>&1 | grep -c "BAD_ARGUMENTS"

# 2. An ADD INDEX introducing a collision on a DIFFERENT base is still refused, so grandfathering is
# scoped to the contested base rather than being a table-wide bypass.
local_query -q "ALTER TABLE t_alter_unrelated ADD INDEX \`a.pst\` w TYPE minmax GRANULARITY 1" 2>&1 \
    | grep -c -m1 "BAD_ARGUMENTS"

# 3. DROP INDEX of the colliding index still works: it is the repair path.
local_query -q "ALTER TABLE t_alter_unrelated DROP INDEX \`a.pos\` SETTINGS mutations_sync = 2" 2>&1 \
    | grep -c "BAD_ARGUMENTS"
local_query -q "SELECT groupArray(name) FROM system.data_skipping_indices
    WHERE database = currentDatabase() AND table = 't_alter_unrelated'"
local_query -q "DROP TABLE t_alter_unrelated SYNC"

# 4. CLEAR INDEX keeps the index in metadata, so the collision survives into the post-ALTER metadata
# and this is accepted only because it is grandfathered.
store_table t_alter_clear "${text_and} INDEX a_pos w TYPE minmax GRANULARITY 1" 'INDEX a_pos' 'INDEX `a.pos`'
local_query -q "ALTER TABLE t_alter_clear CLEAR INDEX a SETTINGS mutations_sync = 2" 2>&1 \
    | grep -c "BAD_ARGUMENTS"
local_query -q "DROP TABLE t_alter_clear SYNC"

# 5. TWO pre-existing colliding bases on one table: both must be recorded, so the collector cannot
# stop at the first collision it finds.
store_table t_alter_two "${text_and}
    INDEX a_pos w TYPE minmax GRANULARITY 1,
    INDEX a_pst w TYPE minmax GRANULARITY 1" 'INDEX a_pos' 'INDEX `a.pos`' 'INDEX a_pst' 'INDEX `a.pst`'
local_query -q "ALTER TABLE t_alter_two ADD COLUMN zz UInt8" 2>&1 | grep -c "BAD_ARGUMENTS"
local_query -q "DROP TABLE t_alter_two SYNC"

# A projection is its own filename namespace, and grandfathering is per namespace for the same
# reason. It is not asserted here: a projection's parser accepts no INDEX clause, so its only indices
# are the implicit `auto_minmax_index_<column>` ones, which are minmax (a single `""` substream) over
# distinct column names and therefore always resolve to distinct bases. No colliding projection can
# be built, so a case for it would pass without exercising anything.

# 6. The same-name TYPE CHANGE on the contested base. The owner names are unchanged, but `minmax`
# writes `.idx2` while `set` writes `.idx`, which is the data file the text index's positional
# substream already writes - the shape that aborts a merge. It must be ONE statement: split in two,
# the DROP completes first and the ADD is refused as an ordinary new claimant instead, which does not
# exercise the grandfathering key at all.
store_table t_alter_retype "${text_and} INDEX a_pos w TYPE minmax GRANULARITY 1" 'INDEX a_pos' 'INDEX `a.pos`'
local_query -q "
    ALTER TABLE t_alter_retype DROP INDEX \`a.pos\`, ADD INDEX \`a.pos\` w TYPE set(100) GRANULARITY 1" 2>&1 \
    | grep -c -m1 "BAD_ARGUMENTS"
# On the very same table an unrelated ALTER must still succeed, else a case that refuses everything
# (because grandfathering never fires at all) would read as green.
local_query -q "ALTER TABLE t_alter_retype ADD COLUMN zz UInt8" 2>&1 | grep -c "BAD_ARGUMENTS"
local_query -q "DROP TABLE t_alter_retype SYNC"

# Turning escaping off makes a previously clean pair collide. The pre-existing map is resolved with
# the OLD setting, so this collision is new and still refused.
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_alter_unescape SYNC"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_alter_unescape (k UInt64, s String, w UInt64,
    INDEX a(s) TYPE text(tokenizer = ngrams(3), support_phrase_search = 1) GRANULARITY 1,
    INDEX \`a.pos\` w TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k
    SETTINGS escape_index_filenames = 1, allow_experimental_text_index_phrase_search = 1"
${CLICKHOUSE_CLIENT} -q "ALTER TABLE t_alter_unescape MODIFY SETTING escape_index_filenames = 0" 2>&1 \
    | grep -c -m1 "BAD_ARGUMENTS"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_alter_unescape SYNC"
