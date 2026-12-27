#!/bin/bash

ROOT_PATH="."
# The checks are independent: they run in parallel, and their outputs are printed in order.
O=$(mktemp -d)
trap 'rm -rf "$O"' EXIT

# Queries to system.query_log/system.query_thread_log should have current_database = currentDatabase() condition
# NOTE: it is not that accurate, but at least something.
{
tests_with_query_log=( $(
    find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' |
        xargs grep --with-filename -e system.query_log -e system.query_thread_log | cut -d: -f1 | sort -u
) )
# log_comment also includes database, and it is sometimes more convenient, since for remote queries current_database is not set
printf '%s\0' "${tests_with_query_log[@]}" |
    xargs -0 -r grep -LE -e 'database.*currentDatabase' -e 'database.*current_database' -e 'database.*\$CLICKHOUSE_DATABASE' \
        -e 'log_comment.*currentDatabase' -e 'log_comment.*\$CLICKHOUSE_DATABASE' |
    sed 's|^|Query to system.query_log/system.query_thread_log does not have current_database = currentDatabase() condition in |'
} > "$O/01" 2>&1 &

# Queries to system.text_log/system.zookeeper_log should have an event_time condition: the tables are large on CI servers,
# and a full scan exceeds max_rows_to_read of the test profile. A test that must scan it all sets max_rows_to_read = 0.
{
tests_with_large_log=( $(
    find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' |
        xargs grep --with-filename -E 'system\.(text_log|zookeeper_log)\b' | grep -vE '^[^:]*:\s*(--|#)' | cut -d: -f1 | sort -u
) )
printf '%s\0' "${tests_with_large_log[@]}" |
    xargs -0 -r grep -LiE '\bevent_time(_microseconds)?\s*(>|<|=|BETWEEN\b)|max_rows_to_read\s*=\s*0' |
    sed 's|^|Query to system.text_log/system.zookeeper_log does not have an event_time condition in |'
} > "$O/02" 2>&1 &

{
grep -iE 'SYSTEM STOP MERGES;?$' -R $ROOT_PATH/tests/queries && echo "Merges cannot be disabled globally in fast/stateless tests, because it will break concurrently running queries"
} > "$O/03" 2>&1 &

# Queries to:
{
tables_with_database_column=(
    system.tables
    system.parts
    system.detached_parts
    system.parts_columns
    system.columns
    system.projection_parts
    system.mutations
)
# should have database = currentDatabase() condition
#
# NOTE: it is not that accurate, but at least something.
tests_with_database_column=( $(
    find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' |
        xargs grep --with-filename $(printf -- "-e %s " "${tables_with_database_column[@]}") |
        grep -v -e ':--' -e ':#' |
        # to exclude clickhouse-local flags: --only-system-tables and --no-system-tables.
        grep -v -e '--[a-zA-Z-]*system[a-zA-Z-]*' |
        cut -d: -f1 | sort -u
) )
# The last pattern is an explicit database.
printf '%s\0' "${tests_with_database_column[@]}" |
    xargs -0 -r grep -LE -e 'database.*currentDatabase' -e 'database.*\$CLICKHOUSE_DATABASE' -e "database[ ]*=[ ]*'" |
    sed "s|^|Queries to ${tables_with_database_column[*]} does not have database = currentDatabase()/\\\$CLICKHOUSE_DATABASE condition in |"
} > "$O/04" 2>&1 &

# Queries with ReplicatedMergeTree
# NOTE: it is not that accurate, but at least something.
{
tests_with_replicated_merge_tree=( $(
    find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' |
        xargs grep --with-filename -e "Replicated.*MergeTree[ ]*(.*" | cut -d: -f1 | sort -u
) )
for test_case in "${tests_with_replicated_merge_tree[@]}"; do
    case "$test_case" in
        *.gen.*)
            ;;
        *.sh)
            test_case_zk_prefix="\(\$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX\|\${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}\|{database}\)"
            grep -q -e "Replicated.*MergeTree[ ]*(.*$test_case_zk_prefix" "$test_case" || echo "Replicated.*MergeTree should contain '$test_case_zk_prefix' in zookeeper path to avoid overlaps ($test_case)"
            ;;
        *.sql|*.sql.j2)
            test_case_zk_prefix="\({database}\|currentDatabase()\|{uuid}\|{default_path_test}\)"
            grep -q -e "Replicated.*MergeTree[ ]*(.*$test_case_zk_prefix" "$test_case" || echo "Replicated.*MergeTree should contain '$test_case_zk_prefix' in zookeeper path to avoid overlaps ($test_case)"
            ;;
        *.py)
            # Right now there is not such tests anyway
            echo "No ReplicatedMergeTree style check for *.py ($test_case)"
            ;;
    esac
done
} > "$O/05" 2>&1 &

# Check for existence of __init__.py files
# This check is necessary to prevent issues with Python imports when test directories are missing this file.
# See https://stackoverflow.com/questions/53918088/import-file-mismatch-in-pytest
{
for i in "${ROOT_PATH}"/tests/integration/test_*; do FILE="${i}/__init__.py"; [ ! -f "${FILE}" ] && echo "${FILE} should exist for every integration test"; done
} > "$O/06" 2>&1 &

# Docker compose files in integration tests should not use :latest for third-party images,
# because it leads to non-reproducible builds and unexpected breakage when upstream images change.
# ClickHouse-owned images with ${VAR:-latest} pattern are excluded since the variable is set in CI.
{
find "${ROOT_PATH}/tests/integration/compose" -name '*.yml' -print0 | xargs -0 grep -P 'image:\s*\S+:latest\s*$' | grep -v '\${\|clickhouse/' && echo "Docker compose files should use pinned versions instead of :latest for third-party images"
} > "$O/07" 2>&1 &

# A leaf test file cannot share a fixture with another file, so a session-scoped fixture there only
# defers its teardown to the end of the pytest session, keeping the cluster's containers and their
# memory for the rest of the job. tests/integration/conftest.py is where session scope belongs.
{
grep -rlE --include='test*.py' "scope[[:space:]]*=[[:space:]]*['\"]session['\"]" "${ROOT_PATH}"/tests/integration/test_*/ \
    && echo "Integration test fixtures should be module-scoped, not session-scoped"
} > "$O/08" 2>&1 &

# Check for executable bit on non-executable files
{
git ls-files -s $ROOT_PATH/{src,base,programs,utils,tests,docs,cmake} | \
    awk '$1 != "120000" && $1 != "100644" { print $4 }' | grep -E '\.(cpp|h|sql|j2|xml|reference|txt|md)$' && echo "These files should not be executable."
} > "$O/09" 2>&1 &

# Check for BOM. One pass finds the files with any of them, which are then told apart.
{
bom_files=$(
    find $ROOT_PATH/{src,base,programs,utils,tests,docs,cmake} -name '*.md' -or -name '*.cpp' -or -name '*.h' |
        xargs grep -l -F -e $'\xEF\xBB\xBF' -e $'\xFF\xFE' -e $'\xFE\xFF'
)
if [ -n "$bom_files" ]; then
    echo "$bom_files" | xargs grep -l -F $'\xEF\xBB\xBF' | grep -P '.' && echo "Files should not have UTF-8 BOM"
    echo "$bom_files" | xargs grep -l -F $'\xFF\xFE' | grep -P '.' && echo "Files should not have UTF-16LE BOM"
    echo "$bom_files" | xargs grep -l -F $'\xFE\xFF' | grep -P '.' && echo "Files should not have UTF-16BE BOM"
fi
} > "$O/10" 2>&1 &

# Ensure that functions do not hold copy of ContextPtr
#
# ContextPtr holds lots of different stuff, including some caches, so prefer to
# use weak_ptr or copy relevant info from Context, to avoid extending lifetime
# of other objects.
{
FUNCTIONS_CONTEXT_PTR_EXCEPTIONS=(
    # These functions genuinely need live context at execution time
    # (dictionary loading, join access, ZooKeeper, ML prediction,
    # complex type resolution for DateTime/Interval/Tuple arithmetic,
    # AI provider calls)
    # and cannot use WithContext (weak_ptr) because the context may expire
    # in deferred execution paths (default expressions, async inserts).
    -e /FunctionsExternalDictionaries.h
    -e /FunctionJoinGet.cpp
    -e /generateSerialID.cpp
    -e /evalMLMethod.cpp
    -e /FunctionNaiveBayesClassifier.cpp
    -e /FunctionPredictXGBoost.cpp
    -e /FunctionBinaryArithmetic.h
    -e /FunctionUnaryArithmetic.h
    -e /ITupleFunction.h
    -e /LeastGreatestGeneric.h
    -e /midpoint.h
    -e /formatRow.cpp
    -e /structureToFormatSchema.cpp
    -e /UserDefined/
    -e /FunctionBaseAI.h
    -e /aiEmbed.cpp
    -e /aiSimilarity.cpp
    # `KQLPlanBuilder` is an analysis-time helper, not a function: it is created inside
    # `buildImpl`, uses the context only to look up the delegates it composes, and is
    # destroyed before the resulting `FunctionKQLPlan` (which holds no context) executes.
    -e /Kusto/KQLPlan.h
)
find $ROOT_PATH/src/Functions -type f | xargs grep -l 'ContextPtr [a-z_]*;' | grep -v "${FUNCTIONS_CONTEXT_PTR_EXCEPTIONS[@]}" | grep -P '.' && echo "Avoid holding a copy of ContextPtr in Functions"
} > "$O/11" 2>&1 &

# Ensure that functions do not use WithContext, since this may lead to expired context (when it is used in MergeTree).
{
FUNCTIONS_WITH_CONTEXT_EXCEPTIONS=(
    # It is OK to have WithContext for derived classes from IFunctionOverloadResolver
    -e /FunctionJoinGet.cpp
    -e /reverse.cpp
    -e /formatRow.cpp
    # Store global context
    -e /ExternalUserDefinedExecutableFunctionsLoader.cpp
    -e /UserDefined/
    # Used only in getReturnTypeImpl()
    -e /array/arrayReduce.cpp
    -e /array/arrayReduceInRanges.cpp
    # Always constant
    -e /connectionId.cpp
    # Do not leak HTTP headers to MergeTree
    -e /getClientHTTPHeader.cpp
    # Avoid leaking
    -e /getMergeTreeSetting.cpp
    -e /getScalar.cpp
    -e /getSetting.cpp
    -e /hasColumnInTable.cpp
    -e /initializeAggregation.cpp
    # Overload resolvers for the KQL dialect: they only need the context to look up the
    # function they delegate to, and that happens during analysis, not execution.
    -e /Kusto/
    # Diagnostic helper, the file is disabled via `#if 0` in production builds;
    # `WithContext` is required so `trap('access context')` exercises runtime context access.
    -e /trap.cpp
    # Defer query-context access to `executeImpl` so the function can be instantiated
    # without a query context (e.g. by `system.functions` which only needs to read
    # `getSignatureString`). These are non-deterministic functions and are not used
    # in default expressions.
    -e /FunctionsTransactionCounters.cpp
    -e /FunctionNaiveBayesClassifier.cpp
    # Holds the context weakly and only touches it from getReturnTypeImpl (type analysis, while the
    # context is alive); executeImpl uses builders precomputed at construction time and never reaches
    # getContext(), so a stored expression stays evaluable after its query context is gone. See #54890.
    -e /FunctionBinaryArithmetic.h
)
find $ROOT_PATH/src/Functions -type f | xargs grep -l 'WithContext(' | grep -v "${FUNCTIONS_WITH_CONTEXT_EXCEPTIONS[@]}" | grep -P '.' && echo "Avoid using WithContext in Functions"
} > "$O/12" 2>&1 &

# Conflict markers
{
find $ROOT_PATH/{src,base,programs,utils,tests,docs,cmake} -name '*.md' -or -name '*.cpp' -or -name '*.h' |
    xargs grep -P '^(<<<<<<<|=======|>>>>>>>)$' | grep -P '.' && echo "Conflict markers are found in files"
} > "$O/13" 2>&1 &

# DOS/Windows newlines
{
find $ROOT_PATH/{base,src,programs,utils,docs} -name '*.md' -or -name '*.h' -or -name '*.cpp' -or -name '*.js' -or -name '*.py' -or -name '*.html' | xargs grep -l -P '\r$' && echo "^ Files contain DOS/Windows newlines (\r\n instead of \n)."
} > "$O/14" 2>&1 &

# Check for misuse of timeout in .sh tests
{
find $ROOT_PATH/tests/queries -name '*.sh' |
    grep -vP 'queries/shell_config\.sh|02835_drop_user_during_session|02922_deduplication_with_zero_copy|00738_lock_for_inner_table|shared_merge_tree|_sc_|03710_parallel_alter_comment_rename_selects' |
    xargs grep -l -P 'export -f' |
    xargs grep -l -F 'timeout' &&
    echo ".sh tests cannot use the 'timeout' command, because it leads to race conditions, when the timeout is expired, and waiting for the command is done, but the server still runs some queries"
} > "$O/15" 2>&1 &

# Check for timeout with --signal but without --kill-after in .sh tests.
# Without --kill-after, if the process ignores the signal, timeout hangs
# indefinitely, causing the test to hit the hard timeout limit.
{
tests_with_timeout_signal=( $(
    find $ROOT_PATH/tests/queries -name '*.sh' -print0 |
        xargs -0 grep -lP 'timeout\s+.*(-s|--signal)[\s=]' |
        sort -u
) )
for test_case in "${tests_with_timeout_signal[@]}"; do
    grep -qP 'kill-after' "$test_case" || echo "Test using 'timeout --signal' without '--kill-after' will hang if the process ignores the signal: $test_case"
done
} > "$O/16" 2>&1 &

{
find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' | xargs grep --with-filename -i -E -e 'system\s*flush\s*logs\s*(;|$|")' && echo "Please use SYSTEM FLUSH LOGS log_name over global SYSTEM FLUSH LOGS"
} > "$O/17" 2>&1 &

# Global SYSTEM FLUSH ASYNC INSERT QUEUE drains buffered async inserts of every
# table on the server, so it corrupts parallel tests that keep entries buffered
# (e.g. to flush after an ALTER). Always scope it to a table.
# Skip comment lines and EXPLAIN SYNTAX (the parser grammar test uses the bare form).
{
find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' | xargs grep --with-filename -i -E -e "system\s*flush\s*async\s*insert\s*queue\s*(;|\$|\"|')" | grep -vE ':[[:space:]]*(--|#)' | grep -vi 'EXPLAIN' && echo "Please use SYSTEM FLUSH ASYNC INSERT QUEUE table over global SYSTEM FLUSH ASYNC INSERT QUEUE"
} > "$O/18" 2>&1 &

# Tests with SYSTEM DROP should have no-parallel tag, because SYSTEM DROP commands
# (like SYSTEM DROP ... CACHE, SYSTEM DROP REPLICA, etc.) affect server-wide shared state
# and interfere with other tests running concurrently.
#
# Known exceptions where the command does not affect the shared server:
# - 04307, 04339, 04350, 06321: the SYSTEM DROP text appears only inside SQL string literals passed to
#   parseQueryToJSON/formatQueryFromJSON/formatQuery for AST round-trip and validation testing; nothing is executed.
# - 04665: likewise, the SYSTEM DROP text is only passed to formatQuerySingleLine to check that
#   `WITH TABLES` survives a format -> parse round-trip; nothing is executed.
# - 05316, 05321: every SYSTEM DROP runs in a separate clickhouse-local process with its own configuration and
#   filesystem cache directory, so it does not touch the shared server.
{
tests_with_system_drop=( $(
    find $ROOT_PATH/tests/queries -iname '*.sql' -or -iname '*.sh' -or -iname '*.py' -or -iname '*.j2' |
        xargs grep -liP 'system\s+drop' |
        grep -vP '04307_ast_json_roundtrip_lossless|04339_ast_json_review_followup_hardening|04350_ast_json_parser_impossible_field_combinations|04665_system_drop_db_replica_with_tables_roundtrip|05316_query_cache_on_disk_drop|05321_query_cache_on_disk_drop_keeps_other_data|06321_ast_json_system_drop_replica_with_tables' |
        sort -u
) )
for test_case in "${tests_with_system_drop[@]}"; do
    # `SYSTEM DROP FILESYSTEM CACHE '<name>'` affects only the named cache, not the
    # server-wide state, so a test which drops the cache it created itself can run in
    # parallel. Skip a test if every `SYSTEM DROP` in it drops a cache by name.
    grep -oiP "system\s+drop(\s+filesystem\s+cache\s+'[^']+')?" "$test_case" |
        grep -qivP "filesystem\s+cache\s+'" || continue
    grep -qP '(--|#)\s*[Tt]ags:.*no-parallel' "$test_case" || echo "Test with SYSTEM DROP should have no-parallel tag: $test_case"
done
} > "$O/19" 2>&1 &

# Shell tests that send HTTP requests via curl and then check system log tables
# must use a retry loop around SYSTEM FLUSH LOGS, because the query_log entry is
# written after the HTTP response is sent (see executeQuery.cpp).
# https://github.com/ClickHouse/ClickHouse/issues/84364
#
# Known exceptions where the retry is not needed:
# - 00956: checks for ABSENCE of secrets in logs, missing entries = pass
# - 02122: curl reads FROM query_log, doesn't send queries being checked
# - 02125: curl sends mutations, part_log is checked for merges
# - 03229: SYSTEM FLUSH ASYNC INSERT QUEUE synchronizes before FLUSH LOGS
# - 03760: checks for absence of error in text_log
{
curl_flush_logs_tests=( $(
    find $ROOT_PATH/tests/queries -iname '*.sh' |
        xargs grep -l -E 'CLICKHOUSE_CURL|curl ' |
        xargs grep -l -iE 'system\.(query_log|query_views_log|text_log|trace_log|asynchronous_insert_log|part_log)' |
        xargs grep -l -iE 'SYSTEM\s+FLUSH\s+LOGS' |
        grep -vP '00956_sensitive_data_masking|02122_join_group_by_timeout|02125_many_mutations|03229_async_insert_alter|03760_keep_alive_insert_select' |
        sort -u
) )
for test_case in "${curl_flush_logs_tests[@]}"; do
    has_retry=false
    # for ... seq/range ... sleep pattern
    if grep -qP 'for .* in .*(seq|\{)' "$test_case" && grep -q 'sleep' "$test_case"; then has_retry=true; fi
    # while ... sleep/break pattern
    if grep -qP 'while ' "$test_case" && (grep -q 'sleep' "$test_case" || grep -q 'break' "$test_case"); then has_retry=true; fi
    if [ "$has_retry" = false ]; then
        echo "$test_case uses curl and SYSTEM FLUSH LOGS without a retry loop. Add a retry loop to handle the race between HTTP response and log entry writing. See https://github.com/ClickHouse/ClickHouse/issues/84364"
    fi
done
} > "$O/20" 2>&1 &

# Unbounded loops spin forever on the host when the runner dies before `clickhouse-test` kills the test.
{
git grep -nP '^[^#]*\bwhile\s+(true|:)\s*(;|$)' -- "$ROOT_PATH/tests/queries/0_stateless/*.sh" "$ROOT_PATH/tests/queries/0_stateless/*.lib" &&
    echo "Use 'while clickhouse_test_time_left' instead of an unbounded loop in tests, see shell_config.sh"
} > "$O/21" 2>&1 &

# `clickhouse-test` passes non-SQL tests to the interpreter for their extension (`TEST_INTERPRETERS`), so the shebang
# must name that interpreter.
{
for ext_shebang in "sh:#!/usr/bin/env bash" "py:#!/usr/bin/env python3" "expect:#!/usr/bin/expect -f"; do
    awk -v shebang="${ext_shebang#*:}" 'FNR == 1 && $0 != shebang {print FILENAME ": the first line must be \"" shebang "\""}' \
        "$ROOT_PATH"/tests/queries/0_stateless/*."${ext_shebang%%:*}"
done
} > "$O/22" 2>&1 &

# These hash functions throw `SUPPORT_IS_DISABLED` in the OpenSSL FIPS mode.
{
git grep -lP '^(?!\s*(--|#)).*\b(MD4|MD5|SHA1|RIPEMD160|keccak256)\s*\(' -- \
    "$ROOT_PATH/tests/queries/0_stateless/*.sql" "$ROOT_PATH/tests/queries/0_stateless/*.sh" "$ROOT_PATH/tests/queries/0_stateless/*.j2" |
    xargs -r grep -L 'no-openssl-fips' |
    sed 's/$/: calls a hash function that is not available in the OpenSSL FIPS mode. Use another hash (`sipHash128`, `SHA256`) unless the test needs this one, then add the `no-openssl-fips` tag/'
} > "$O/23" 2>&1 &

# CLICKHOUSE_URL already includes "?"
{
git grep -P 'CLICKHOUSE_URL(|_HTTPS)(}|}/|/|)\?' -- "$ROOT_PATH/tests/queries/0_stateless/*.sh" && echo "CLICKHOUSE_URL already includes '?', use '&' to append query parameters"
} > "$O/24" 2>&1 &

# Large files checked into git.
# Every byte committed is cloned by every contributor forever and cannot be removed without history rewriting.
# Binary blobs (JARs, archives, .so, datasets) should be downloaded at test time or built from source.
{
MAX_FILE_SIZE=$((5 * 1024 * 1024))  # 5 MB
LARGE_FILE_WHITELIST=(
    # Legitimate test data that is hard to generate at runtime
    -e multi_column_bf.gz.parquet
    -e ghdata_sample.json
    -e test_01946.zstd
    -e e60db19f11f94175ac682c5898cce0f77cc508ea.tar.gz
    -e npy_big.npy
    -e string_int_list_inconsistent_offset_multiple_batches.parquet
    -e known_failures.txt
    -e keeper-java-client-test.jar
    -e docs/gt-lock.json
)
# GNU stat (Linux) uses -c, BSD stat (macOS) uses -f — detect once instead of failing per file.
if stat -c '%s %n' /dev/null >/dev/null 2>&1; then
    STAT_FMT_FLAG='-c'
    STAT_FMT='%s %n'
else
    STAT_FMT_FLAG='-f'
    STAT_FMT='%z %N'
fi
# Bulk stat all tracked files via xargs (avoids fork-per-file which takes minutes on large repos).
git ls-files -z "$ROOT_PATH" | xargs -0 stat "$STAT_FMT_FLAG" "$STAT_FMT" 2>/dev/null \
    | awk -v limit="$MAX_FILE_SIZE" '$1 > limit { print substr($0, index($0, $2)) }' \
    | grep -v "${LARGE_FILE_WHITELIST[@]}" \
    | while IFS= read -r file; do
        echo "File $file is larger than 5 MB. Large files should not be committed to git — download them at test time or build from source instead."
    done
} > "$O/25" 2>&1 &

# The analyzer has been enabled by default since ClickHouse 24.3, so it is no longer "new".
# Do not describe it as "new analyzer" or "new query analyzer" in documentation or comments;
# write "the analyzer" or "Analyzer" instead.
# Historical changelogs are excluded on purpose: they are a fixed record of past releases.
# The exclusion covers only the versioned release-note files inside `changelogs/` directories
# and the aggregated `changelog.md`/`changelog.mdx` files. The `private-changelogs/` directory
# of the private repository (where this check also runs, on the synced tree) is excluded as a
# whole: it contains nothing but release records, some of them named by release codename
# without a version prefix (e.g. `pegasus.md`). Live pages stay enforced, including
# the landing/status/security pages that sit inside `changelogs/` directories (`index.mdx`,
# `release-notes-index.mdx`, `release-status.mdx`, `security-changelog.mdx`) and docs whose path
# merely contains the substring "changelog" (`keeper_changelogs.md`, `changelog_entry_guidelines.md`).
# The pattern requires a space or hyphen between the words, so code identifiers that use
# underscores (e.g. `use_new_analyzer`) are intentionally not matched. Besides the adjacent
# forms ("new analyzer", "new query analyzer"), it also catches the split phrasing
# "new and (the) old analyzer", where "new" refers to the analyzer at a distance.
# A second pass additionally catches wrapped comments where "new" ends one line and
# "analyzer" continues on the next (possibly after a comment leader such as `--`, `#`,
# `//` or `*`), which the line-oriented pattern above cannot see across the newline.
{
analyzer_wording_files=$(
    git ls-files $ROOT_PATH/src $ROOT_PATH/base $ROOT_PATH/programs $ROOT_PATH/utils $ROOT_PATH/docs $ROOT_PATH/tests |
        grep -E '\.(md|mdx|cpp|h|sql|sh|py|j2)$' |
        grep -vE '(^|/)changelogs/(.+/)?v?[0-9][^/]*$|(^|/)private-changelogs/|(^|/)changelog\.mdx?$' |
        # Both passes below need the word: a fixed-string search spares them from reading the other files.
        xargs grep -liF analyzer 2>/dev/null
)
{
    # Adjacent forms on a single line, reported with the file name and line number.
    echo "$analyzer_wording_files" |
        xargs grep -HniP '\bnew([ \t]+and[ \t]+(the[ \t]+)?old)?[ \t-]+(query[ \t-]+)?analyzer\b' 2>/dev/null
    # Wrapped comments spanning a single newline. The "-z" mode treats each file as one record
    # so the pattern can match across the line break; it is anchored to exactly one newline to
    # avoid matching a distant "new" and "analyzer" that merely appear in the same file.
    echo "$analyzer_wording_files" |
        xargs grep -HoPz '\bnew\b[ \t]*(query[ \t]*)?\n[ \t]*([-#*/;]+[ \t]*)?(query[ \t]*)?analyzer\b' 2>/dev/null |
        tr '\0' '\n'
} |
    grep -P '.' &&
    echo 'The analyzer is enabled by default since ClickHouse 24.3 and is no longer new. Write "the analyzer" or "Analyzer" instead of "new analyzer"/"new query analyzer" in the lines above.'
} > "$O/26" 2>&1 &

wait
cat "$O"/*
