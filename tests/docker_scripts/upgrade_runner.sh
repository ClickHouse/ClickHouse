#!/bin/bash
# shellcheck disable=SC2094
# shellcheck disable=SC2086
# shellcheck disable=SC2024

# Avoid overlaps with previous runs
dmesg --clear

set -ex

# we mount tests folder from repo to /usr/share
ln -s /repo/ci/jobs/scripts/stress/stress.py /usr/bin/stress
ln -s /repo/tests/clickhouse-test /usr/bin/clickhouse-test
ln -s /repo/ci/tools/download_release_packages.py /usr/bin/download_release_packages
ln -s /repo/ci/tools/get_previous_release_tag.py /usr/bin/get_previous_release_tag

# Stress tests and upgrade check uses similar code that was placed
# in a separate bash library. See tests/docker_scripts/stress_tests.lib
# shellcheck source=../stateless/stress_tests.lib
source /repo/tests/docker_scripts/stress_tests.lib

cd /repo && python3 /repo/ci/jobs/scripts/clickhouse_proc.py start_azurite || { echo "Failed to start azurite"; exit 1; }
cd /repo && python3 /repo/ci/jobs/scripts/clickhouse_proc.py start_seaweedfs stateless || ( echo "Failed to start seaweedfs" && exit 1 ) # to have a proper environment

bash /repo/ci/jobs/scripts/functional_tests/setup_kafka.sh || { echo "Failed to start Kafka (Redpanda)"; exit 1; }

echo "Get previous release tag"
PACKAGES_DIR=/repo/ci/tmp
# shellcheck disable=SC2016
previous_release_tag=$(dpkg-deb --showformat='${Version}' --show $PACKAGES_DIR/clickhouse-client*.deb | get_previous_release_tag)
if [ $? -ne 0 ]; then
    echo "Failed to get previous release tag"
    exit 1
fi
echo $previous_release_tag

echo "Clone previous release repository"

function clone_previous_release_repository()
{
    # A killed clone leaves a `.git`-only directory that every later attempt rejects.
    rm -rf previous_release_repository
    # git has no default low-speed bound, so a stalled-but-open connection never ends.
    git -c http.lowSpeedLimit=1000 -c http.lowSpeedTime=120 clone https://github.com/ClickHouse/ClickHouse.git --no-tags --progress --branch=$previous_release_tag --no-recurse-submodules --depth=1 previous_release_repository
}

if ! run_with_retry 3 clone_previous_release_repository; then
    echo -e "Failed to clone previous release tests$FAIL" >> /test_output/test_results.tsv
    echo -e 'failure\tFailed to clone previous release tests' > /test_output/check_status.tsv
    exit 1
fi

echo "Download clickhouse-server from the previous release"
mkdir previous_release_package_folder

# --- download previous release packages: fail closed on a missing required one ---
# `download_release_packages` exits nonzero when a required previous-release
# package is missing or fails to download. Stop here at the download boundary
# with a clear, attributable status instead of letting the later `install_packages`
# die with an opaque `dpkg` glob error. (`set -e` does not fire inside an
# `&& ... || ...` list, so the nonzero status must be handled explicitly.)
if echo $previous_release_tag | download_release_packages; then
    echo -e "Download script exit code$OK" >> /test_output/test_results.tsv
else
    echo -e "Download script failed$FAIL" >> /test_output/test_results.tsv
    echo -e 'failure\tFailed to download previous release packages' > /test_output/check_status.tsv
    exit 1
fi
# --- end download previous release packages ---

# Check if we cloned previous release repository successfully
if ! [ "$(ls -A previous_release_repository/tests/queries)" ]
then
    echo -e "Failed to clone previous release tests$FAIL" >> /test_output/test_results.tsv
    echo -e 'failure\tFailed to clone previous release tests' > /test_output/check_status.tsv
    exit 1
elif ! [ "$(ls -A previous_release_package_folder/clickhouse-common-static_*.deb && ls -A previous_release_package_folder/clickhouse-server_*.deb)" ]
then
    echo -e 'failure\tFailed to download previous release packages' > /test_output/check_status.tsv
    exit 1
fi

echo -e "Successfully cloned previous release tests$OK" >> /test_output/test_results.tsv
echo -e "Successfully downloaded previous release packages$OK" >> /test_output/test_results.tsv

# Make upgrade check more funny by forcing Ordinary engine for system database
mkdir -p /var/lib/clickhouse/metadata
echo "ATTACH DATABASE system ENGINE=Ordinary" > /var/lib/clickhouse/metadata/system.sql

# Install previous release packages
install_packages previous_release_package_folder

# These helper invocations of `clickhouse-local` only query `system.settings` and friends, so they
# must not touch the persistent default data directory in the home: a table left there by another
# invocation, or a concurrent instance holding the directory, would break them. The `--tmp` option
# asks for a throwaway directory, but it exists only in the new binary - the previously released
# binary defaults to a temporary directory anyway - so it is added only after the upgrade.
local_tmp_option=""

# NOTE: we need to run clickhouse-local under script to get settings without any adjustments, like clickhouse-local does in case of stdout is not a tty
function save_settings_clean()
{
  local out=$1 && shift
  script -q -c "clickhouse-local $local_tmp_option --implicit-select 0 -q \"select * from system.settings into outfile '$out'\"" --log-out /dev/null
}

function save_mergetree_settings_clean()
{
  local out=$1 && shift
  script -q -c "clickhouse-local $local_tmp_option --implicit-select 0 -q \"select * from system.merge_tree_settings into outfile '$out'\"" --log-out /dev/null
}

# We save the (numeric) version of the old server to compare setting changes between the 2
# We do this since we are testing against the latest release, not taking into account release candidates, so we might
# be testing current master (24.6) against the latest stable release (24.4)
function save_major_version()
{
  local out=$1 && shift
  clickhouse-local $local_tmp_option -q "SELECT a[1]::UInt64 * 100 + a[2]::UInt64 as v FROM (Select splitByChar('.', version()) as a) into outfile '$out'"
}

save_settings_clean 'old_settings.native'
save_mergetree_settings_clean 'old_merge_tree_settings.native'
save_major_version 'old_version.native'
old_major_version=$(clickhouse-local $local_tmp_option -q "select a[1] || '.' || a[2] from (select splitByChar('.', version()) as a)")

configure_opts=(
    # Let's enable S3 storage by default
    --s3-storage
)
use_encrypted_storage=0
if [ $((RANDOM % 2)) -eq 0 ]; then
    configure_opts+=(--encrypted-storage)
    use_encrypted_storage=1
fi

# Start server from previous release
configure "${configure_opts[@]}" --previous-release

# Both servers write into one data directory, and the codec is baked into a part's mark offsets
# and statistics.packed bytes: re-drawing it makes a re-merged part fail CHECKSUM_DOESNT_MATCH.
function read_default_compression_codec()
{
    sed -n 's|.*<default_compression_codec>\(.*\)</default_compression_codec>.*|\1|p' \
        /etc/clickhouse-server/config.d/default_compression_codec.xml
}

default_compression_codec=$(read_default_compression_codec)
if [ -z "$default_compression_codec" ]; then
    echo -e "Cannot read the default compression codec drawn for the previous-release server$FAIL" >> /test_output/test_results.tsv
    exit 1
fi

# The Keeper keeps its data across the upgrade, so it must keep its feature flags too: a flag that
# turns off is a Keeper downgrade, which stops every coordinated refreshable view on ATTACH.
function read_keeper_feature_flags()
{
    sed -n '/<feature_flags>/,/<\/feature_flags>/s|.*<\([a-z_]*\)>\([01]\)</\1>.*|\1=\2|p' \
        /etc/clickhouse-server/config.d/keeper_port.xml | paste -sd ' ' -
}

function restore_keeper_feature_flags()
{
    local flag
    for flag in $1; do
        sudo sed -i "/<feature_flags>/,/<\/feature_flags>/s|<${flag%=*}>[01]</${flag%=*}>|<${flag%=*}>${flag#*=}</${flag%=*}>|" \
            /etc/clickhouse-server/config.d/keeper_port.xml
    done
}

keeper_feature_flags=$(read_keeper_feature_flags)
if [ -z "$keeper_feature_flags" ]; then
    echo -e "Cannot read the Keeper feature flags drawn for the previous-release server$FAIL" >> /test_output/test_results.tsv
    exit 1
fi
echo "Keeper feature flags of the previous-release server: $keeper_feature_flags"

# But we still need default disk because some tables loaded only into it
sudo sed -i "s|<main><disk>s3</disk></main>|<main><disk>s3</disk></main><default><disk>default</disk></default>|" /etc/clickhouse-server/config.d/s3_storage_policy_by_default.xml
sudo chown clickhouse /etc/clickhouse-server/config.d/s3_storage_policy_by_default.xml
sudo chgrp clickhouse /etc/clickhouse-server/config.d/s3_storage_policy_by_default.xml

# The previous release's tests create projections with positional arguments under a session setting, and loading
# such a projection again (ATTACH, a restart, the upgraded server) needs it in the profile. Both servers read this file.
echo "<clickhouse><profiles><default><enable_positional_arguments_for_projections>1</enable_positional_arguments_for_projections></default></profiles></clickhouse>" > /etc/clickhouse-server/users.d/enable_positional_arguments_for_projections.xml

start_server || (echo "Failed to start server" && exit 1)

clickhouse-client --receive_timeout 30 --query="SELECT 'Server version: ', version()"

mkdir tmp_stress_output

# clickhouse-test must know which storage backend the server actually uses, or its storage skip tags
# are ignored and incompatible tests run on an unsupported backend: --s3-storage (object storage is the
# default MergeTree policy above) covers no-object-storage/no-s3-storage; --encrypted-storage mirrors the
# coin flip above and covers no-encrypted-storage (stress.py forwards it to clickhouse-test).
stress --test-cmd="/usr/bin/clickhouse-test --queries=\"previous_release_repository/tests/queries\" --s3-storage" --encrypted-storage "$use_encrypted_storage" --upgrade-check --output-folder tmp_stress_output --global-time-limit=1200 \
    && echo -e "Test script exit code$OK" >> /test_output/test_results.tsv \
    || echo -e "Test script failed$FAIL script exit code: $?" >> /test_output/test_results.tsv

# The full server stacktrace dumps must survive the removal of the phase
# output folder below.
for stacktrace_log in tmp_stress_output/sql_stacktraces.log tmp_stress_output/c_stacktraces.log; do
    if [ -f "$stacktrace_log" ]; then
        mv "$stacktrace_log" /test_output/
    fi
done
rm -rf tmp_stress_output

# We experienced deadlocks in this command in very rare cases. Let's debug it:
timeout 10m clickhouse-client --query="SELECT 'Tables count:', count() FROM system.tables" ||
(
    echo "thread apply all backtrace (on select tables count)" >> /test_output/gdb.log
    timeout 30m gdb -batch -ex 'thread apply all backtrace' -p "$(serving_server_pid)" | ts '%Y-%m-%d %H:%M:%S' >> /test_output/gdb.log
    clickhouse stop --force
)

# A query can outlive the stress phase and hold its table locks until it ends (one that reads an unreachable S3
# endpoint retries for tens of minutes). The replica restarts below need their tables exclusively, so cancel them.
timeout 2m clickhouse-client --query "KILL QUERY WHERE 1 SYNC" ||:

# A detached database or table is not in `system.mutations`, so the kill below does not see its mutations,
# while the upgraded server loads it from its metadata and resumes them. The stress runner leaves such objects
# behind: `01254_dict_load_after_detach_attach` detaches and attaches its database, which several test files
# share under `--upgrade-check`, and `ATTACH DATABASE` fails when another test left a table there that cannot
# be attached by a query (an experimental engine without its setting). The database then stays detached with
# a broken mutation of an interrupted test in it, and the `<Error>` scan at the end reports that mutation.
#
# Restarting the old server loads the same set of objects that the upgraded server is going to load, which
# attaching them one by one does not: the server tolerates at startup a table that it refuses in a query.
# Every run restarts the old server once more right before the upgrade (below), so this restart, before the
# kill, is needed only when something is detached.
#
# The metadata files of the databases are listed from the default metadata disk, because a detached database
# is not known to the server. Their names are the database names escaped for the file system, which
# `decodeURLComponent` reverses. Not finding the `default` database there means that the listing is wrong,
# and it is reported instead of being read as "nothing is detached".
echo "Restart the server if the stress phase left detached databases or tables"

# The previous release's copies of `05816_kafka_server_local_file_properties` and
# `05998_kafka_keeper_offsets_from_named_collection` detach their Kafka tables without `PERMANENTLY`, and an
# interrupted run leaves one that the old server cannot attach, either detached itself or in a database that could
# not be attached again. Its failed load at the restart below would fail every query over the tables of its database
# (`ASYNC_LOAD_WAIT_FAILED`), so mark every leftover of these tables detached permanently, as the tests do on master.
# Removable once the previous release's copies of the tests do it.
# Not in a `Replicated` database: Keeper still lists the table, so the replica would fail to recreate it at every start.
find -L /var/lib/clickhouse/metadata -mindepth 2 -maxdepth 2 \
    \( -name kafka_altered_table.sql -o -name kafka_altered_null_table.sql \
    -o -name kafka_a.sql -o -name kafka_b.sql -o -name kafka_c_renamed.sql \) \
    -exec sh -c 'grep -qs "^ENGINE = Replicated(" "${1%/*}.sql" || touch "$1.detached"' sh {} \; ||:

detached_objects=unknown
if database_metadata_files=$(find /var/lib/clickhouse/metadata -maxdepth 1 -name '*.sql' -printf '%f ' 2> /test_output/detached_objects_error.txt)
then
    detached_objects=$(timeout 1m clickhouse-client --param_metadata_files="$database_metadata_files" --query "
        SELECT
            (
                SELECT throwIf(NOT has(groupArray(name), 'default'), 'No metadata file of the default database')
                    + countIf(name NOT IN (SELECT name FROM system.databases))
                FROM
                (
                    SELECT decodeURLComponent(replaceRegexpOne(arrayJoin(splitByChar(' ', {metadata_files:String})), '\\\\.sql\$', '')) AS name
                )
                WHERE name != ''
            )
            + (SELECT count() FROM system.detached_tables WHERE NOT is_permanently)" \
        2> /test_output/detached_objects_error.txt) || detached_objects=unknown
fi
[ -s /test_output/detached_objects_error.txt ] || rm -f /test_output/detached_objects_error.txt

if [ "$detached_objects" = unknown ]
then
    echo -e "Cannot count the databases and tables left detached by the stress phase (see detached_objects_error.txt)$FAIL" >> /test_output/test_results.tsv
elif [ "$detached_objects" != 0 ]
then
    echo "The stress phase left $detached_objects detached databases and tables, restarting the server"
    stop_server 300 false || (echo "Failed to stop server" && exit 1)
    start_server || (echo "Failed to start server" && exit 1)
fi

# Kill the mutations that the stress phase left unfinished, before the server is upgraded.
#
# Several tests deliberately start a mutation that can never succeed - `toUInt32` of a non-numeric
# string, `throwIf(1)`, a type mismatch, a `DELETE WHERE` on a virtual column - and kill it at the end
# of the test file. The stress runner regularly stops a test file before its last statement (memory
# fault injection, the random query and client killer, the global time limit), and `--upgrade-check`
# implies `--fake-drop`, so the table and its broken mutation survive. The upgraded server then resumes
# the mutation, retries it for the whole post-upgrade window and logs its error, which the `<Error>`
# scan at the end of this script reports. Every test of this shape needed its own entry in that scan's
# allow list, and the list kept growing.
#
# A mutation that an interrupted stress run left behind is test garbage, not a backward-compatibility
# signal, and the allow list had to suppress the mutation error messages wholesale anyway. Leaving the
# upgraded server nothing to resume retires the whole class at once, and makes the scan stricter: a
# mutation error after the upgrade becomes an anomaly instead of an expected message to be filtered.
echo "Kill the mutations left unfinished by the stress phase"

# Killing a mutation leaves the MUTATE_PART entries that replicas queued or are still logging for it. The
# replicas that may hold them are listed before the kill, for the drain after it.
mutation_replicas=$(timeout 1m clickhouse-client --query "
    SELECT DISTINCT base64Encode(database), base64Encode(table)
    FROM system.replicas
    WHERE (zookeeper_name, zookeeper_path) IN (
        SELECT zookeeper_name, zookeeper_path FROM system.replicas WHERE (database, table) IN (
            SELECT database, table FROM system.mutations WHERE NOT is_done
            UNION ALL
            SELECT database, table FROM system.replication_queue WHERE type = 'MUTATE_PART'))
    FORMAT TSV" 2>> /test_output/undrained_mutation_errors.txt) || mutation_replicas=unknown

timeout 1m clickhouse-client --query "
    SELECT database, table, mutation_id, command, parts_to_do, latest_fail_error_code_name, latest_fail_reason
    FROM system.mutations
    WHERE NOT is_done
    ORDER BY database, table, mutation_id
    FORMAT Vertical" > /test_output/unfinished_mutations.txt ||:

# `KILL MUTATION` throws for a read-only table, and `set -e` would abort the job, so kill the mutations
# one at a time instead of in a single statement that one such table would stop. Address each of them by
# a hash of its key: database and table names are arbitrary strings that must not be carried through the
# shell, while the hash is recomputed server-side. A collision is harmless, it only widens the statement
# to another unfinished mutation, which is to be killed anyway.
#
# The keys are listed into a variable instead of directly into the `for`, because a command substitution
# in the list of a `for` loop is not a command that `set -e` watches: a listing that fails or times out
# would simply be an empty list, every mutation would survive into the upgraded server, and the log scan
# below - which no longer tolerates their errors - would fail far away from the cause. Report it here.
#
# Each `KILL` keeps its error message, because the count below reports only how many mutations
# survived: a survivor held by a read-only replica has an empty `latest_fail_reason`, so without the
# message the report shows nothing about why the kill did not happen.
function kill_unfinished_mutations()
{
    local mutation_key mutation_keys
    mutation_keys=$(timeout 1m clickhouse-client --query "SELECT DISTINCT cityHash64(database, table, mutation_id) FROM system.mutations WHERE NOT is_done") || return 1

    for mutation_key in $mutation_keys
    do
        timeout 1m clickhouse-client --param_mutation_key="$mutation_key" --query \
            "KILL MUTATION WHERE NOT is_done AND cityHash64(database, table, mutation_id) = {mutation_key:UInt64}" \
            2>> /test_output/unkilled_mutation_errors.txt ||:
    done
}

kill_unfinished_mutations \
    || echo -e "Cannot list the mutations left unfinished by the stress phase$FAIL" >> /test_output/test_results.tsv

# A read-only replica refuses `KILL MUTATION`: killing a replicated mutation removes its ZooKeeper
# node, which a replica with no session cannot do. Waiting does not reach it either - the read-only
# state that preparing a table for shutdown leaves behind also deactivates the restarting thread, so
# nothing activates the replica again - while re-attaching the table builds it from its metadata and
# starts a replica that can. Restart only the read-only replicas that still hold an unfinished
# mutation, so a run with nothing to recover pays nothing. The names travel base64-encoded and are
# substituted server-side as identifiers, so an arbitrary one is neither split by the shell nor
# parsed as SQL.
#
# A restart detaches the table before rebuilding it, and it returns as soon as the first
# initialization attempt is over, whether that attempt succeeded or not. A table left detached, and
# a replica whose initialization failed, both hold no mutations in memory, and `system.mutations`
# reports only what an attached replica holds - so either state would drive the count below to zero
# and report success for a mutation the upgraded server then resumes. A restart that does not report
# success, or that leaves its replica still read-only, is therefore a failure of this step on its
# own, whatever the count says.
if mutations_left=$(timeout 1m clickhouse-client --query "SELECT count() FROM system.mutations WHERE NOT is_done") \
    && [ "$mutations_left" != 0 ] \
    && readonly_replicas=$(timeout 1m clickhouse-client --query "
        SELECT DISTINCT base64Encode(database), base64Encode(table)
        FROM system.replicas
        WHERE is_readonly
          AND (database, table) IN (SELECT database, table FROM system.mutations WHERE NOT is_done)
        FORMAT TSV")
then
    restart_failed=0

    while IFS=$'\t' read -r encoded_database encoded_table
    do
        [ -n "$encoded_database" ] || continue
        restart_database=$(base64 -d <<< "$encoded_database")
        restart_table=$(base64 -d <<< "$encoded_table")
        timeout 1m clickhouse-client \
            --param_database="$restart_database" \
            --param_table="$restart_table" \
            --query "SYSTEM RESTART REPLICA {database:Identifier}.{table:Identifier}" \
            2>> /test_output/unkilled_mutation_errors.txt || restart_failed=1

        recovered_replica=$(timeout 1m clickhouse-client \
            --param_database="$restart_database" \
            --param_table="$restart_table" \
            --query "SELECT count() FROM system.replicas
                WHERE database = {database:String} AND table = {table:String} AND NOT is_readonly" \
            2>> /test_output/unkilled_mutation_errors.txt) || recovered_replica=unknown

        if [ "$recovered_replica" != 1 ]
        then
            restart_failed=1
            echo "The replica of $restart_database.$restart_table is missing or still read-only after SYSTEM RESTART REPLICA" \
                >> /test_output/unkilled_mutation_errors.txt
        fi
    done <<< "$readonly_replicas"

    if [ "$restart_failed" != 0 ]
    then
        printf "Cannot restart a read-only replica holding a mutation left unfinished by the stress phase (see unkilled_mutation_errors.txt)$FAIL%s\n" "$(head_escaped /test_output/unkilled_mutation_errors.txt)" >> /test_output/test_results.tsv
    fi

    kill_unfinished_mutations ||:
fi

# The mutation entries of the `<Error>` scan below are removed on the assumption that this queue is empty
# when the new server starts, so that assumption is checked here, where a leftover can still be attributed
# to the mutation that caused it - after the upgrade it is only an error message with nothing pointing back
# at this step. Each `KILL` above is allowed to fail so that one read-only table does not stop the rest of
# them, and this is where those failures are accounted for. This has to stay before the mutation submitted
# below on purpose, which is meant to be unfinished at this point.
if unfinished_mutations=$(timeout 1m clickhouse-client --query "SELECT count() FROM system.mutations WHERE NOT is_done")
then
    if [ "$unfinished_mutations" = 0 ]
    then
        echo -e "The stress phase left no unfinished mutation to the upgrade$OK" >> /test_output/test_results.tsv
    else
        timeout 1m clickhouse-client --query "
            SELECT database, table, mutation_id, command, parts_to_do, latest_fail_error_code_name, latest_fail_reason
            FROM system.mutations
            WHERE NOT is_done
            ORDER BY database, table, mutation_id
            FORMAT Vertical" > /test_output/unkilled_mutations.txt ||:
        printf "$unfinished_mutations mutations could not be killed before the upgrade (see unkilled_mutations.txt and unkilled_mutation_errors.txt)$FAIL%s\n" "$(head_escaped /test_output/unkilled_mutations.txt)" >> /test_output/test_results.tsv
    fi
else
    echo -e "Cannot count the mutations left unfinished by the stress phase$FAIL" >> /test_output/test_results.tsv
fi

# A MUTATE_PART entry of a killed mutation runs without commands and clones its source part, which fails the
# checksum check after the upgrade where another replica had applied the mutation (a test stopped merges on this
# replica only). Restarting the replicas listed above waits out their merge selection and drops the tests' stops,
# as the upgrade restart would, so the old server runs these entries instead.
drain_deadline=$((SECONDS + 180))

function run_on_mutation_replicas()
{
    local encoded_database encoded_table database table failed=0
    while IFS=$'\t' read -r encoded_database encoded_table
    do
        [ -n "$encoded_database" ] || continue
        database=$(base64 -d <<< "$encoded_database")
        table=$(base64 -d <<< "$encoded_table")
        if [ "$SECONDS" -ge "$drain_deadline" ]
        then
            echo "The deadline passed before $database.$table" >> /test_output/undrained_mutation_errors.txt
            return 1
        fi
        timeout 1m clickhouse-client --param_database="$database" --param_table="$table" --query "$1" \
            2>> /test_output/undrained_mutation_errors.txt \
            || { failed=1; echo "Failed on $database.$table" >> /test_output/undrained_mutation_errors.txt; }
    done <<< "$mutation_replicas"
    return $failed
}

drain_failed=0
queued_mutation_entries=0
if [ "$mutation_replicas" = unknown ]
then
    drain_failed=1
elif [ -n "$mutation_replicas" ]
then
    # A restart returns after the first initialization attempt, whether it succeeded or not.
    run_on_mutation_replicas "
        SYSTEM RESTART REPLICA {database:Identifier}.{table:Identifier};
        SELECT throwIf(count() != 1, 'The replica is missing or read-only after SYSTEM RESTART REPLICA')
        FROM system.replicas WHERE database = {database:String} AND table = {table:String} AND NOT is_readonly
        FORMAT Null" || drain_failed=1

    # Only after the last restart can no replica log another MUTATE_PART for a killed mutation.
    run_on_mutation_replicas "SYSTEM SYNC REPLICA {database:Identifier}.{table:Identifier} PULL" || drain_failed=1

    wait_deadline=$((SECONDS + 60))
    while :
    do
        # Read-only replicas count too: their queue survives into the upgraded server.
        queued_mutation_entries=$(timeout 10s clickhouse-client --query "
            SELECT count() FROM system.replication_queue WHERE type = 'MUTATE_PART'") \
            || { drain_failed=1; break; }
        if [ "$queued_mutation_entries" = 0 ] || [ "$SECONDS" -ge "$wait_deadline" ]
        then
            break
        fi
        sleep 1
    done
fi

if [ "$drain_failed" != 0 ]
then
    printf "Cannot run the mutation entries left behind by the killed mutations (see undrained_mutation_errors.txt)$FAIL%s\n" "$(head_escaped /test_output/undrained_mutation_errors.txt)" >> /test_output/test_results.tsv
fi
if [ "$queued_mutation_entries" != 0 ]
then
    timeout 10s clickhouse-client --query "
        SELECT queue.database, queue.table, queue.replica_name, replica.is_readonly, queue.new_part_name,
            queue.num_tries, queue.last_exception, queue.postpone_reason
        FROM system.replication_queue AS queue
        LEFT JOIN system.replicas AS replica ON replica.database = queue.database AND replica.table = queue.table
        WHERE queue.type = 'MUTATE_PART'
        ORDER BY queue.database, queue.table, queue.new_part_name
        FORMAT Vertical" > /test_output/undrained_mutation_entries.txt ||:
fi

# The reports are only interesting when there was something to kill, or something left after it
[ -s /test_output/unfinished_mutations.txt ] || rm -f /test_output/unfinished_mutations.txt
[ -s /test_output/unkilled_mutations.txt ] || rm -f /test_output/unkilled_mutations.txt
[ -s /test_output/unkilled_mutation_errors.txt ] || rm -f /test_output/unkilled_mutation_errors.txt
[ -s /test_output/undrained_mutation_entries.txt ] || rm -f /test_output/undrained_mutation_entries.txt
[ -s /test_output/undrained_mutation_errors.txt ] || rm -f /test_output/undrained_mutation_errors.txt

# A mutation submitted to the old server and finished by the new one is a real part of the upgrade
# contract - a submitted mutation is persisted and continues to execute after a restart - and the kill
# above takes away whatever the stress phase happened to leave of it. It was never a dependable check
# anyway: which mutations survive a run, and whether they are valid at all, is decided by which test file
# the stress runner interrupted. Submit one deliberately instead, so the upgrade always carries exactly
# one, known to be valid. It is created after the kill loop, so that loop does not kill it.
#
# `SYSTEM STOP MERGES` holds the mutation unfinished without making it broken, and it is in-memory state,
# so the upgraded server starts with merges enabled and has to pick the mutation up on its own. A restart of
# the old server lifts it as well, so only the table is created here, where the row-policy step below covers
# it, and the mutation is submitted after the last restart of the old server.
echo "Create the table of the mutation that the upgraded server has to finish"

mutation_across_upgrade_created=0

if timeout 1m clickhouse-client --query "
    DROP TABLE IF EXISTS default.mutation_across_upgrade SYNC;
    CREATE TABLE default.mutation_across_upgrade (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO default.mutation_across_upgrade SELECT number, number FROM numbers(1000);"
then
    mutation_across_upgrade_created=1
else
    echo -e "Cannot submit the mutation that has to survive the upgrade$FAIL" >> /test_output/test_results.tsv
fi

# Drop the row policies left by the stress phase whose filter cannot be applied to a table they cover, and keep the
# rest: the upgraded server has to load and apply them. The stress runner stops test files before their last statement
# and runs many tests in one database (`--database=test_N`), so the `ON db.*` policy of one test can outlive it over
# the tables of other tests, which lack its columns. Every read of such a table fails on the filter, on the old server
# already, and on the upgraded one so does the load of an eager dictionary over it.
echo "Drop the row policies that cannot be applied to a table they cover"

: > /test_output/unchecked_row_policy_errors.txt
: > /test_output/undropped_row_policy_errors.txt
row_policy_check_failed=0
row_policy_drop_failed=0
# The errors of the server failing to analyze a query: an unknown column, table, database or function, a wrong type or
# number of arguments or columns, or an invalid constant. A resource limit, a timeout, a lost connection or an error
# that depends on the reader (access, settings) is none of them.
analysis_errors='6|20|36|38|41|42|43|44|46|47|53|59|60|69|81|153|184|190|386|407|675'
if timeout 1m clickhouse-client --query "
        SELECT id FROM system.row_policies WHERE storage != 'users_xml' AND select_filter IS NOT NULL" > /tmp/row_policy_ids.txt
then
    while read -r row_policy_id
    do
        # `DESCRIBE` of `view()` only analyzes the query: apart from those in table function arguments, the subqueries
        # of the filter do not run, so the row policies of the tables they read cannot fail this check. Unqualified
        # tables of the filter resolve in the current database, so use the policy's one, where its test reads the table.
        # One line per covered table: the check of the filter on it and the same check without the filter.
        # A parameterized view is not checked: it cannot be read without the values of its parameters.
        if ! timeout 1m clickhouse-client --param_id="$row_policy_id" --query "
                WITH format('USE {0}{1}{0}; DESCRIBE TABLE view(SELECT 1 FROM {0}{1}{0}.{0}{2}{0}', char(96),
                    replaceAll(replaceAll(t.database, char(92), char(92, 92)), char(96), char(92, 96)),
                    replaceAll(replaceAll(t.name, char(92), char(92, 92)), char(96), char(92, 96))) AS table_check
                SELECT base64Encode(table_check || ' WHERE ' || p.select_filter || ');'), base64Encode(table_check || ');')
                FROM system.row_policies AS p
                INNER JOIN system.tables AS t ON t.database = p.database AND (p.table = '' OR t.name = p.table)
                WHERE p.id = {id:UUID} AND empty(t.parameterized_view_parameters)
                FORMAT TSVRaw" > /tmp/row_policy_checks.tsv 2>> /test_output/unchecked_row_policy_errors.txt
        then
            row_policy_check_failed=1
            continue
        fi
        while read -r row_policy_check _
        do
            base64 -d <<< "$row_policy_check"
            echo
        done < /tmp/row_policy_checks.tsv > /tmp/row_policy_check.sql
        timeout 5m clickhouse-client --queries-file /tmp/row_policy_check.sql > /dev/null 2> /tmp/row_policy_check_errors.txt \
            && continue
        # The run stops at the first table that fails. When that can be the table's own failure, check the tables one by
        # one: a table that fails the same way without the filter, because it cannot be analyzed or its files are gone
        # (107 for Iceberg, 742 for Delta Lake) like those of a data lake table its test deleted, or its object storage
        # cannot be listed (499) like the bucket of an `S3` table its test created without credentials, tells nothing
        # about the filter.
        if grep -qE "^Code: ($analysis_errors|107|499|742)\. DB::Exception: Received from " /tmp/row_policy_check_errors.txt
        then
            row_policy_verdict=keep
            row_policy_check_deadline=$((SECONDS + 300))
            while read -r -u 3 row_policy_check table_check
            do
                if [ "$SECONDS" -ge "$row_policy_check_deadline" ]
                then
                    echo "The check of the row policy $row_policy_id did not finish in 5 minutes" > /tmp/row_policy_check_errors.txt
                    row_policy_verdict=fail
                    break
                fi
                base64 -d <<< "$row_policy_check" > /tmp/row_policy_check.sql
                timeout 1m clickhouse-client --queries-file /tmp/row_policy_check.sql > /dev/null 2> /tmp/row_policy_check_errors.txt \
                    && continue
                base64 -d <<< "$table_check" > /tmp/table_check.sql
                if timeout 1m clickhouse-client --queries-file /tmp/table_check.sql > /dev/null 2> /tmp/table_check_errors.txt
                then
                    row_policy_verdict=judge
                    break
                fi
                table_check_error=$(grep -m1 -oE "^Code: ($analysis_errors|107|499|742)\. DB::Exception: Received from " /tmp/table_check_errors.txt ||:)
                if [ -z "$table_check_error" ] || [ "$table_check_error" != "$(grep -m1 -oE '^Code: [0-9]+\. DB::Exception: Received from ' /tmp/row_policy_check_errors.txt ||:)" ]
                then
                    cat /tmp/table_check_errors.txt >> /tmp/row_policy_check_errors.txt
                    row_policy_verdict=fail
                    break
                fi
                cat /tmp/table_check_errors.txt >> /test_output/unreadable_row_policy_tables.txt
            done 3< /tmp/row_policy_checks.tsv
            [ "$row_policy_verdict" != keep ] || continue
            if [ "$row_policy_verdict" = fail ]
            then
                cat /tmp/row_policy_check_errors.txt >> /test_output/unchecked_row_policy_errors.txt
                row_policy_check_failed=1
                continue
            fi
        fi
        # Only the server failing to analyze the filter shows that it cannot be applied.
        if ! grep -qE "^Code: ($analysis_errors)\. DB::Exception: Received from " /tmp/row_policy_check_errors.txt
        then
            cat /tmp/row_policy_check_errors.txt >> /test_output/unchecked_row_policy_errors.txt
            row_policy_check_failed=1
            continue
        fi
        cat /tmp/row_policy_check_errors.txt >> /test_output/dropped_row_policies.txt
        if timeout 1m clickhouse-client --param_id="$row_policy_id" --query "
            SELECT 'DROP ROW POLICY IF EXISTS ' || name || ';' FROM system.row_policies WHERE id = {id:UUID}
            FORMAT TSVRaw" > /tmp/drop_row_policy.sql
        then
            cat /tmp/drop_row_policy.sql >> /test_output/dropped_row_policies.txt
            timeout 1m clickhouse-client --queries-file /tmp/drop_row_policy.sql \
                2>> /test_output/undropped_row_policy_errors.txt || row_policy_drop_failed=1
        else
            row_policy_drop_failed=1
        fi
    done < /tmp/row_policy_ids.txt
else
    echo -e "Cannot list the row policies left by the stress phase$FAIL" >> /test_output/test_results.tsv
fi

if [ "$row_policy_check_failed" != 0 ]
then
    printf "Cannot check whether the row policies can be applied (see unchecked_row_policy_errors.txt)$FAIL%s\n" "$(head_escaped /test_output/unchecked_row_policy_errors.txt)" >> /test_output/test_results.tsv
fi
if [ "$row_policy_drop_failed" != 0 ] || [ -s /test_output/undropped_row_policy_errors.txt ]
then
    printf "Cannot drop the row policies that cannot be applied (see undropped_row_policy_errors.txt)$FAIL%s\n" "$(head_escaped /test_output/undropped_row_policy_errors.txt)" >> /test_output/test_results.tsv
fi

[ -s /test_output/dropped_row_policies.txt ] || rm -f /test_output/dropped_row_policies.txt
[ -s /test_output/unchecked_row_policy_errors.txt ] || rm -f /test_output/unchecked_row_policy_errors.txt
[ -s /test_output/undropped_row_policy_errors.txt ] || rm -f /test_output/undropped_row_policy_errors.txt
[ -s /test_output/unreadable_row_policy_tables.txt ] || rm -f /test_output/unreadable_row_policy_tables.txt

# The errors that the previous release logs after this restart are the reference of the error scan at the end, so
# this restart comes after every step that changes the state the upgraded server loads. Only the mutation below is
# submitted after it, because a restart lifts its `SYSTEM STOP MERGES`. 60 s, as for the upgraded server.
echo "Restart the previous release to record the errors it logs before the upgrade"
stop_server 300 false || (echo "Failed to stop server" && exit 1)
mv /var/log/clickhouse-server/clickhouse-server.log /var/log/clickhouse-server/clickhouse-server.stress.log
start_server || (echo "Failed to start server" && exit 1)
sleep 60

echo "Submit a mutation that the upgraded server has to finish"

mutation_across_upgrade_submitted=0

if [ "$mutation_across_upgrade_created" = 1 ]
then
    if timeout 1m clickhouse-client --query "
        SYSTEM STOP MERGES default.mutation_across_upgrade;
        ALTER TABLE default.mutation_across_upgrade UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0, alter_sync = 0;"
    then
        mutation_across_upgrade_submitted=1
    else
        echo -e "Cannot submit the mutation that has to survive the upgrade$FAIL" >> /test_output/test_results.tsv
    fi
fi

# Use bigger timeout for previous version and disable additional hang check
stop_server 300 false || (echo "Failed to stop server" && exit 1)
mv /var/log/clickhouse-server/clickhouse-server.log /var/log/clickhouse-server/clickhouse-server.before_upgrade.log

# Profiles of the previous release can only be symbolized with its binary; keep them apart so
# collect_jemalloc_profiles renders a profile of the new server with the new binary.
if compgen -G "$JEMALLOC_PROFILES_DIR/*.heap" > /dev/null; then
    mkdir -p "$JEMALLOC_PROFILES_DIR/previous_release"
    mv "$JEMALLOC_PROFILES_DIR"/*.heap "$JEMALLOC_PROFILES_DIR/previous_release/"
fi

# Install and start new server
install_packages $PACKAGES_DIR

# The new binary supports (and needs) a throwaway data directory for the pure helper queries.
local_tmp_option="--tmp"
configure "${configure_opts[@]}" --default-compression-codec "$default_compression_codec"
upgraded_default_compression_codec=$(read_default_compression_codec)
if [ "$upgraded_default_compression_codec" != "$default_compression_codec" ]; then
    echo -e "Default compression codec is stable across the upgrade$FAIL previous release: $default_compression_codec, upgraded server: $upgraded_default_compression_codec" >> /test_output/test_results.tsv
    exit 1
fi
restore_keeper_feature_flags "$keeper_feature_flags"
upgraded_keeper_feature_flags=$(read_keeper_feature_flags)
if [ "$upgraded_keeper_feature_flags" != "$keeper_feature_flags" ]; then
    echo -e "Keeper feature flags are stable across the upgrade$FAIL previous release: $keeper_feature_flags, upgraded server: $upgraded_keeper_feature_flags" >> /test_output/test_results.tsv
    exit 1
fi

# Check that all new/changed setting were added in settings changes history.
# Some settings can be different for builds with sanitizers, so we check
# settings changes only for non-sanitizer builds.
# The automatic value of 'max_threads' and similar settings is rendered as auto(N); older releases
# rendered it as the quoted 'auto(N)' (with the quotes baked into the value). Suppress only this pure
# rendering difference - a row where the old value is exactly the new value wrapped in single quotes -
# so it is not reported as a setting change. A genuine change of an auto-valued setting's default is
# still caught and must have a settings changes history entry.
IS_SANITIZED=$(clickhouse-local $local_tmp_option --query "SELECT value LIKE '%-DSANITIZER%' FROM system.build_options WHERE name = 'CXX_FLAGS'")
if [ "${IS_SANITIZED}" -eq "0" ]
then
  save_settings_clean 'new_settings.native'
  save_mergetree_settings_clean 'new_merge_tree_settings.native'
  clickhouse-local $local_tmp_option -nmq "
  CREATE TABLE old_settings AS file('old_settings.native');
  CREATE TABLE old_merge_tree_settings AS file('old_merge_tree_settings.native');
  CREATE TABLE old_version AS file('old_version.native');
  CREATE TABLE new_settings AS file('new_settings.native');
  CREATE TABLE new_merge_tree_settings AS file('new_merge_tree_settings.native');

  SELECT
      name,
      new_settings.value AS new_value,
      old_settings.value AS old_value
  FROM new_settings
  LEFT JOIN old_settings ON new_settings.name = old_settings.name
  WHERE (old_value IS NULL OR new_value != old_value)
      AND NOT (old_value IS NOT NULL AND new_value LIKE 'auto(%' AND old_value = concat('''', new_value, ''''))
      AND new_settings.alias_for = ''
      AND (name NOT IN (
      SELECT arrayJoin(tupleElement(changes, 'name'))
      FROM
      (
          SELECT *, splitByChar('.', version) AS version_array FROM system.settings_changes WHERE type = 'Session'
      )
      WHERE (version_array[1]::UInt64 * 100 + version_array[2]::UInt64) > (SELECT v FROM old_version LIMIT 1)
  ))
  SETTINGS join_use_nulls = 1
  INTO OUTFILE 'changed_settings.txt'
  FORMAT PrettyCompactNoEscapes;

  SELECT
      name,
      new_merge_tree_settings.value AS new_value,
      old_merge_tree_settings.value AS old_value
  FROM new_merge_tree_settings
  LEFT JOIN old_merge_tree_settings ON new_merge_tree_settings.name = old_merge_tree_settings.name
  WHERE (old_value IS NULL OR new_value != old_value)
      AND NOT (old_value IS NOT NULL AND new_value LIKE 'auto(%' AND old_value = concat('''', new_value, ''''))
      AND (name NOT IN (
      SELECT arrayJoin(tupleElement(changes, 'name'))
      FROM
      (
          SELECT *, splitByChar('.', version) AS version_array FROM system.settings_changes WHERE type = 'MergeTree'
      )
      WHERE (version_array[1]::UInt64 * 100 + version_array[2]::UInt64) > (SELECT v FROM old_version LIMIT 1)
  ))
  SETTINGS join_use_nulls = 1
  INTO OUTFILE 'changed_merge_tree_settings.txt'
  FORMAT PrettyCompactNoEscapes;

  SELECT name
  FROM new_settings
  WHERE (name NOT IN (
      SELECT name
      FROM old_settings
  )) AND alias_for = '' AND (name NOT IN (
      SELECT arrayJoin(tupleElement(changes, 'name'))
      FROM
      (
          SELECT *, splitByChar('.', version) AS version_array FROM system.settings_changes WHERE type = 'Session'
      )
      WHERE (version_array[1]::UInt64 * 100 + version_array[2]::UInt64) > (SELECT v FROM old_version LIMIT 1)
  ))
  INTO OUTFILE 'new_settings.txt'
  FORMAT PrettyCompactNoEscapes;

  SELECT name
  FROM new_merge_tree_settings
  WHERE (name NOT IN (
      SELECT name
      FROM old_merge_tree_settings
  )) AND (name NOT IN (
      SELECT arrayJoin(tupleElement(changes, 'name'))
      FROM
      (
          SELECT *, splitByChar('.', version) AS version_array FROM system.settings_changes WHERE type = 'MergeTree'
      )
      WHERE (version_array[1]::UInt64 * 100 + version_array[2]::UInt64) > (SELECT v FROM old_version LIMIT 1)
  ))
  INTO OUTFILE 'new_merge_tree_settings.txt'
  FORMAT PrettyCompactNoEscapes;
  "

  if [ -s changed_settings.txt ]
  then
      mv changed_settings.txt /test_output/
      printf "Changed settings are not reflected in the settings changes history (see changed_settings.txt)$FAIL%s\n" "$(head_escaped /test_output/changed_settings.txt)" >> /test_output/test_results.tsv
  else
      echo -e "There are no changed settings or they are reflected in settings changes history$OK" >> /test_output/test_results.tsv
  fi

  if [ -s changed_merge_tree_settings.txt ]
  then
      mv changed_merge_tree_settings.txt /test_output/
      printf "Changed MergeTree settings are not reflected in the settings changes history (see changed_merge_tree_settings.txt)$FAIL%s\n" "$(head_escaped /test_output/changed_merge_tree_settings.txt)" >> /test_output/test_results.tsv
  else
      echo -e "There are no changed MergeTree settings or they are reflected in settings changes history$OK" >> /test_output/test_results.tsv
  fi

  if [ -s new_settings.txt ]
  then
      mv new_settings.txt /test_output/
      printf "New settings are not reflected in settings changes history (see new_settings.txt)$FAIL%s\n" "$(head_escaped /test_output/new_settings.txt)" >> /test_output/test_results.tsv
  else
      echo -e "There are no new settings or they are reflected in settings changes history$OK" >> /test_output/test_results.tsv
  fi

  if [ -s new_merge_tree_settings.txt ]
  then
      mv new_merge_tree_settings.txt /test_output/
      printf "New MergeTree settings are not reflected in settings changes history (see new_merge_tree_settings.txt)$FAIL%s\n" "$(head_escaped /test_output/new_merge_tree_settings.txt)" >> /test_output/test_results.tsv
  else
      echo -e "There are no new MergeTree settings or they are reflected in settings changes history$OK" >> /test_output/test_results.tsv
  fi

fi

# Just in case previous version left some garbage in zk
sudo sed -i "s|>1<|>0<|g" /etc/clickhouse-server/config.d/lost_forever_check.xml
rm -f /etc/clickhouse-server/config.d/filesystem_caches_path.xml

# Set compatibility setting to previous version, so we won't fail due to known backward incompatible changes.
echo "<clickhouse>
    <profiles>
        <default>
            <compatibility>$old_major_version</compatibility>
        </default>
    </profiles>
</clickhouse>" > /etc/clickhouse-server/users.d/compatibility.xml

cat /etc/clickhouse-server/users.d/compatibility.xml

# List of allowed reasons why the server cannot start up
# ADD ENTRIES HERE ONLY IF YOU ARE CERTAIN THEY DO NOT INTRODUCE BACKWARD-INCOMPATIBLE CHANGES
# 1. Lazy database engine has been removed in a backward-incompatible manner
# 2. The substitutions `include`, `from_env` and `from_zk` have been removed from dynamic disks in a
#    backward-incompatible manner (https://github.com/ClickHouse/ClickHouse/pull/139731): a table whose stored
#    definition uses one of them is refused when the metadata is loaded. The previous release's tests of these
#    substitutions leave such tables behind: `05495_custom_disk_identity_across_credentials_setting` never drops its
#    `t_named` and `t_unnamed`, and `--fake-drop` keeps the tables of the other ones. Remove the entry when the
#    previous release is 26.12 or newer: its tests do not create such tables.
check_allow_list() {
    local log="/var/log/clickhouse-server/clickhouse-server.log"
    if [ -f "$log" ] && rg -q --text \
        -e "Unknown database engine: Lazy" \
        -e "Caught exception while loading metadata: .*not supported in the configuration of a dynamic disk" \
        "$log"
    then
        # cleanup errors
        echo -e "Found allow-listed error in logs. Suppressing failure"$OK > /test_output/test_results.tsv
        # Finishing tests because following checks would fail
        exit 0
    fi
}

start_server || check_allow_list || (echo "Failed to start server" && exit 1)

clickhouse-client --receive_timeout 30 --query "SELECT 'Server successfully started', 'OK', NULL, ''" >> /test_output/test_results.tsv \
    || (rg --text "<Error>.*Application" /var/log/clickhouse-server/clickhouse-server.log > /test_output/application_errors.txt \
    && printf "Server failed to start (see application_errors.txt and clickhouse-server.clean.log)$FAIL%s\n" "$(trim_server_logs application_errors.txt)" \
    >> /test_output/test_results.tsv)

# Remove file application_errors.txt if it's empty
[ -s /test_output/application_errors.txt ] || rm -f /test_output/application_errors.txt

clickhouse-client --receive_timeout 30 --query="SELECT 'Server version: ', version()"

# Let the server run for a while before checking log.
sleep 60

# The mutation submitted to the previous release before the upgrade has to be resumed and finished by the
# new server on its own: the `SYSTEM STOP MERGES` that held it did not survive the restart, and nothing
# starts it explicitly. `sum(v)` is checked too, so that the mutation is required to have been applied to
# the data and not only marked done. The `sleep` above is normally enough, the loop is for a loaded runner.
if [ "$mutation_across_upgrade_submitted" = 1 ]
then
    mutation_across_upgrade_finished=0

    for _ in {1..60}
    do
        # `system.mutations` resolves every table it enumerates before the `WHERE` narrows the set down, so a
        # table that cannot be loaded makes this query throw instead of answering `0` or `1`.
        mutation_across_upgrade_finished=$(timeout 1m clickhouse-client --query "
            SELECT
                (SELECT count() = 1 AND countIf(NOT is_done OR latest_fail_reason != '') = 0
                    FROM system.mutations WHERE database = 'default' AND table = 'mutation_across_upgrade')
                AND (SELECT sum(v) FROM default.mutation_across_upgrade) = 500500" \
            2> /test_output/mutation_across_upgrade_error.txt) || mutation_across_upgrade_finished=cannot_check

        if [ "$mutation_across_upgrade_finished" = 1 ]
        then
            break
        fi

        sleep 1
    done

    if [ "$mutation_across_upgrade_finished" = 1 ]
    then
        echo -e "The mutation submitted before the upgrade was finished by the new server$OK" >> /test_output/test_results.tsv
    elif [ "$mutation_across_upgrade_finished" = cannot_check ]
    then
        printf "Cannot check whether the mutation submitted before the upgrade was finished (see mutation_across_upgrade_error.txt)$FAIL%s\n" "$(head_escaped /test_output/mutation_across_upgrade_error.txt)" >> /test_output/test_results.tsv
    else
        timeout 1m clickhouse-client --query "
            SELECT * FROM system.mutations
            WHERE database = 'default' AND table = 'mutation_across_upgrade'
            FORMAT Vertical" > /test_output/mutation_across_upgrade.txt 2>&1 ||:
        printf "The mutation submitted before the upgrade was not finished by the new server (see mutation_across_upgrade.txt)$FAIL%s\n" "$(head_escaped /test_output/mutation_across_upgrade.txt)" >> /test_output/test_results.tsv
    fi

    [ -s /test_output/mutation_across_upgrade_error.txt ] || rm -f /test_output/mutation_across_upgrade_error.txt
fi

stop_server || (echo "Failed to stop server" && exit 1)
mv /var/log/clickhouse-server/clickhouse-server.log /var/log/clickhouse-server/clickhouse-server.upgrade.log
cp /var/log/clickhouse-server/clickhouse-server.upgrade.log /test_output/clickhouse-server.upgrade.log

# Error messages (we should ignore some errors)
# A line whose message the previous release also logs after its last restart (`clickhouse-server.before_upgrade.log`)
#       needs no entry here: it is moved to `preexisting_error_messages.txt` below. An entry is only for an error that
#       the previous release does not log with the same text.
# FIXME https://github.com/ClickHouse/ClickHouse/issues/38643 ("Unknown index: idx.")
# FIXME Not sure if it's expected, but some tests from stress test may not be finished yet when we restarting server.
#       Let's just ignore all errors from queries ("} <Error> TCPHandler: Code:", "} <Error> executeQuery: Code:")
# FIXME https://github.com/ClickHouse/ClickHouse/issues/39197 ("Missing columns: 'v3' while processing query: 'v3, k, v1, v2, p'")
# Mutation errors are deliberately absent from this list: the mutations left unfinished by the stress
#       phase are killed before the upgrade (the `KILL MUTATION` loop above), so the upgraded server has
#       none to resume and a mutation error here is a real finding. Do not allow-list a new one - when a
#       test's intentionally broken mutation reaches this scan again, it is that kill step that is wrong.
#       A mutation error that the previous release also logs is moved like any other line; the kill step
#       reports the mutations it cannot kill on its own row.
# Row-policy errors are absent for the same reason: the row policies whose filter cannot be applied to a table they
#       cover are dropped before the upgrade. When a leftover policy's error reaches this scan, it is that drop step
#       that is wrong. Here too, an error that the previous release also logs is moved, and the drop step reports its
#       own failures.
# `NO_SUCH_INTERSERVER_IO_ENDPOINT` is expected during upgrades because replicated tables try to fetch parts
# from replicas that are being restarted and whose interserver endpoints are temporarily unavailable.
# `Azure::Storage::StorageException.*Not found address of host` is a transient Azure blob DNS resolution failure
#       for `openbucketforpublicci.blob.core.windows.net`. Filtered via regex in the secondary pipe below to match
#       both the Azure SDK exception type AND the DNS error together, so non-Azure DNS errors are not masked.
# `Cluster` + `Code: 198` + a first host label of one repeated character is the deliberately unresolvable
#       host of `04725_distributed_async_insert_long_directory_name`. Master no longer carries that test, but
#       this job runs the previous release's copy of the suite, cloned by tag above, and `--fake-drop` makes
#       its `DROP` a no-op, so the `Remote` table survives into the upgrade restart, where attaching it
#       resolves the address and logs the failure. The entry is needed until a release without the test is
#       the previous one. Filtered via regex in the secondary pipe below to require the `Cluster` logger AND
#       `Code: 198` AND a first host label of 64 or more identical characters, which is past the 63 octets
#       RFC 1035 permits a label, so a genuine failure to resolve a cluster peer still fails this job.
# `getInfoIfClickHouseDictionarySource` + `Code: 198` + the host `[x` is the same class for the dictionary of
#       `05493_dictionary_host_unclosed_bracket`, whose source host cannot be resolved by design: `--fake-drop` keeps it in
#       a shared `--database=test_N`, and the upgrade restart logs the failed resolution while it collects the dependencies
#       of the dictionary. `[x` is neither a host name nor a bracketed IPv6 address, so a failure to resolve any real host
#       still fails this job.
# `StorageKeeperMap` + a `05024_keeper_map_parenthesized_metadata*` table + `Failed to activate table because of
#       invalid metadata in ZooKeeper` is the same class: that test rewrites its own `metadata` znode into shapes a
#       server must refuse and reverts them at the end of the file, but stress worker 1 (`--database=test_1`) runs
#       with `memory_tracker_fault_probability`, so an injected `Code: 241` can stop the file before the `DROP`s at
#       its end run, leaving the tables it created behind with an unreadable znode. The upgrade restart re-attaches
#       them and logs this per table instead of refusing to start, which is what #115941 made it do on purpose.
#       Requires the `StorageKeeperMap` logger AND the backquoted fixture-table prefix, so the same message on any
#       other KeeperMap table - the shape a real metadata-compatibility regression takes - still fails this job.
# `RefreshTask` + a `test_*_r.bad_mv` view + `Keeper server doesn't have all feature flags` is the same class for
#       `04218_refreshable_mv_secondary_create`, whose `ATTACH`ed coordinated view a Keeper drawn without
#       `create_if_not_exists` stops already in the stress phase; a stop of the file before its final `DROP DATABASE`
#       leaves it to the upgraded server, which on the same flags stops it again. Any other stopped view still fails.
# `shard_1.data` + `ReplicatedMergeTreeAttachThread` + a read-only initialization on an empty `columns` znode is
#       `02980_dist_insert_readonly_replica` breaking it on purpose; an injected fault can stop the file before its
#       final `DROP DATABASE`. Other tables and error codes still fail; a `columns` value cut inside its header does not.
# `Query memory tracker: fault injected` is the stress phase's own fault injection (`memory_tracker_fault_probability`
#       of stress worker 1) reaching the upgraded server with the work the stress phase left behind: a distributed
#       DDL entry (e.g. an `ON CLUSTER` `BACKUP`) and a pending batch of a `Distributed` table both keep the settings
#       of the query that created them and run again after the restart. Nothing enables fault injection on the
#       upgraded server itself, so this message is never a compatibility signal, whichever component logs it.
# `Code: 153` + `Division by zero` in `intDiv(100, x)` + `While executing TTL` is `05073_column_ttl_recompute_materialized`
#       failing a TTL merge on purpose: the column TTL resets `x` to 0, from which the `MATERIALIZED intDiv(100, x)` column
#       of `t_column_ttl_materialized_undefined` cannot be computed. In a stress worker's shared `--database=test_N` the
#       table outlives the test, as `--fake-drop` ignores its `DROP`, and both the previous release and the upgraded server
#       retry the merge without end (issue #123953). The two entries, one per spelling of the constant (`100`, or
#       `100_UInt8` when the analyzer builds the expression), pin the code, the fixture's expression and the TTL context,
#       so any other failing TTL merge still fails this job.
# `SystemLogQueue` + `Queue had been full` overflow happens under heavy stress test load and is not a
#       compatibility bug. Filtered via regex in the secondary pipe below to require both the component name
#       AND the specific overflow phrase together (the log format is `SystemLogQueue (system.<table>): Queue
#       had been full ...`), so other SystemLogQueue errors are not masked.
# `TraceCollector` + `CANNOT_READ_FROM_FILE_DESCRIPTOR` is a transient pipe close error during server shutdown,
#       unrelated to upgrade compatibility. Filtered via regex in the secondary pipe below to require both
#       the component name AND the specific error code together, so non-pipe TraceCollector errors are not masked.
# `This engine is deprecated and is not supported in transactions` appears for Ordinary engine tables from old versions.
# `e.what() = failed to parse response body` is a transient Azure blob storage batch-parsing error from
#       `Azure::Storage::Blobs`. Narrowed with the `e.what() = ` prefix to only match caught C++ exceptions of this
#       type (stable ClickHouse exception formatting), so arbitrary log lines containing the phrase are not masked.
# `while loading statistics` + `ILLEGAL_STATISTICS` appears when the statistics file format version changes between
#       releases. The new binary cannot deserialize old statistics files and throws ILLEGAL_STATISTICS (Code: 708).
#       Filtered via regex in the secondary pipe below to require both the loading context AND the error code together.
# `hash of uncompressed files doesn't match` + `is not byte-identical to data on another replicas` is expected while
#       replicas run different versions (docs/guides/oss/update.mdx): the upgraded server redoes a merge or mutation that
#       the other replica committed under the previous release, uncompressed part files such as `statistics.packed` change
#       format between releases, and the replica then fetches the part. Filtered only when it is the sole mismatch, so
#       divergent data of the part's own columns (`uncompressed hash of compressed files`), a different number of files
#       and the KILL MUTATION `different columns hash` case still fail this job. Each projection is one uncompressed
#       `<name>.proj` entry of the parent part's checksums, so divergent projection data is not detected here.
# `No stream (column1_renamedcolumn1.bin) file checksum for column column1_renamed` is the unique signature of
#       issue #102259 (`getFileNameForRenamedColumnStream` uses `substr(0, N)` instead of `substr(N)`, producing
#       `<renamed><original>.bin` instead of `<renamed>.bin`). The fix is in PR #102689; until it lands, the
#       upgraded server detaches the renamed-column parts of `02538_alter_rename_sequence`'s `wrong_metadata_wide`
#       table. Matched via the exact corrupted filename + column name, which is unique to that test and that bug.
# `No stream (ba1.bin) file checksum for column b` is the same bug observed on
#       `02555_davengers_rename_chain`'s `wrong_metadata` table. The test chains `a -> a1` and then
#       `a1 -> b`, so the corrupted file name is `<new=b><old=a1>.bin = ba1.bin` for column `b`. The
#       `<column><stream>` combination is unique to this chained-rename test.
# `wrong_metadata` + `Detaching broken part` + `backward incompatibility` is the follow-up cleanup line for
#       the same issue: a "Detaching broken part" notice that does not contain the corrupted filename.
#       Filtered via regex in the secondary pipe below to require all three substrings together, so unrelated
#       broken-part detach messages are not masked. The regex matches both `wrong_metadata` (from
#       `02555_davengers_rename_chain`) and `wrong_metadata_wide` (from `02538_alter_rename_sequence`).
# `RaftInstance: session` + `failed to read rpc header from socket` + `due to error` is a benign NuRaft
#       shutdown-time message emitted by `rpc_session::start` in `contrib/NuRaft/src/asio_service.cxx` when
#       the peer side of an accepted RPC connection (in single-node Keeper this is a loopback `::1` client)
#       closes its socket before the acceptor cancels its pending header read. The already-allow-listed sibling
#       `RaftInstance: failed to accept a rpc connection due to error 125` is the inverse race (acceptor wins);
#       this regex covers the other variant (peer wins, read returns EOF or another transient socket error).
#       Filtered via regex in the secondary pipe below to require all three substrings together, so unrelated
#       RaftInstance errors are not masked.
# `Failed to flush system log system.metric_log` + `DEADLOCK_AVOIDED` is a transient lock-timeout emitted by
#       `SystemLog<MetricLogElement>::flushImpl` when the background `MetricLog` flush loop races with the
#       ongoing upgrade-test shutdown sequence. Another worker (DROP/RENAME/DETACH on `system.metric_log`,
#       or a parallel mutation/merge) holds the table-level write lock, the flush blocks for the 60s timeout,
#       and then aborts with code 473 (`DEADLOCK_AVOIDED`). Losing a few `MetricLogElement` samples during
#       shutdown is harmless; the upgrade-check stage is not asserting on metric continuity. Filtered via
#       regex in the secondary pipe below to require BOTH the `SystemLog` flush wrapper for `metric_log` AND
#       the `DEADLOCK_AVOIDED` error code together, so unrelated lock-timeout errors and unrelated
#       `metric_log` errors are not masked.
# `PostgreSQLConnectionPool: Connection error` and `DatabasePostgreSQL::removeOutdatedTables` + `Connection to`
#       + `failed` are benign background-reconnection errors from a `DatabasePostgreSQL` engine left behind by
#       `04210_show_remote_databases_in_system_tables` when the stress phase interrupts that test between its
#       `CREATE DATABASE ... ENGINE = PostgreSQL('192.0.2.1:5432', ...)` and the final `DROP DATABASE` (the
#       documentation IP `192.0.2.1`, RFC 5737, is intentionally unreachable). `DatabasePostgreSQL::startup`
#       always activates the `PostgreSQLCleanerTask`, so after the upgrade restart the leftover database's cleaner
#       task (`removeOutdatedTables`) tries to connect and the connection pool logs `<Error>` for each retry.
#       Filtered via regex in the secondary pipe below to require the PostgreSQL connection-pool / cleaner-task
#       context AND a connection failure to the known 04210 fixture host `192.0.2.1:5432` together, so a real
#       cleaner-task connect failure on a different (persisted) host, or a non-connection PostgreSQL regression
#       (auth, protocol, query errors), still fails this job.
#       The same leftover `DatabasePostgreSQL` engine reaches the same unreachable host through two more code
#       paths that also log the benign connection failure, so they are filtered the same way:
#       `DatabasePostgreSQL::getTablesIterator` (a `system.tables` scan reads the leftover engine and probes
#       the pool; it deliberately swallows the error and logs it via `tryLogCurrentException`), and
#       `AsyncLoader::worker` (the post-upgrade startup asynchronously loads the leftover engine and logs the
#       same `POSTGRESQL_CONNECTION_FAILURE` (Code: 614) exception). Both matchers require the PostgreSQL
#       code-path context AND a connection failure to the known 04210 fixture host `192.0.2.1:5432` together
#       (the `AsyncLoader` one additionally pins the PostgreSQL-specific `Code: 614`). `PoolWithFailover::get`
#       builds every `pqxx::broken_connection` into the same `Code: 614` / `Connection to <host_port> failed`
#       text, so scoping to the fixture host (not any `Connection to .* failed`) keeps genuine connect-time
#       PostgreSQL regressions on a persisted `DatabasePostgreSQL` (a different host, or a non-614 code)
#       still failing this job.
# The MySQL matchers below filter the same class of benign connection failure from a `DatabaseMySQL` engine
#       that `04210_show_remote_databases_in_system_tables` also creates
#       (`ENGINE = MySQL('192.0.2.1:3306', ...)`, the same unreachable RFC 5737 host). On the post-upgrade
#       restart the engine probes the server while loading the persisted object and logs `<Error>` for the
#       expected connection failure. Filtered to require the MySQL component AND the connection-failure
#       symptom together, so real MySQL regressions (auth, protocol, query errors) are not masked.
# `is broken and needs manual correction` / `while loading part` + Code 697 (CANNOT_RESTORE_TO_NONENCRYPTED_DISK)
#       is a benign leftover-state error from the `Backup` database engine. The `03276`/`03277`/`03278`/`03279`
#       backup-database tests `CREATE DATABASE ... ENGINE = Backup(...)` and drop it, but the upgrade check runs
#       the client with `--fake-drop` (DROP queries are ignored), so the database survives into the upgrade
#       restart. When the run randomly enables `--encrypted-storage`, the backed-up parts are encrypted; on
#       restart the MergeTree part loader reads them through the Backup engine's `DiskBackup` (a non-encrypted
#       virtual disk), so `BackupImpl::readFileImpl` rejects each encrypted part with Code 697 and the loader logs
#       it as a broken part. This is expected: an encrypted backup stores already-encrypted bytes and no disk key,
#       so it can only be read back on an encrypted disk; the Backup DB engine cannot serve it, no crash/data loss.
#       Scoped to the part-loader wrapper (`is broken and needs manual correction` OR `while loading part`), which
#       Code 697 only carries on this background Backup-engine read path (`BackupImpl.cpp` readFileImpl, ~912).
#       The explicit RESTORE-to-disk path (`copyFileToDisk`, ~1038) throws the same message straight to the client
#       without a part-loader wrapper, so a real regression restoring an encrypted backup to a non-encrypted
#       destination still surfaces. The scope is database-name-independent, so it covers all four tests regardless
#       of the surviving DB name (`03279` -> `..._inner_backup_database`; `03277` -> `..._restore`). The follow-up
#       `Detaching broken part` + `backward incompatibility` cleanup line carries no Code 697 message, so it is
#       matched by the sibling regex below, scoped to the backup-database DB-name tokens (`backup_database` for
#       `03276`/`03278`/`03279`, and the full unique test-name prefix
#       `03277_database_backup_database_file_engine.*_restore` for `03277`) so unrelated broken-part errors are not
#       masked. `03277`'s restore DB is named `${CLICKHOUSE_TEST_UNIQUE_NAME}_restore`, which embeds the test file
#       name, so keying on the bare `_restore` token would also swallow real regressions for ordinary restored
#       objects created by other previous-release tests (e.g. `${TABLE}_restored`, `t_restore_*`).
# `DDLWorker(rdb_test_...)` + `Error on initialization of rdb_test_...` + `Mapping for table with UUID=... already
#       exists` + `TABLE_ALREADY_EXISTS` is benign noise from the `--replicated-database` test wrapper during the
#       upgrade restart. `clickhouse-test --replicated-database` creates each test's database as
#       `ENGINE=Replicated(...)` named `rdb_test_<rnd>_<shard>`. On the upgrade restart the database's DDLWorker
#       runs `DatabaseReplicatedDDLWorker::initializeReplication` -> `recoverLostReplica`, which re-creates tables
#       from the ZooKeeper metadata snapshot. If a stale local table still owns a table's UUID (e.g. a leftover
#       `_tmp_replace_*` from `CREATE OR REPLACE`, or a table not yet finally dropped), `addUUIDMapping` reports the
#       collision as a non-fatal `TABLE_ALREADY_EXISTS` (code 57). The DDLWorker main loop catches it, logs this
#       `<Error> ... Error on initialization of ...` line, waits 5s and retries; recovery self-heals (after enough
#       retries `max_retries_before_automatic_recovery` forces a digest reset). The server stays up - every other
#       upgrade-check sub-test (incl. "Server successfully started") passes; only the post-restart `<Error>` scrub
#       trips. Filtered via regex in the secondary pipe below to require ALL of: `Error on initialization of`
#       (logged at exactly one site, the DDLWorker recovery retry), the `rdb_test_` test-DB prefix, the UUID mapping
#       message, AND the `TABLE_ALREADY_EXISTS` code together. So a real `LOGICAL_ERROR` UUID-mapping crash, the same
#       collision on a non-test database, a different init failure on an `rdb_test_` DB, and unrelated
#       `TABLE_ALREADY_EXISTS` errors all still surface.
# `DDLWorker(rdb2_03206_replication_lag_metric_...)` + `Mapping for table with UUID=... already exists` +
#       `TABLE_ALREADY_EXISTS` comes from `03206_replication_lag_metric`, which creates two replicas of one `Replicated`
#       database on one server and creates its table through the first one, `rdb1_...`. Every replica creates a table
#       with the UUID from the DDL log, so the second replica, `rdb2_...`, collides with the table of `rdb1_...`, and its
#       DDLWorker retries every 5s, replaying the entry and then recovering the replica, until the test drops both
#       databases. When the stress run stops the test before its `DROP DATABASE` queries, the previous release and the
#       upgraded server both retry without end. Filtered via regex in the secondary pipe below to require the DDLWorker
#       of the fixture's second replica, the UUID mapping message AND `TABLE_ALREADY_EXISTS` together, so the same
#       collision on any other database, or any other error of that database, still fails this job.
# `StorageFileLog` + `The absolute data path should be inside` is expected:
#       `04202_filelog_attach_path_outside_user_files` has an explicit `ATTACH` query for a path outside `user_files_path`.
# `StorageFileLog::StorageFileLog` + `neither a regular file, nor a directory` (a file path) or
#       `The directory ... of the path ... does not exist` or `Globs are supported only in the file name of the path`
#       (a glob path; the second when the directory name has glob characters) is a `FileLog` table left behind without its
#       files by a test whose `DROP TABLE` did not run. Scoped to the tests that do this, so a missing path of any other table still fails.
# `StorageKafka` + a `users` table + `Invalid frame size 1213486160` (`HTTP` read as a Kafka frame size) is the table of
#       `04092_kafka_named_tuple_dot_access`: its broker `localhost:10000` is Azurite's HTTP port in this job, and `--fake-drop`
#       keeps the table and its view, so the upgraded server polls it twice a second. Another table, frame size or Kafka error
#       still fails this job. Remove the entry when the previous release's copy of the test uses a closed port.
# `PartMovesBetweenShardsOrchestrator` + `NO_SUCH_DATA_PART` on the shard of `05565_part_move_to_shard_source_part_removed`
#       or of `05842_part_move_to_shard_source_part_mutated` is the move of these tests, whose part they remove or replace
#       by a mutation on purpose: the stress phase can stop the file before its `KILL PART_MOVE_TO_SHARD`, and the upgraded
#       server retries the move every 3 seconds. Requires the orchestrator, the fixture's destination shard and the code
#       together, so a failed move of any other table still fails this job.
# `processQueueEntry` + `Received error from remote server` + `NO_SUCH_DATA_PART` for the `dst` table of
#       `05842_part_move_to_shard_source_part_mutated`, which asks the `src` replica of the fixture for a part, is the same
#       fixture with a statement lost: the test stops the fetches of `dst` to choose when the part is cloned, and a client
#       stopped by the fault injection of the stress worker skips its `SYSTEM START FETCHES dst`. The file goes on, replaces
#       the source part by a mutation and cancels the move, but the cancel waits for the destination, and its rollback
#       leaves the `CLONE_PART_FROM_SHARD` entry in the queue of the destination
#       (https://github.com/ClickHouse/ClickHouse/issues/138269). The restart lifts the stop of the fetches, so the upgraded
#       server keeps asking for a part that is not there anymore. Requires the fixture's destination table, the replica path
#       of its source and the code together, so a failed fetch of any other table still fails this job.
#       The server side of the same request, `InterserverIOHTTPHandler` + `No part ... in table`, has nothing of the
#       fixture in it, so it is ignored only for the parts that the lines of the fixture name (see
#       `part_move_fixture_missing_parts.txt` below): the same error about any other part still fails this job, and the
#       one about the same part of another table does too, by the line of the table that asks, which is in this server.
# `Cannot quickly remove directory ... delete_tmp_... by removing files; fallback to recursive removal` + `CANNOT_RMDIR`
#       (`Directory not empty`) for a table of the `skip_index_stale_type` tests, and the `MetadataOperationsHolder::commit`
#       line logged for the same directory just before it: these tests fully expire a column by its TTL in a mutation, and
#       the previous release leaves the files of that column in the new part on an object storage disk without listing
#       them in `checksums.txt` (https://github.com/ClickHouse/ClickHouse/issues/134206). The upgraded server loads such
#       a part as outdated and removes it: removing the listed files leaves the directory non-empty, and the part is then
#       removed recursively. It is fixed in https://github.com/ClickHouse/ClickHouse/pull/134298, so the parts written by
#       the upgraded server do not have it; remove both entries when the previous release has the fix. The first entry
#       requires the tables of these tests (including the `t_absent_` ones of `04869` and `05031`), so the same error for
#       any other table still fails this job. It accepts both variants of the reason: `strerror: Directory not empty` on
#       an encrypted disk, where the error comes from the metadata transaction, and `the directory is not empty` on a
#       plain object storage disk, which checks it before starting the transaction. The second one cannot name a table,
#       because `MetadataOperationsHolder::commit` logs only the path, so it requires the removal of a `delete_tmp_`
#       directory of a part on the `s3` disks with `Directory not empty`; such a line is always followed by the
#       table-scoped one. The table name has no ` (uuid)` suffix when the test database is `Ordinary`.
# `ReplicatedMergeTreeAttachThread` + `TOO_MANY_UNEXPECTED_DATA_PARTS` on `t_replace_cover_rep` is the fixture of
#       `05259_replace_partition_covers_outdated_parts_replicated`: it stops cleanup and drops a part, leaving two parts
#       on disk that are no longer in ZooKeeper until its `REPLACE PARTITION` writes a part that covers them. An injected
#       `Code: 241` can stop the file between the two, and then every restart, of the previous release too, refuses to
#       attach the table. Requires the attach thread, the fixture table and the code together, so the same refusal of
#       any other table still fails this job.
# `ReplicatedMergeTreeAttachThread` + `TOO_MANY_UNEXPECTED_DATA_PARTS` on `t_fetch_missing_znode_r2` /
#       `t_merge_missing_znode_r2` is the fixture of `05229_fetch_entry_for_local_part_missing_in_zookeeper` /
#       `05230_merge_entry_for_local_part_missing_in_zookeeper`: each removes the ZooKeeper node of the only part of
#       `r2` by hand and drops both tables only in its last statement. A file stopped before that statement leaves the
#       table, and then every restart refuses to attach it. Requires the attach thread, the fixture tables and the code
#       together, so the same refusal of any other table still fails this job.
# `MutatePlainMergeTreeTask` / `MergeTreeBackgroundExecutor` + `FUNCTION_THROW_IF_VALUE_IS_NON_ZERO` for the task
#       `1_1_1_0_3` is the mutation of `05331_replace_partition_covers_outdated_mutated_parts`, which fails on purpose
#       (`k = 2 OR throwIf(k = 1)`). When an injected `Code: 241` fails the commit of the empty covering part of its
#       `REPLACE PARTITION`, the previous release rolls back only that part and leaves `1_1_1_0` outdated in memory
#       only, so the mutation has no part to do, is not listed as unfinished and is not killed before the upgrade; the
#       upgraded server loads `1_1_1_0` as active again and keeps retrying the mutation. The fix is in
#       https://github.com/ClickHouse/ClickHouse/pull/133703; remove the entry when the previous release has it. The
#       lines carry the UUID of the table instead of its name, so the entry requires the task of that part and mutation
#       version, the code and the predicate of the fixture together, and any other failed mutation still fails this job.
# `ReplicatedMergeTreeAttachThread` + `DUPLICATE_INTERSERVER_IO_ENDPOINT` on `already_exists_1` / `already_exists_2` is the
#       fixture of `03167_attach_as_replicated_errors`: its `ATTACH TABLE already_exists_1 AS REPLICATED` fails on purpose on
#       the replica path of `already_exists_2` but rewrites the stored definition first, and the last statement of the file
#       converts it back. A client stopped by the fault injection of the stress worker skips that statement, and then every
#       restart, of the previous release too, loads both tables on one replica and one of them stays readonly
#       (https://github.com/ClickHouse/ClickHouse/issues/137252; remove the entry when the previous release has the fix).
#       Requires the fixture tables, the code and the fixture's replica path together, so a duplicate endpoint of any other
#       table still fails this job.
# The parts that the `dst` table of `05842_part_move_to_shard_source_part_mutated` asks its source for and does not get,
# as patterns for the lines of the server side of these requests. Without such requests the file is empty, and an empty
# file of patterns matches nothing.
grep -ao -e "<Error> test_[a-z0-9_]*\.dst\( ([0-9a-f-]*)\)\?: .*StorageReplicatedMergeTree::processQueueEntry.*Code: 86\. DB::HTTPException: Received error from remote server [^ ]*%2Fclickhouse%2F05842_part_move_to_shard_source_part_mutated_[^%]*%2Fsrc%2Freplicas%2Fr1&part=[A-Za-z0-9_-]*&" /test_output/clickhouse-server.upgrade.log \
    | sed -e 's/.*&part=\([A-Za-z0-9_-]*\)&$/<Error> InterserverIOHTTPHandler: Code: 232\\. DB::Exception: No part \1 in table\\. (NO_SUCH_DATA_PART)/' \
    | sort -u > /tmp/part_move_fixture_missing_parts.txt

echo "Check for Error messages in server log:"
rg -Fav -e "Code: 236. DB::Exception: Cancelled merging parts" \
           -e "Code: 236. DB::Exception: Cancelled mutating parts" \
           -e "REPLICA_IS_ALREADY_ACTIVE" \
           -e "REPLICA_ALREADY_EXISTS" \
           -e "ALL_REPLICAS_LOST" \
           -e "DDLWorker: Cannot parse DDL task query" \
           -e "RaftInstance: failed to accept a rpc connection due to error 125" \
           -e "UNKNOWN_DATABASE" \
           -e "NETWORK_ERROR" \
           -e "UNKNOWN_TABLE" \
           -e "ZooKeeperClient" \
           -e "KEEPER_EXCEPTION" \
           -e "DirectoryMonitor" \
           -e "DistributedInsertQueue" \
           -e "TABLE_IS_READ_ONLY" \
           -e "Code: 1000, e.code() = 111, Connection refused" \
           -e "Error during draining" \
           -e "Timeout during draining" \
           -e "UNFINISHED" \
           -e "NETLINK_ERROR" \
           -e "Renaming unexpected part" \
           -e "PART_IS_TEMPORARILY_LOCKED" \
           -e "and a merge is impossible: we didn't find" \
           -e "found in queue and some source parts for it was lost" \
           -e "is lost forever." \
           -e "Unknown index: idx." \
           -e "} <Error> TCPHandler: Code:" \
           -e "} <Error> executeQuery: Code:" \
           -e "Missing columns: 'v3' while processing query: 'v3, k, v1, v2, p'" \
           -e "The set of parts restored in place of" \
           -e "(ReplicatedMergeTreeAttachThread): Initialization failed. Error" \
           -e "Code: 269. DB::Exception: Destination table is myself" \
           -e "Coordination::Exception: Connection loss" \
           -e "No connection to ZooKeeper, cannot get shared table ID" \
           -e "Session expired" \
           -e "TOO_MANY_PARTS" \
           -e "Authentication failed" \
           -e "Cannot flush" \
           -e "Container already exists" \
           -e "doesn't have metadata version on disk" \
           -e "Unknown codec family: ZSTD_QAT" \
           -e "Unknown codec family: DEFLATE_QPL" \
           -e "Bad get: has String, requested UInt64. (BAD_GET" \
           -e "Disk does not support stat. (NOT_IMPLEMENTED" \
           -e "QUALIFY clause is not supported in the old analyzer" \
           -e "Cannot open file /var/lib/clickhouse/access/" \
           -e "NO_SUCH_INTERSERVER_IO_ENDPOINT" \
           -e "Mapping for table with UUID=1f474183-1403-4282-9309-21f6e3518dab already exists" \
           -e "Cannot parse projection test_projection" \
           -e "Key expressions cannot contain subqueries" \
           -e "Expression must be deterministic but it contains non-deterministic part" \
           -e "This engine is deprecated and is not supported in transactions" \
           -e "e.what() = failed to parse response body" \
           -e "Tuple element name 'null' is reserved" \
           -e "No stream (column1_renamedcolumn1.bin) file checksum for column column1_renamed" \
           -e "No stream (ba1.bin) file checksum for column b" \
           -e "Query memory tracker: fault injected" \
           -e "Code: 153. DB::Exception: Division by zero: while executing 'FUNCTION intDiv(100 :: 1, x :: 0) -> intDiv(100, x) Int8 : 3': While executing TTL. (ILLEGAL_DIVISION)" \
           -e "Code: 153. DB::Exception: Division by zero: while executing 'FUNCTION intDiv(100_UInt8 :: 1, x :: 0) -> intDiv(100_UInt8, x) Int8 : 3': While executing TTL. (ILLEGAL_DIVISION)" \
    /test_output/clickhouse-server.upgrade.log \
    | grep -av -e "_repl_01111_.*Mapping for table with UUID" \
    | grep -av -e "Error on initialization of rdb_test_.*Mapping for table with UUID=.*already exists.*TABLE_ALREADY_EXISTS" \
    | grep -av -e "DDLWorker(rdb2_03206_replication_lag_metric_.*Mapping for table with UUID=.*already exists.*TABLE_ALREADY_EXISTS" \
    | grep -av -e "Azure::Storage::StorageException.*Not found address of host" \
    | grep -av -e "Cluster: Code: 198.*Not found address of host: \(.\)\1\{63,\}" \
    | grep -av -e "getInfoIfClickHouseDictionarySource.*Code: 198\. DB::NetException: Not found address of host: \[x\. (DNS_ERROR)" \
    | grep -av -e "StorageKeeperMap (.*\.\`05024_keeper_map_parenthesized_metadata.*Failed to activate table because of invalid metadata in ZooKeeper" \
    | grep -av -e "RefreshTask(test_[a-z0-9_]*_r\.bad_mv): Keeper server doesn't have all feature flags required by refreshable MV: MULTI_READ, CREATE_IF_NOT_EXISTS\. The view is stopped\." \
    | grep -av -e "<Error> shard_1\.data (ReplicatedMergeTreeAttachThread): Initialization failed, table will remain readonly\. Error: Code: 27\. DB::Exception: Cannot parse input: expected 'columns format version: 1.n' at end of stream" \
    | grep -av -e "SystemLogQueue.*Queue had been full" \
    | grep -av -e "TraceCollector.*CANNOT_READ_FROM_FILE_DESCRIPTOR" \
    | grep -av -e "while loading statistics.*ILLEGAL_STATISTICS" \
    | grep -av -e "(\(Merge\|Mutate\)FromLogEntryTask): Code: 40\. DB::Exception: Checksums of parts don't match: hash of uncompressed files doesn't match ([0-9a-f]* vs [0-9a-f]*)\. (CHECKSUM_DOESNT_MATCH) (version .*)\. Data after \(merge\|mutation\) is not byte-identical to data on another replicas\." \
    | grep -av -e "wrong_metadata.*Detaching broken part.*backward incompatibility" \
    | grep -av -e "RaftInstance: session.*failed to read rpc header from socket.*due to error" \
    | grep -av -e "SystemLog.*Failed to flush system log system\.metric_log.*DEADLOCK_AVOIDED" \
    | grep -av -e "PostgreSQLConnectionPool: Connection error.*192\.0\.2\.1., port 5432 failed" \
    | grep -av -e "DatabasePostgreSQL::removeOutdatedTables.*Connection to .192\.0\.2\.1:5432. failed" \
    | grep -av -e "DatabasePostgreSQL::getTablesIterator.*Connection to .192\.0\.2\.1:5432. failed" \
    | grep -av -e "AsyncLoader::worker.*Code: 614.*Connection to .192\.0\.2\.1:5432. failed" \
    | grep -av -e "mysqlxx::Pool.*Failed to connect to MySQL" \
    | grep -av -e "Application: Connection to mysql failed" \
    | grep -av -e "DatabaseMySQL.*Connections to mysql failed" \
    | grep -av -e "is broken and needs manual correction.*is encrypted in the backup, it can be restored only to an encrypted disk" \
    | grep -av -e "while loading part.*is encrypted in the backup, it can be restored only to an encrypted disk" \
    | grep -av -e "backup_database.*Detaching broken part.*backward incompatibility" \
    | grep -av -e "03277_database_backup_database_file_engine.*_restore.*Detaching broken part.*backward incompatibility" \
    | grep -av -e "StorageFileLog (.*): The absolute data path should be inside" \
    | grep -av -e "StorageFileLog::StorageFileLog(.*): Code: 36\. DB::Exception: The path .*/user_files/\(02889_file_log_save_errors\|05316_file_log_copytruncate\|05316_file_log_error_does_not_lock_table\|05316_file_log_relative_path\|05317_file_log_partial_last_line\|05318_file_log_one_bad_file\|05319_file_log_rename_in_reused_inode\|05394_file_log_modify_after_rename_recreate\|05394_filelog_engine_file_source_grant\|05395_filelog_drop_idle_while_other_busy\|06017_values_format_no_expressions_filelog\)_.* neither a regular file, nor a directory" \
    | grep -av -e "StorageFileLog::StorageFileLog(.*): Code: 36\. DB::Exception: Globs are supported only in the file name of the path .*/user_files/05316_file_log_globs_" \
    | grep -av -e "StorageFileLog::StorageFileLog(.*): Code: 36\. DB::Exception: The directory .*/user_files/05316_file_log_globs_.* of the path .* does not exist" \
    | grep -av -e "<Error> StorageKafka (test_[a-z0-9_]*\.users): Exception during poll: Invalid frame size 1213486160 (a response has at most [0-9]* bytes" \
    | grep -av -e "(PartMovesBetweenShardsOrchestrator): .*Code: 232\. DB::Exception: Part [^ ]* is not active on replica [^ ]*, it cannot be attached on shard /clickhouse/\(05565_part_move_to_shard_source_part_removed\|05842_part_move_to_shard_source_part_mutated\)_[^/]*/dst\. (NO_SUCH_DATA_PART)" \
    | grep -av -e "<Error> test_[a-z0-9_]*\.dst\( ([0-9a-f-]*)\)\?: .*StorageReplicatedMergeTree::processQueueEntry.*Code: 86\. DB::HTTPException: Received error from remote server [^ ]*%2Fclickhouse%2F05842_part_move_to_shard_source_part_mutated_[^%]*%2Fsrc%2Freplicas%2Fr1&part=[A-Za-z0-9_-]*&.*Code: 232\. DB::Exception: No part [^ ]* in table\. (NO_SUCH_DATA_PART)" \
    | grep -av -f /tmp/part_move_fixture_missing_parts.txt \
    | grep -av -e "<Error> test_[a-z0-9_]*\.t_\(sibling\|two_indices\|rematerialize\|absent\)_[a-z_]*\( ([0-9a-f-]*)\)\?: Cannot quickly remove directory [^ ]*/delete_tmp_[^/ ]* by removing files; fallback to recursive removal\. Reason: Code: 566\. .*\(strerror: Directory not empty\|Unable to remove directory [^ ]*/delete_tmp_[^/ ]*, the directory is not empty\).*(CANNOT_RMDIR)" \
    | grep -av -e "<Error> void DB::MetadataOperationsHolder::commit(): Code: 566\. DB::ErrnoException: Cannot remove directory /var/lib/clickhouse/disks/s3/[^ ]*/delete_tmp_[^/ ]*: , errno: 39, strerror: Directory not empty: While committing metadata operation" \
    | grep -av -e "<Error> test_[a-z0-9_]*\.t_replace_cover_rep (ReplicatedMergeTreeAttachThread): Initialization failed, table will remain readonly\. Error: Code: 231\. DB::Exception: The local set of parts of table test_[a-z0-9_]*\.t_replace_cover_rep .*(TOO_MANY_UNEXPECTED_DATA_PARTS)" \
    | grep -av -e "<Error> test_[a-z0-9_]*\.t_\(fetch\|merge\)_missing_znode_r2 (ReplicatedMergeTreeAttachThread): Initialization failed, table will remain readonly\. Error: Code: 231\. DB::Exception: The local set of parts of table test_[a-z0-9_]*\.t_\(fetch\|merge\)_missing_znode_r2 .*(TOO_MANY_UNEXPECTED_DATA_PARTS)" \
    | grep -av -e "\({[0-9a-f-]*::1_1_1_0_3} <Error> MutatePlainMergeTreeTask\|{[0-9a-f-]*::1_1_1_0_3} <Error> virtual bool DB::MutatePlainMergeTreeTask::executeStep()\|<Error> MergeTreeBackgroundExecutor: Exception while executing background task {[0-9a-f-]*::1_1_1_0_3}\): Code: 395\. DB::Exception: Value passed to 'throwIf' function is non-zero: while executing 'FUNCTION or(equals(__table1\.k, 2_UInt8) :: 3, throwIf(equals(__table1\.k, 1_UInt8)) :: 2) -> .*(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)" \
    | grep -av -e "<Error> test_[a-z0-9_]*\.already_exists_[12] (ReplicatedMergeTreeAttachThread): Initialization failed, table will remain readonly\. Error: Code: 220\. DB::Exception: Duplicate interserver IO endpoint: DataPartsExchange:default:/clickhouse/tables/[0-9a-f-]*/s1/replicas/r1\. (DUPLICATE_INTERSERVER_IO_ENDPOINT)" \
    | grep -Fa "<Error>" > /test_output/upgrade_error_messages.txt || true

if [ -s /test_output/upgrade_error_messages.txt ] \
    && ! python3 /repo/tests/docker_scripts/split_preexisting_errors.py \
        /var/log/clickhouse-server/clickhouse-server.before_upgrade.log \
        /test_output/upgrade_error_messages.txt /test_output/preexisting_error_messages.txt
then
    echo -e "Cannot compare the error messages with those of the previous release$FAIL" >> /test_output/test_results.tsv
fi
[ -s /test_output/preexisting_error_messages.txt ] || rm -f /test_output/preexisting_error_messages.txt

if [ -s /test_output/upgrade_error_messages.txt ]; then
    printf "Error message in clickhouse-server.log (see upgrade_error_messages.txt)$FAIL%s\n" "$(head_escaped /test_output/upgrade_error_messages.txt)" >> /test_output/test_results.tsv
else
    echo -e "No Error messages after server upgrade$OK" >> /test_output/test_results.tsv
fi

# Remove file upgrade_error_messages.txt if it's empty
[ -s /test_output/upgrade_error_messages.txt ] || rm -f /test_output/upgrade_error_messages.txt

# Grep logs for sanitizer asserts, crashes and other critical errors
check_logs_for_critical_errors

tar -chf /test_output/coordination.tar /var/lib/clickhouse/coordination ||:

collect_query_and_trace_logs
# Only the upgraded server's log: the previous release's profiles were moved aside above.
collect_jemalloc_profiles /var/log/clickhouse-server/clickhouse-server.upgrade.log

mv /var/log/clickhouse-server/stderr.log /test_output/
