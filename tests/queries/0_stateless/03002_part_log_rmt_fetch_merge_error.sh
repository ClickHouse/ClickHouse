#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree, no-fasttest, no-random-detach
# Tag no-random-detach: `rmt_master` is detached while `rmt_slave` fetches the merged part from it, the fetch breaks
#   with `Unexpected EOF` instead of the `ABORTED` reply, and that adds a failed `DownloadPart` row to
#   `system.part_log`
# SMT: The merge process is completely different from RMT
# no-fasttest: Avoid long waits

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Disable force_primary_key_reverse_order: creates ReplicatedMergeTree with ORDER BY, tests merge errors in part_log
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

set -e

function wait_until()
{
    local q=$1 && shift
    while [ "$($CLICKHOUSE_CLIENT -m -q "$q")" != "1" ]; do
        sleep 1
    done
}

$CLICKHOUSE_CLIENT -m -q "
    drop table if exists rmt_master;
    drop table if exists rmt_slave;

    create table rmt_master (key Int) engine=ReplicatedMergeTree('/clickhouse/{database}', 'master') order by key settings always_fetch_merged_part=0, old_parts_lifetime=600;
    -- always_fetch_merged_part=1, consider this table as a 'slave'
    create table rmt_slave (key Int) engine=ReplicatedMergeTree('/clickhouse/{database}', 'slave') order by key settings always_fetch_merged_part=1, old_parts_lifetime=600;

    insert into rmt_master values (1);

    system sync replica rmt_master;
    system sync replica rmt_slave;
    system stop replicated sends rmt_master;
    optimize table rmt_master final settings alter_sync=1, optimize_throw_if_noop=1;
"

# wait until rmt_slave will try to fetch the part and reflect this error in system.part_log
wait_until "
    system flush logs part_log;
    select count()>0 from system.part_log where event_date >= yesterday() AND event_time >= now() - 600 AND table = 'rmt_slave' and database = '$CLICKHOUSE_DATABASE' and error > 0;
"

$CLICKHOUSE_CLIENT -m -q "
    select 'before';
    select table, event_type, error>0, countIf(error=0) from system.part_log where event_date >= yesterday() AND event_time >= now() - 600 AND database = currentDatabase() group by 1, 2, 3 order by 1, 2, 3;
"

$CLICKHOUSE_CLIENT -m -q "
    system start replicated sends rmt_master;
    system sync replica rmt_slave;

    system flush logs part_log;
    select 'after';
    select table, event_type, error>0, countIf(error=0) from system.part_log where event_date >= yesterday() AND event_time >= now() - 600 AND database = currentDatabase() group by 1, 2, 3 order by 1, 2, 3;

    drop table rmt_master;
    drop table rmt_slave;
"
