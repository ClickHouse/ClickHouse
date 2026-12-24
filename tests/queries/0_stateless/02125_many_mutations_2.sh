#!/usr/bin/env bash
# Tags: long, no-tsan, no-debug, no-asan, no-msan, no-ubsan, no-parallel, no-shared-merge-tree, no-replicated-database, no-object-storage, no-flaky-check
# no-shared-merge-tree -- this test is too slow
# no-flaky-check -- too slow with thread fuzzer

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# "max_parts_to_merge_at_once = 1" prevents merges to start in background before our own OPTIMIZE FINAL

$CLICKHOUSE_CLIENT -q "
drop table if exists many_mutations;
create table many_mutations (x UInt32, y UInt32) engine = MergeTree order by x settings number_of_mutations_to_delay = 0, number_of_mutations_to_throw = 0, max_parts_to_merge_at_once = 1, lock_acquire_timeout_for_background_operations=600;
insert into many_mutations select number, number + 1 from numbers(2000);
system stop merges many_mutations;
"

$CLICKHOUSE_CLIENT -q "select count() from many_mutations"

# 200 queries of 100 commands apply the same 20000 commands in one mutation, with 200 mutation entries instead of 20000.
# 20 concurrent ALTERs of 1000 DELETE commands each take longer than curl's 120 s timeout on the coverage build.
batches=()
for b in {0..9}; do
    batches+=("$(for i in $(seq $((b * 100 + 1)) $((b * 100 + 100))); do echo "delete where y = ${i} * 2"; done | paste -sd, -)")
done

job()
{
   for commands in "${batches[@]}"; do
     $CLICKHOUSE_CURL -sS $CLICKHOUSE_URL -d "alter table many_mutations $commands settings mutations_sync = 0"
   done
}

job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &
job &

wait

# truncate before drop, avoid removing all the mutations (it's slow) in DatabaseCatalog's thread (may affect other tests)
$CLICKHOUSE_CLIENT -q "
select count() from system.mutations where database = currentDatabase() and table = 'many_mutations' and not is_done;
system start merges many_mutations;
optimize table many_mutations final SETTINGS optimize_throw_if_noop = 1;
alter table many_mutations update y = y + 1 where 1 settings mutations_sync=2;
system flush logs part_log;
select count() from system.mutations where database = currentDatabase() and table = 'many_mutations' and not is_done;
select count() from many_mutations;
select * from system.part_log where event_date >= yesterday() AND event_time >= now() - 600 AND database = currentDatabase() and table == 'many_mutations' and peak_memory_usage > 1e9;
truncate table many_mutations;
drop table many_mutations;
"
