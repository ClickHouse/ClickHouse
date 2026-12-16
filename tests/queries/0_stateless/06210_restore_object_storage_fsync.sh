#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE onto an S3 disk with fsync_after_insert = 1 must fsync the local metadata file of every
# restored part file, while keeping the native S3 copy. Each pair of tables differs only in that setting.
# On the local disk RESTORE fsyncs every copied file and copies no part data natively, so the local pair
# gives the number of files to sync and the S3 copies that are not part data (table metadata).
# Full part storage is pinned so that every part file has its own metadata file, and the empty array
# column gives the part files of size 0.

query=""
for table in s3_on:s3_disk:1 s3_off:s3_disk:0 local_on:default:1 local_off:default:0; do
    IFS=: read -r name disk fsync <<< "$table"
    query+="
    create table $name (id UInt64, v String, a Array(String)) engine = MergeTree order by id
    settings disk = '$disk', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
        min_bytes_for_full_part_storage_on_object_storage = 0, fsync_after_insert = $fsync;
    insert into $name select number, toString(number), [] from numbers(2000) settings async_insert = 0;
    backup table $name to S3(s3_conn, 'backups/$CLICKHOUSE_DATABASE/restore_fsync_$name');
    drop table $name sync;
    restore table $name from S3(s3_conn, 'backups/$CLICKHOUSE_DATABASE/restore_fsync_$name')
    settings allow_s3_native_copy = 1, log_comment = 'restore-$name';"
done
$CLICKHOUSE_CLIENT --format Null -m -q "$query"

$CLICKHOUSE_CLIENT -m -q "
    system flush logs query_log;
    with
        (select sum(files) from system.parts where database = currentDatabase() and table = 's3_on' and active) as s3_files,
        (select sum(files) from system.parts where database = currentDatabase() and table = 'local_on' and active) as local_files,
        toInt64(sumIf(ProfileEvents['FileSync'], log_comment = 'restore-s3_on'))
            - toInt64(sumIf(ProfileEvents['FileSync'], log_comment = 'restore-s3_off')) as s3_syncs,
        toInt64(sumIf(ProfileEvents['FileSync'], log_comment = 'restore-local_on'))
            - toInt64(sumIf(ProfileEvents['FileSync'], log_comment = 'restore-local_off')) as local_syncs,
        toInt64(sumIf(ProfileEvents['S3CopyObject'], log_comment = 'restore-s3_on')) as s3_on_copies
    select
        countIf(log_comment = 'restore-s3_on') = 1 and countIf(log_comment = 'restore-s3_off') = 1
            and countIf(log_comment = 'restore-local_on') = 1 and countIf(log_comment = 'restore-local_off') = 1,
        s3_syncs >= local_syncs,
        local_syncs >= local_files and s3_files = local_files and s3_files > 1,
        s3_on_copies - toInt64(sumIf(ProfileEvents['S3CopyObject'], log_comment = 'restore-local_on')) > 0
            and s3_on_copies >= toInt64(sumIf(ProfileEvents['S3CopyObject'], log_comment = 'restore-s3_off'))
    from system.query_log
    where type = 'QueryFinish' and event_date >= yesterday() and event_time >= now() - 600
        and current_database = currentDatabase() and is_initial_query
        and log_comment in ('restore-s3_on', 'restore-s3_off', 'restore-local_on', 'restore-local_off');
    select 'local_off', count(), sum(id), sum(length(a)) from local_off;
    select 'local_on', count(), sum(id), sum(length(a)) from local_on;
    select 's3_off', count(), sum(id), sum(length(a)) from s3_off;
    select 's3_on', count(), sum(id), sum(length(a)) from s3_on;
    select distinct table, disk_name, part_type, part_storage_type from system.parts
    where database = currentDatabase() and table in ('s3_on', 's3_off', 'local_on', 'local_off') and active
    order by table;
"
