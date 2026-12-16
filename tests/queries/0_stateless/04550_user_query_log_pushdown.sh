#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

test_dir="${CLICKHOUSE_TMP}/04550_user_query_log_pushdown_${CLICKHOUSE_DATABASE}"
config="${test_dir}/config.xml"

rm -rf "${test_dir}"
mkdir -p "${test_dir}/data" "${test_dir}/tmp" "${test_dir}/user_files" "${test_dir}/format_schemas"

cat > "${config}" <<EOF
<clickhouse>
    <path>${test_dir}/data/</path>
    <tmp_path>${test_dir}/tmp/</tmp_path>
    <user_files_path>${test_dir}/user_files/</user_files_path>
    <format_schema_path>${test_dir}/format_schemas/</format_schema_path>
    <logger>
        <level>none</level>
        <console>false</console>
    </logger>
    <query_log>
        <database>system</database>
        <table>query_log</table>
        <engine>ENGINE = MergeTree PARTITION BY event_date ORDER BY event_time</engine>
        <enable_user_query_log>true</enable_user_query_log>
    </query_log>
</clickhouse>
EOF

${CLICKHOUSE_LOCAL} --config-file "${config}" --query "
    SELECT 4550 FORMAT Null;
    SYSTEM FLUSH LOGS query_log;

    SELECT 'correctness';

    -- Predicates on the partition and key columns compared with constants are pushed down into the internal query
    -- over the query log table; the one on \`user\` is applied by the outer filter. Together they return the correct rows.
    SELECT count() >= 1 FROM system.user_query_log
    WHERE event_date >= yesterday() AND query_start_time <= now() AND type = 'QueryFinish' AND user = currentUser();

    -- A predicate on a column that is not pushed down is still applied by the outer filter.
    SELECT count() >= 1 FROM system.user_query_log WHERE event_date >= yesterday() AND query LIKE '%4550%';

    -- The shape from the review: a point lookup with ORDER BY and LIMIT.
    SELECT count() FROM
    (
        SELECT query_id FROM system.user_query_log
        WHERE event_date >= yesterday() AND query_id = 'nonexistent'
        ORDER BY query_start_time DESC LIMIT 10
    );

    SELECT 'pushdown';

    -- The pushed-down predicate prunes all partitions of the backing table (it is partitioned by
    -- event_date here): the query reads no rows at all, while the unrestricted scan reads the whole
    -- retained log.
    SET log_comment = '04550_full';
    SELECT count() FROM system.user_query_log FORMAT Null;
    SET log_comment = '04550_pruned';
    SELECT count() FROM system.user_query_log WHERE event_date > today() + 1 FORMAT Null;

    -- The '>=' and '<=' operators (named 'greaterOrEquals' / 'lessOrEquals') must also be pushed down,
    -- so a bounded predicate that excludes every partition still reads no rows from the backing table.
    SET log_comment = '04550_pruned_ge';
    SELECT count() FROM system.user_query_log WHERE event_date >= yesterday() + 3 FORMAT Null;
    SET log_comment = '04550_pruned_le';
    SELECT count() FROM system.user_query_log WHERE event_date <= today() - 2 FORMAT Null;
    SET log_comment = '';
    SYSTEM FLUSH LOGS query_log;

    SELECT read_rows >= 1 FROM system.query_log
    WHERE type = 'QueryFinish' AND query_kind = 'Select' AND current_database = currentDatabase() AND log_comment = '04550_full';
    SELECT read_rows FROM system.query_log
    WHERE type = 'QueryFinish' AND query_kind = 'Select' AND current_database = currentDatabase() AND log_comment = '04550_pruned';
    SELECT read_rows FROM system.query_log
    WHERE type = 'QueryFinish' AND query_kind = 'Select' AND current_database = currentDatabase() AND log_comment = '04550_pruned_ge';
    SELECT read_rows FROM system.query_log
    WHERE type = 'QueryFinish' AND query_kind = 'Select' AND current_database = currentDatabase() AND log_comment = '04550_pruned_le';
"

# Another user's rows must not be observable through the read statistics: a pushed-down predicate evaluated on all
# users' rows (by the primary key, a skip index or PREWHERE) would read more for a value of another user's record than
# for a value nobody has. The sort key is a supported `query_log.order_by`; the skip indexes on `query_id` and
# `initial_query_id` are always there.
config_other="${test_dir}/config_other.xml"
cat > "${config_other}" <<EOF
<clickhouse>
    <path>${test_dir}/data/</path>
    <tmp_path>${test_dir}/tmp/</tmp_path>
    <user_files_path>${test_dir}/user_files/</user_files_path>
    <format_schema_path>${test_dir}/format_schemas/</format_schema_path>
    <logger>
        <level>none</level>
        <console>false</console>
    </logger>
    <query_log>
        <database>system</database>
        <table>query_log</table>
        <order_by>current_database, user, initial_user, event_date, event_time</order_by>
        <flush_interval_milliseconds>3600000</flush_interval_milliseconds>
        <enable_user_query_log>true</enable_user_query_log>
    </query_log>
</clickhouse>
EOF

${CLICKHOUSE_LOCAL} --config-file "${config_other}" --query "
    SELECT 1 FORMAT Null SETTINGS log_comment = '04550_own';
    SYSTEM FLUSH LOGS query_log;

    -- A record of a query of another user: the user filter of the internal query hides it.
    INSERT INTO system.query_log (type, event_date, event_time, event_time_microseconds, query_start_time, query_start_time_microseconds, query_id, initial_query_id, user, initial_user, is_initial_query, current_database, query) VALUES ('QueryFinish', today(), now(), now64(6), now(), now64(6), 'foreign04550', 'foreign04550', 'otheruser04550', 'otheruser04550', 1, 'otherdb04550', 'SELECT secret');
    OPTIMIZE TABLE system.query_log FINAL;

    SELECT 'other users';
    SELECT count() FROM system.query_log WHERE query_id = 'foreign04550' AND current_database = 'otherdb04550';
    SELECT count(), groupArray(query) FROM system.user_query_log WHERE query_id = 'foreign04550' OR user = 'otheruser04550' OR current_database = 'otherdb04550';

    -- The nonexistent user and database values sort after every value in the log, so no key range of a granule contains them.
    -- The '_' keeps the LIKE pattern from being rewritten to startsWith, which is never pushed down.
    SELECT count() FROM system.user_query_log WHERE query_id = 'foreign04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_real_query_id';
    SELECT count() FROM system.user_query_log WHERE query_id = 'fabricated04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_fake_query_id';
    SELECT count() FROM system.user_query_log WHERE initial_query_id = 'foreign04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_real_initial_query_id';
    SELECT count() FROM system.user_query_log WHERE initial_query_id = 'fabricated04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_fake_initial_query_id';
    SELECT count() FROM system.user_query_log WHERE user = 'otheruser04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_real_user';
    SELECT count() FROM system.user_query_log WHERE user = 'zzzuser04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_fake_user';
    SELECT count() FROM system.user_query_log WHERE initial_user = 'otheruser04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_real_initial_user';
    SELECT count() FROM system.user_query_log WHERE initial_user = 'zzzuser04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_fake_initial_user';
    SELECT count() FROM system.user_query_log WHERE current_database = 'otherdb04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_real_database';
    SELECT count() FROM system.user_query_log WHERE current_database = 'zzzdb04550' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_fake_database';
    SELECT count() FROM system.user_query_log WHERE current_database LIKE 'otherdb_%' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_real_databaselike';
    SELECT count() FROM system.user_query_log WHERE current_database LIKE 'zzzdb_%' FORMAT Null SETTINGS max_threads = 1, log_comment = '04550_fake_databaselike';

    -- The user's own lookup by id still works.
    WITH (SELECT query_id FROM system.user_query_log WHERE log_comment = '04550_own' AND type = 'QueryFinish') AS own_id
    SELECT count() FROM system.user_query_log WHERE query_id = own_id AND type = 'QueryFinish';

    SYSTEM FLUSH LOGS query_log;

    -- The lookups of an existing and of a nonexistent value read the same.
    SELECT lookup,
        countIf(side = 'real') = 1 AND countIf(side = 'fake') = 1,
        anyIf(read_rows, side = 'real') > 0,
        anyIf(read_rows, side = 'real') = anyIf(read_rows, side = 'fake'),
        anyIf(read_bytes, side = 'real') = anyIf(read_bytes, side = 'fake')
    FROM
    (
        SELECT splitByChar('_', log_comment)[2] AS side, arrayStringConcat(arraySlice(splitByChar('_', log_comment), 3), '_') AS lookup,
            read_rows, read_bytes
        FROM system.query_log
        WHERE type = 'QueryFinish' AND current_database = currentDatabase()
            AND (startsWith(log_comment, '04550_real_') OR startsWith(log_comment, '04550_fake_'))
    )
    GROUP BY lookup
    ORDER BY lookup;
"

rm -rf "${test_dir}"
