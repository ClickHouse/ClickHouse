import random
from typing import Optional
from tests.integration.helpers.client import Client
from tests.integration.helpers.cluster import ClickHouseCluster, ClickHouseInstance

# The server-side AST fuzzer learns from every query it fuzzes: it would plant the health check markers in fuzzed
# queries, and its fuzzed RENAME, INSERT and ALTER copies would change the tables between the two hashes
NO_AST_FUZZER = {"ast_fuzzer_runs": 0}


class ClickHouseTable:
    FINAL_SUPPORTED_ENGINES = [
        "ReplacingMergeTree",
        "CoalescingMergeTree",
        "SummingMergeTree",
        "AggregatingMergeTree",
        "CollapsingMergeTree",
        "VersionedCollapsingMergeTree",
        "GraphiteMergeTree",
        "Buffer",
        "Distributed",
    ]

    def __init__(
        self, _node_name: str, _schema_name: str, _table_name: str, _table_engine: str
    ):
        self.node_name = _node_name
        self.schema_name = _schema_name
        self.table_name = _table_name
        self.table_engine = _table_engine
        self.first_hash = None
        self.mutation_ids = set()
        self.write_marker = 0

    def set_first_hash(self, _first_hash: Optional[str]):
        self.first_hash = _first_hash

    def get_mutations(self, client: Client, rename=None) -> tuple[set[str], int]:
        """Mutation ids of the table and how many of them are unfinished"""
        res = client.query(
            f"SELECT mutation_id, is_done FROM system.mutations WHERE database = '{self.schema_name}' AND table = '{rename if rename is not None else self.table_name}';",
            settings=NO_AST_FUZZER,
        )
        rows = [line.split("\t") for line in res.split("\n") if line]
        return {r[0] for r in rows}, sum(1 for r in rows if r[1] == "0")

    def get_write_marker(self, client: Client, rename=None) -> int:
        """Grows with every insert: the highest block number of a MergeTree table (merges keep it), the rows of a Log one"""
        table = rename if rename is not None else self.table_name
        if "MergeTree" in self.table_engine:
            query = f"SELECT max(max_block_number) FROM system.parts WHERE database = '{self.schema_name}' AND table = '{table}' AND active"
        else:
            query = f"SELECT total_rows FROM system.tables WHERE database = '{self.schema_name}' AND name = '{table}'"
        res = client.query(query, settings=NO_AST_FUZZER).strip()
        return int(res) if res.isdigit() else 0

    def get_sql_escaped_full_name(self, rename=None) -> str:
        return f"`{self.schema_name}`.`{rename if rename is not None else self.table_name}`"

    def is_shared_or_replicated_merge_tree(self):
        return self.table_engine.startswith("Shared") or self.table_engine.startswith(
            "Replicated"
        )

    def get_hash_query(self, rename=None):
        return f"SELECT cityHash64(groupArray(sipHash128(*))) FROM (SELECT * FROM {self.get_sql_escaped_full_name(rename)}{' FINAL' if self.supports_final() else ''} ORDER BY ALL);"

    def supports_final(self) -> bool:
        to_check: str = self.table_engine
        if to_check.startswith("Shared"):
            to_check = to_check[6:]
        elif to_check.startswith("Replicated"):
            to_check = to_check[10:]
        return to_check in ClickHouseTable.FINAL_SUPPORTED_ENGINES


class ElOraculoDeTablas:
    """Translates to `The Oracle of Tables`. Just keeping the naming convention"""

    def __init__(self):
        self.table_counter = 0

    def increment_counter(self):
        self.table_counter += 1

    def get_current_table_name(self) -> str:
        return f"mytest{self.table_counter}"

    def collect_table_hash_before_shutdown(
        self, cluster: ClickHouseCluster, logger, next_node: ClickHouseInstance
    ) -> Optional[ClickHouseTable]:
        next_node_name: str = next_node.name
        next_tbl: Optional[ClickHouseTable] = None
        client = Client(
            host=next_node.ip_address, port=9000, command=cluster.client_bin_path
        )

        try:
            # Local engines only, without TTL; Summing/Aggregating FINAL depends on the part layout, and Collapsing
            # FINAL on the merge order of arbitrary signs. RENAME is local, so replicas outside a Replicated database
            # keep getting inserts under the old name, and materialized views keep writing into their targets and
            # inner tables. A merge recompresses lossy codecs, which may change the values.
            tables_str = client.query("""
                SELECT database, name, engine
                FROM system.tables
                WHERE database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
                AND NOT is_temporary
                AND match(engine, '^(Shared|Replicated)?(|Replacing|Coalescing)MergeTree$|^(Log|TinyLog|StripeLog)$')
                AND position(create_table_query, ' TTL ') = 0
                AND NOT match(create_table_query, '[^A-Za-z0-9_](SZ3|Quantized)[^A-Za-z0-9_]')
                AND (NOT startsWith(engine, 'Replicated') OR database IN (SELECT name FROM system.databases WHERE engine = 'Replicated'))
                AND NOT startsWith(name, '.inner')
                AND NOT arrayExists(q -> position(q, name) > 0, (SELECT groupArray(create_table_query) FROM system.tables
                    WHERE engine = 'MaterializedView' AND position(create_table_query, ' TO ') > 0));
                """,
                settings=NO_AST_FUZZER,
            )
            if not isinstance(tables_str, str) or tables_str == "":
                logger.warn(f"No tables found to fetch on node {next_node.name}")
                return None

            fetched_tables: list[tuple[str, ...]] = [
                tuple(line.split("\t")) for line in tables_str.split("\n") if line
            ]
            random_table: tuple[str, ...] = random.choice(fetched_tables)
            next_tbl = ClickHouseTable(
                next_node_name, random_table[0], random_table[1], random_table[2]
            )

            # Rename table, so the client generator, won't update it
            self.increment_counter()
            client.query(
                f"RENAME TABLE {next_tbl.get_sql_escaped_full_name()} TO {next_tbl.get_sql_escaped_full_name(self.get_current_table_name())};",
                settings=NO_AST_FUZZER,
            )
        except Exception as ex:
            logger.warn(
                f"Error occurred while picking a table for hashing before restarting server: {ex}"
            )
            return None
        # Table was renamed, so it has to be renamed back later
        try:
            # Make sure all replicas are in sync
            if next_tbl.is_shared_or_replicated_merge_tree():
                client.query(
                    f"SYSTEM SYNC REPLICA {next_tbl.get_sql_escaped_full_name(self.get_current_table_name())};",
                    settings=NO_AST_FUZZER,
                )
            # A mutation finishing between the two hashes changes the data, and RENAME keeps the queued ones.
            # A mutation or insert submitted before the RENAME may still land later, the second hash checks for it.
            next_tbl.mutation_ids, unfinished = next_tbl.get_mutations(
                client, self.get_current_table_name()
            )
            next_tbl.write_marker = next_tbl.get_write_marker(
                client, self.get_current_table_name()
            )
            if unfinished > 0:
                logger.info(
                    f"Skipping hash of table {next_tbl.get_sql_escaped_full_name()}: {unfinished} unfinished mutation(s)"
                )
                return next_tbl
            # Fetch table data and hash it
            logger.info(
                f"Collecting table {next_tbl.get_sql_escaped_full_name()} hash from node {next_node.name} before shutdown"
            )
            next_hash = client.query(
                next_tbl.get_hash_query(self.get_current_table_name()),
                settings=NO_AST_FUZZER,
            )
            if isinstance(next_hash, str) and next_hash != "":
                next_tbl.set_first_hash(next_hash)
        except Exception as ex:
            logger.warn(
                f"Error occurred while processing hash for a table before restarting server: {ex}"
            )
        return next_tbl

    def collect_table_hash_after_shutdown(
        self, cluster: ClickHouseCluster, logger, next_tbl: Optional[ClickHouseTable]
    ):
        if next_tbl is not None:
            next_hash = None
            next_node: ClickHouseInstance = cluster.instances[next_tbl.node_name]
            client = Client(
                host=next_node.ip_address, port=9000, command=cluster.client_bin_path
            )

            if next_tbl.first_hash is not None:
                logger.info(
                    f"Collecting table {next_tbl.get_sql_escaped_full_name()} hash from node {next_node.name} after shutdown"
                )
                try:
                    # Fetch table data and hash it
                    second_hash = client.query(
                        next_tbl.get_hash_query(self.get_current_table_name()),
                        settings=NO_AST_FUZZER,
                    )
                    new_mutations = (
                        next_tbl.get_mutations(client, self.get_current_table_name())[
                            0
                        ]
                        - next_tbl.mutation_ids
                    )
                    write_marker = next_tbl.get_write_marker(
                        client, self.get_current_table_name()
                    )
                    if new_mutations:
                        logger.info(
                            f"Skipping hash comparison of table {next_tbl.get_sql_escaped_full_name()}: mutation(s) {', '.join(sorted(new_mutations))} registered after the first hash"
                        )
                    elif write_marker > next_tbl.write_marker:
                        logger.info(
                            f"Skipping hash comparison of table {next_tbl.get_sql_escaped_full_name()}: an insert landed after the first hash"
                        )
                    else:
                        next_hash = second_hash
                except Exception as ex:
                    logger.warn(
                        f"Error occurred while hashing a table after restarting server: {ex}"
                    )
            try:
                # Rename back
                client.query(
                    f"RENAME TABLE {next_tbl.get_sql_escaped_full_name(self.get_current_table_name())} TO {next_tbl.get_sql_escaped_full_name()};",
                    settings=NO_AST_FUZZER,
                )
            except Exception as ex:
                logger.warn(f"Error while renaming table after restarting server: {ex}")

            if isinstance(next_hash, str) and next_hash != next_tbl.first_hash:
                message: str = (
                    f"Hash mismatch for table {next_tbl.get_sql_escaped_full_name()}"
                )
                logger.warn(message)
                raise ValueError(message)

    # A replica with `always_fetch_merged_part` never merges and fails each assigned merge with `NO_REPLICA_HAS_PART` until another
    # replica has the merged part, forever when it is the only one. Only the last clause, `SETTINGS`, sets it; the last assignment wins.
    # Quoted strings and names are removed first, since their text can look like that clause or an assignment
    ALWAYS_FETCH_MERGED_PART_ON = (
        r"arrayElement(extractAll(extract(replaceRegexpAll(engine_full, '\'(?:[^\'\\\\]|\\\\.)*\'|`(?:[^`\\\\]|\\\\.)*`', ''), "
        "'.* SETTINGS (.*)'), '(?:^|, )(always_fetch_merged_part = [^ ,]+)'), -1) "
        "IN ('always_fetch_merged_part = 1', 'always_fetch_merged_part = true')"
    )
    ALWAYS_FETCH_MERGED_PART_TABLE = f"(database, table) IN (SELECT database, name FROM system.tables WHERE {ALWAYS_FETCH_MERGED_PART_ON})"
    # `part_log` keeps the name a table had at the time of the event, so a table with a UUID is matched by it, which `RENAME` and
    # `EXCHANGE` keep
    ALWAYS_FETCH_MERGED_PART_LOGGED_TABLE = (
        f"if(empty(table_uuid), {ALWAYS_FETCH_MERGED_PART_TABLE}, "
        f"table_uuid IN (SELECT uuid FROM system.tables WHERE {ALWAYS_FETCH_MERGED_PART_ON}))"
    )
    # Errors caused by the data, not the server, e.g. a mutation stuck on `MODIFY COLUMN` to a non-Nullable type
    # over NULLs retries forever. `CANNOT_PARSE_*`, `CANNOT_CONVERT_TYPE`, out of range, `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN`,
    # `CANNOT_READ_ARRAY_FROM_TEXT` (`MODIFY COLUMN` from `String` to `Array`), `NO_COMMON_TYPE`,
    # which a comparison of a number with a non-constant `String` throws only when it runs, and `ILLEGAL_DIVISION`:
    # an index not built on insert (`materialize_skip_indexes_on_insert`, `exclude_materialize_skip_indexes_on_insert`)
    # is built by the merges, which fail on every retry when its expression divides by a value of the part,
    # e.g. `modulo(365, c1)` over a row with `c1 = 0`, and `TABLE_SIZE_LIMIT_EXCEEDED`: while a table is over a
    # `max_table_size_*` limit, it refuses every merge or mutation whose new part is larger than the parts it replaces.
    # A function in such an expression fails the same way on a value of the part: `CANNOT_COMPILE_REGEXP` (a non-constant pattern),
    # `UNKNOWN_ELEMENT_OF_ENUM` (`MODIFY COLUMN` to an `Enum` without the value) and `throwIf`
    DATA_CONVERSION_ERRORS = "(6, 25, 26, 27, 38, 41, 70, 72, 130, 153, 321, 349, 376, 386, 395, 407, 427, 441, 467, 675, 676, 691, 1016)"
    # `TYPE_MISMATCH` thrown by a cast to `JSON`, `Array`, `Map`, `Tuple` or `QBit`, in any function: a value in a `Variant` or `Dynamic`
    # column has a type that cannot be cast to it. Other functions throw it for a mutation that should have been refused, e.g. `equals`
    # of a `Nullable(Int8)` column and `'2024-01-01'`
    CAST_TYPE_MISMATCH = (
        "'^Code: 53[.] DB::Exception: "
        "(CAST AS|Unsupported types to CAST AS|Cast to .+ can be performed only from) .*while executing.*FUNCTION'"
    )
    # A dictionary is loaded only when something reads it, so a mutation is accepted with one that cannot be loaded, and fails on every
    # retry with the error of its source, which can have any code. Its stack trace shows the load, the one of a wrong call does not
    DICTIONARY_LOAD = "'LoadingDispatcher|Dictionary(Factory|Source)'"
    # Data errors only when a function throws them, because reading a truncated or corrupted part throws them too:
    # `ATTEMPT_TO_READ_AFTER_EOF` (`MODIFY COLUMN` from `String` to a number over ''), `ARGUMENT_OUT_OF_BOUND` (`range`, a seek),
    # `INCORRECT_DATA` (to `JSON`, `base64Decode`), `TOO_LARGE_ARRAY_SIZE` (`arrayResize`, array offsets),
    # `TOO_LARGE_STRING_SIZE` (`repeat`, `MODIFY COLUMN` to a shorter `FixedString`, string sizes)
    # and `SIZES_OF_ARRAYS_DONT_MATCH` (`arrayMap`, `arrayZip`, `Nested` offsets).
    # Also `ILLEGAL_TYPE_OF_ARGUMENT`: a value in a `Variant` or `Dynamic` column has a type that the function does not take
    DATA_FUNCTION_ERRORS = "(32, 43, 69, 117, 128, 131, 190)"
    # A codec in `TTL ... RECOMPRESS` or `default_compression_codec`, or on a `Dynamic` or `JSON` column, meets the data types only when a part
    # is written. `allow_suspicious_codecs` accepts one that does not fit them, or `SZ3` after another codec in a chain, and then the merges
    # and mutations fail on every retry
    CODEC_TYPE_MISMATCH = (
        "'^Code: (36|270|431)[.] DB::Exception: ("
        "Codec [^ ]+ (is not applicable for|is only applicable for|cannot be applied to column|is lossy and can only be applied to) |"
        "The SZ3 codec compresses whole [0-9]+-byte floating-point values|"
        "T64 codec (is not supported for specified type|doesn.t support compression without information about column type)|"
        "Cannot compress with ALP codec, data size [0-9]+ is not aligned to)'"
    )
    # The same errors in a replicated mutation or merge, which records them in its queue entry too. The code is only in the text.
    # `FAULT_INJECTED` (710) comes from the fail points BuzzHouse enables, and `MEMORY_LIMIT_EXCEEDED` (241) with
    # `fault injected` from `memory_tracker_fault_probability`, which the task retries
    UNEXPECTED_QUEUE_ERROR = (
        "last_exception != '' AND NOT startsWith(last_exception, 'Code: 710.') AND "
        "NOT (startsWith(last_exception, 'Code: 241.') AND last_exception LIKE '%fault injected%') AND NOT (type IN ('MUTATE_PART', 'MERGE_PARTS') AND "
        f"toUInt32OrZero(extract(last_exception, '^Code: ([0-9]+)[.]')) IN {DATA_CONVERSION_ERRORS})"
        " AND NOT (type IN ('MUTATE_PART', 'MERGE_PARTS') AND "
        f"toUInt32OrZero(extract(last_exception, '^Code: ([0-9]+)[.]')) IN {DATA_FUNCTION_ERRORS} AND "
        "last_exception LIKE '%while executing%FUNCTION%')"
        f" AND NOT match(last_exception, {CAST_TYPE_MISMATCH})"
        f" AND NOT match(last_exception, {DICTIONARY_LOAD})"
        # A replicated CLEANUP merge assigned while `allow_experimental_replacing_merge_with_cleanup` was on
        # fails on every retry once the setting is turned off, which BuzzHouse does with `ALTER ... MODIFY SETTING`
        " AND NOT (startsWith(last_exception, 'Code: 344.') AND last_exception LIKE '%merges with CLEANUP are not allowed%')"
        # A Keeper interruption fails the tasks until the session is back, and a replica that never reconnects fails check 6.
        # `fault_probability_before_part_commit` and `fault_probability_after_part_commit` inject one into each part commit
        " AND NOT (startsWith(last_exception, 'Code: 999.') AND "
        "match(last_exception, 'Coordination error: (Connection loss|Session expired|Operation timeout)|Fault injected [(](before|after) part commit[)]'))"
        f" AND NOT (type = 'MERGE_PARTS' AND startsWith(last_exception, 'Code: 234.') AND {ALWAYS_FETCH_MERGED_PART_TABLE})"
        f" AND NOT match(last_exception, {CODEC_TYPE_MISMATCH})"
        # Temporary data only in a filesystem cache fails the tasks while the cache has no space for the temporary file
        " AND NOT (startsWith(last_exception, 'Code: 243.') AND last_exception LIKE '%Failed to reserve % bytes for temporary file: reason cannot evict enough space %')"
    )
    # Temporary data only in the distributed cache fails merges while no cache server is registered, e.g. after a restart,
    # and temporary data only in a filesystem cache (`temporary_data_in_cache` without `tmp_policy`) fails them while the cache
    # has no space for the temporary file.
    # A merge or mutation cancelled by `SYSTEM STOP MERGES`, `KILL MUTATION`, `TRUNCATE` or a partition operation is retried, not failed
    UNEXPECTED_PART_ERROR = (
        f"exception != '' AND error NOT IN (236, 710) AND error NOT IN {DATA_CONVERSION_ERRORS} "
        f"AND NOT (error IN {DATA_FUNCTION_ERRORS} AND exception LIKE '%while executing%FUNCTION%') "
        f"AND NOT match(exception, {CAST_TYPE_MISMATCH}) "
        f"AND NOT match(exception, {DICTIONARY_LOAD}) "
        "AND NOT (error = 241 AND exception LIKE '%fault injected%') "
        # A merge or mutation that fetches its result logs the Keeper faults injected into its part commit
        "AND NOT (error = 999 AND match(exception, 'Fault injected [(](before|after) part commit[)]')) "
        "AND NOT (error = 900 AND exception LIKE '%no server is available%') "
        "AND NOT (error = 243 AND exception LIKE '%Failed to reserve % bytes for temporary file: reason cannot evict enough space %') "
        f"AND NOT (error = 234 AND event_type = 'MergeParts' AND {ALWAYS_FETCH_MERGED_PART_LOGGED_TABLE}) "
        f"AND NOT match(exception, {CODEC_TYPE_MISMATCH}) "
        "AND NOT (error = 344 AND exception LIKE '%merges with CLEANUP are not allowed%')"
    )
    # `SYSTEM RESTORE DATABASE REPLICA` on a healthy database with tables fails on its replica's `digest` node, which is expected.
    # So does the refresh of a view without APPEND into a replicated table whose Keeper path has no `{uuid}`: it creates a copy
    # of the target at the same path. In a `Replicated` database, the `CREATE OR REPLACE TABLE` of the copy logs the error too.
    # `SYSTEM WAIT VIEW` repeats that error as `REFRESH_FAILED`.
    # So does a `RESTORE` that creates a replicated database or table at the Keeper path stored in its backup while the
    # original still holds it, e.g. after a `RENAME`. In a `Replicated` database, the internal `CREATE` logs the error first, without
    # the `RESTORE` context, so it is matched by the query id, which it shares with the `RESTORE`.
    # So does an `ATTACH TABLE` after a Keeper interruption: Keeper keeps the `is_active` node of the old session until it times out.
    # `SYSTEM RESTART REPLICA` retries this, and only its final failure counts, since that leaves the table detached
    EXPECTED_REPLICA_ALREADY_EXISTS = (
        "msg NOT ILIKE '%/digest%already exists and contains unexpected value%' "
        "AND NOT (msg ILIKE '%Replica /%/replicas/% already exists.%' AND ("
        "(msg ILIKE '%(comment: refresh of %' AND (message ILIKE '%(in query: (create target table))%' "
        "OR message ILIKE '%(in query: %CREATE OR REPLACE TABLE %')) "
        "OR (msg ILIKE '%Refresh failed%' AND position(msg, '(REFRESH_FAILED)') > 0))) "
        "AND NOT (msg ILIKE '%already exists%: While creating database %' OR msg ILIKE '%already exists: While creating table %') "
        "AND NOT (message ILIKE '%(in query: /* ddl_entry=%' AND query_id IN (SELECT query_id FROM system.text_log "
        "WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' "
        "AND splitByString('(in query: ', message)[1] ILIKE '%already exists: While creating table %')) "
        "AND NOT (msg ILIKE '%There already is an active replica with this replica path %' "
        "AND message NOT ILIKE '%(in query: %SYSTEM RESTART REPLICA%')"
    )

    HEALTH_CHECKS = [
        "broken detached part(s)",
        "broken replica(s)",
        "broken data part(s)",
        "shared catalog replica(s) needing recovery",
        "shared catalog drop/detach error(s)",
        "replica(s) readonly for over 3 minutes",
        "part(s) with excessive errors",
        "replica(s) with REPLICA_ALREADY_EXISTS errors",
        "replication queue exception(s)",
        "LOGICAL_ERROR(s) in text_log",
        "CORRUPTED_DATA(s) in text_log",
        "CHECKSUM_DOESNT_MATCH error(s) in text_log",
        "merge(s) or mutation(s) not byte-identical to another replica in text_log",
        "stuck replication queue task(s) (>5 retries)",
    ]

    DETAIL_QUERIES = [
        "SELECT database, table, name FROM system.detached_parts WHERE startsWith(name, 'broken') LIMIT 3;",
        "SELECT database, table, lost_part_count FROM system.replicas WHERE lost_part_count > 0 LIMIT 3;",
        "SELECT message FROM system.text_log WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND position(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], concat('POTENTIALLY', '_BROKEN', '_DATA', '_PART')) > 0 ORDER BY event_time DESC LIMIT 3;",
        "",
        "",
        # A table stuck shutting down is readonly without any error recorded
        "SELECT database, table, readonly_duration, multiIf(is_session_expired, 'Keeper session expired', "
        "zookeeper_exception != '', zookeeper_exception, last_queue_update_exception != '', last_queue_update_exception, "
        "'no error recorded, the table may be stuck shutting down') FROM system.replicas "
        "WHERE readonly_start_time < now() - toIntervalSecond(180) LIMIT 3;",
        f"SELECT database, table, part_name, exception FROM system.part_log WHERE {UNEXPECTED_PART_ERROR} AND event_time > (now() - toIntervalSecond(60)) ORDER BY event_time DESC LIMIT 3;",
        f"SELECT message FROM (SELECT splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1] AS msg, message, event_time, query_id FROM system.text_log WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information') WHERE position(msg, concat('REPLICA', '_ALREADY', '_EXISTS')) > 0 AND {EXPECTED_REPLICA_ALREADY_EXISTS} ORDER BY event_time DESC LIMIT 3;",
        f"SELECT database, table, last_exception FROM system.replication_queue WHERE {UNEXPECTED_QUEUE_ERROR} LIMIT 3;",
        "SELECT message FROM system.text_log WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND multiSearchAny(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], [concat('LOGICAL', '_ERROR'), concat('Logical', ' error'), concat('malicious replica', ' or logical error'), concat('Unexpected logical error', ' while adding block')]) ORDER BY event_time DESC LIMIT 3;",
        "SELECT message FROM system.text_log WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND multiSearchAny(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], [concat('CORRUPTED', '_DATA'), concat('Most likely', ' corrupted data')]) ORDER BY event_time DESC LIMIT 3;",
        "SELECT message FROM system.text_log WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND position(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], concat('CHECKSUM', '_DOESNT', '_MATCH')) > 0 ORDER BY event_time DESC LIMIT 3;",
        "SELECT message FROM system.text_log WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND multiSearchAny(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], [concat('Data after merge', ' is not byte-identical'), concat('Data after mutation', ' is not byte-identical')]) ORDER BY event_time DESC LIMIT 3;",
        f"SELECT database, table, type, last_exception, num_tries FROM system.replication_queue WHERE {UNEXPECTED_QUEUE_ERROR} AND num_tries > 5 ORDER BY num_tries DESC LIMIT 3;",
    ]

    def run_health_check(
        self, cluster: ClickHouseCluster, servers: list[ClickHouseInstance], logger
    ):
        for next_node in servers:
            logger.info(f"Collecting monitoring information for node {next_node.name}")
            client = Client(
                host=next_node.ip_address, port=9000, command=cluster.client_bin_path
            )
            info_str = ""
            try:
                info_str = client.query(f"""
                    SELECT x FROM (
                    (SELECT count() x, 1 y FROM system.detached_parts WHERE startsWith("name", 'broken'))
                     UNION ALL
                    (SELECT ifNull(sum(lost_part_count), 0), 2 y FROM system.replicas)
                     UNION ALL
                    -- One pass over text_log for all pattern-based checks (3, 8, 10, 11, 12, 13).
                    -- Check 8 reads text_log a second time, to find the query ids of `RESTORE`
                    (SELECT t.1 x, t.2 y FROM (
                     SELECT arrayJoin(arrayZip(
                       -- The code names only: words such as "logical error" also appear in ProfileEvent descriptions and other messages
                       [countIf(position(msg, concat('POTENTIALLY','_BROKEN','_DATA','_PART')) > 0),
                        countIf(position(msg, concat('REPLICA','_ALREADY','_EXISTS')) > 0 AND {self.EXPECTED_REPLICA_ALREADY_EXISTS}),
                        -- Also the server's own words for a bug under another code or none: "logical error" with a capital L (the descriptions
                        -- have it in lowercase), `INSECURE_PATH` in a part fetch between our replicas and `UNEXPECTED_ZOOKEEPER_ERROR` in an insert commit
                        countIf(multiSearchAny(msg, [concat('LOGICAL','_ERROR'), concat('Logical',' error'),
                                                     concat('malicious replica',' or logical error'), concat('Unexpected logical error',' while adding block')])),
                        -- A corrupted compressed block header is reported as `TOO_LARGE_SIZE_COMPRESSED`, but so is a block too large to write,
                        -- which is not corruption, so match the text of the former
                        countIf(multiSearchAny(msg, [concat('CORRUPTED','_DATA'), concat('Most likely',' corrupted data')])),
                        countIf(position(msg, concat('CHECKSUM','_DOESNT','_MATCH')) > 0),
                        -- A merge or mutation result that differs from another replica. Its code is `CHECKSUM_DOESNT_MATCH`, or, when Keeper has the full
                        -- checksums of an old server, `BAD_SIZE_OF_FILE_IN_DATA_PART`, `NO_FILE_IN_DATA_PART` or `UNEXPECTED_FILE_IN_DATA_PART`.
                        -- The descriptions of the ProfileEvents have the same words, but with "data" in lowercase
                        countIf(multiSearchAny(msg, [concat('Data after merge',' is not byte-identical'),
                                                     concat('Data after mutation',' is not byte-identical')]))],
                       [toUInt64(3), toUInt64(8), toUInt64(10), toUInt64(11), toUInt64(12), toUInt64(13)]
                     )) AS t
                     -- Match the server's own words: it echoes the statement at Debug/Trace and quotes it after `(in query:`
                     FROM (SELECT splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1] AS msg, message, query_id
                           FROM system.text_log
                           WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information')) tlog)
                     UNION ALL
                    (SELECT count() x, 4 y FROM clusterAllReplicas(default, system.clusters)
                     WHERE is_shared_catalog_cluster = true AND is_local = true AND recovery_time > 10000)
                     UNION ALL
                    -- Aggregated like every other check: unaggregated it emits one row per replica and shifts all later checks
                    (SELECT greatest(sum(value), 0)::UInt64 x, 5 y FROM clusterAllReplicas(default, system.metrics) WHERE "name" = 'SharedCatalogDropDetachLocalTablesErrors')
                     UNION ALL
                    -- Replicas are readonly during a Keeper outage and retry reconnecting at least every 10 seconds
                    (SELECT count() x, 6 y FROM clusterAllReplicas(default, system.replicas) WHERE readonly_start_time < now() - toIntervalSecond(180))
                     UNION ALL
                    (SELECT count() x, 7 y FROM (SELECT part_name FROM clusterAllReplicas(default, system.part_log)
                     WHERE {self.UNEXPECTED_PART_ERROR} AND event_time > (now() - toIntervalSecond(60))
                     GROUP BY part_name HAVING count() > 10) tx)
                     UNION ALL
                    (SELECT count() x, 9 y FROM system.replication_queue WHERE {self.UNEXPECTED_QUEUE_ERROR})
                     UNION ALL
                    (SELECT count() x, 14 y FROM system.replication_queue
                     WHERE {self.UNEXPECTED_QUEUE_ERROR} AND num_tries > 5)
                    ) tx ORDER BY y SETTINGS use_query_condition_cache = 0, use_query_cache = 0;
                    """,
                    settings=NO_AST_FUZZER,
                )
            except Exception as ex:
                logger.warn(
                    f"Error occurred while fetching monitoring information for node {next_node.name}: {ex}"
                )
                continue
            if not isinstance(info_str, str) or info_str == "":
                logger.warn(
                    f"No monitoring information found for node {next_node.name}"
                )
                continue

            fetched_info: list[int] = [
                int(line) for line in info_str.split("\n") if line
            ]
            for idx, check_name in enumerate(ElOraculoDeTablas.HEALTH_CHECKS):
                if fetched_info[idx] != 0:
                    details = ""
                    detail_query = ElOraculoDeTablas.DETAIL_QUERIES[idx]
                    if detail_query:
                        try:
                            detail_str = client.query(
                                detail_query, settings=NO_AST_FUZZER
                            )
                            if isinstance(detail_str, str) and detail_str:
                                details = "\nDetails:\n  " + detail_str.replace(
                                    "\n", "\n  "
                                )
                        except Exception as ex:
                            logger.warn(
                                f"Failed to fetch details for '{check_name}': {ex}"
                            )
                    message: str = (
                        f"Health check '{check_name}' failed on node {next_node.name}: {fetched_info[idx]} issues found{details}"
                    )
                    logger.warn(message)
                    raise ValueError(message)
            if random.randint(1, 8) == 1:
                self._check_all_tables(client, next_node, logger)

    # A part that fails `CHECK` with one of these is damaged; other failures can be outages of a remote disk.
    # `ReplicatedMergeTree` reports only `looks broken`, and detaches the part as `broken` too.
    # A truncated file reports `CANNOT_READ_ALL_DATA`, `ATTEMPT_TO_READ_AFTER_EOF` or, for `columns.txt`,
    # `CANNOT_PARSE_INPUT_ASSERTION_FAILED`. The CI profile caps `max_execution_time` at 10 seconds
    CHECK_CORRUPTION_ERRORS = (
        "CHECKSUM_DOESNT_MATCH",
        "CANNOT_READ_ALL_DATA",
        "ATTEMPT_TO_READ_AFTER_EOF",
        "CANNOT_PARSE_INPUT_ASSERTION_FAILED",
        "CORRUPTED_DATA",
        "BAD_SIZE_OF_FILE_IN_DATA_PART",
        "NO_FILE_IN_DATA_PART",
        "UNEXPECTED_FILE_IN_DATA_PART",
        "UNKNOWN_PART_TYPE",
        "BROKEN_PROJECTION",
        "CANNOT_DECOMPRESS",
        "TOO_LARGE_SIZE_COMPRESSED",
        "UNKNOWN_CODEC",
        "UNKNOWN_FORMAT",
        "looks broken",
    )

    def _check_all_tables(self, client: Client, next_node: ClickHouseInstance, logger):
        """Verify the parts on disk, e.g. that merges hit by `memory_tracker_fault_probability` left no damage."""
        try:
            check_str = client.query(
                "CHECK ALL TABLES FORMAT TSV SETTINGS check_query_single_value_result = 0, max_execution_time = 10, "
                "timeout_overflow_mode = 'break';",
                settings=NO_AST_FUZZER,
            )
        except Exception as ex:
            # Memory and network errors are rethrown by the server instead of reported per part. A timeout stops quietly
            logger.warn(
                f"Error occurred while checking tables on node {next_node.name}: {ex}"
            )
            return
        if not isinstance(check_str, str):
            return
        broken = [
            line
            for line in check_str.split("\n")
            if (fields := line.split("\t"))
            and len(fields) >= 5
            and fields[3] == "0"
            and any(code in fields[4] for code in self.CHECK_CORRUPTION_ERRORS)
        ]
        if broken:
            message = (
                f"CHECK ALL TABLES found {len(broken)} broken part(s) on node {next_node.name}:\n  "
                + "\n  ".join(broken[:3])
            )
            logger.warn(message)
            raise ValueError(message)
