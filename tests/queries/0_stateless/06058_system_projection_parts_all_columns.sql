-- `system.projection_parts` describes a projection part together with its parent part.
-- Expected values follow docs/reference/system-tables/projection_parts.mdx; the date and
-- time range columns follow docs/reference/system-tables/projection_parts_columns.mdx,
-- which documents them as "the minimum value for the Date column if that is included in
-- the partition key" - a Date in the partition key fills min_date/max_date, a DateTime
-- fills min_time/max_time, and the other pair stays at its unset default.

DROP TABLE IF EXISTS pp_date;
DROP TABLE IF EXISTS pp_time;

CREATE TABLE pp_date (d Date, k UInt8, v UInt32, PROJECTION pr (SELECT k, sum(v) GROUP BY k))
ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k;

CREATE TABLE pp_time (t DateTime('UTC'), k UInt8, v UInt32, PROJECTION pr (SELECT k, sum(v) GROUP BY k))
ENGINE = MergeTree PARTITION BY toYYYYMM(t) ORDER BY k;

-- One INSERT per table: one parent part, one projection part, three groups of `k` out of four rows.
INSERT INTO pp_date VALUES ('2020-01-02', 1, 10), ('2020-01-03', 1, 20), ('2020-01-04', 2, 30), ('2020-01-05', 3, 40);
INSERT INTO pp_time VALUES ('2020-01-02 03:04:05', 1, 10), ('2020-01-03 06:07:08', 1, 20), ('2020-01-04 09:10:11', 2, 30), ('2020-01-05 12:13:14', 3, 40);

SELECT
    table,
    rows,
    parent_rows,
    active,
    partition_id,
    min_date,
    max_date,
    toString(min_time, 'UTC') AS min_time_utc,
    toString(max_time, 'UTC') AS max_time_utc,
    -- the part covers exactly the single inserted block, so its block range is one block wide;
    -- the first block number itself depends on the engine of the CI configuration (replicated
    -- and shared engines start their numbering at a different value), so it is not asserted
    -- literally
    min_block_number = max_block_number AS covers_single_block,
    level,
    -- documented as the number used to decide which mutations to apply; for a part that was
    -- never mutated it is the part's minimum block number
    data_version = min_block_number AS data_version_is_min_block,
    is_frozen,
    -- the documented contract is "name of the table engine", so it is the engine that
    -- system.tables reports for the same table; the engine name itself depends on the CI
    -- configuration (MergeTree can be substituted by SharedMergeTree), so it is not asserted
    -- literally
    engine IN (SELECT engine FROM system.tables WHERE database = currentDatabase()) AS engine_matches_table,
    -- the reported disk is one of the server's configured disks; the name itself depends on
    -- the storage policy of the CI configuration, so it is not asserted literally
    disk_name IN (SELECT name FROM system.disks) AS disk_name_is_configured,
    -- sipHash128 of the compressed files, printed as its length so the test stays data independent
    length(hash_of_all_files) AS hash_of_all_files_length,
    -- neither table has a TTL, so the projection part carries no TTL DELETE and no TTL MOVE rule
    toUnixTimestamp(delete_ttl_info_min) = 0 AND toUnixTimestamp(delete_ttl_info_max) = 0 AS no_delete_ttl,
    move_ttl_info.expression,
    move_ttl_info.min,
    move_ttl_info.max,
    primary_key_bytes_in_memory_allocated >= primary_key_bytes_in_memory AS pk_allocated_covers_used,
    _state
FROM system.projection_parts
WHERE database = currentDatabase()
ORDER BY table
FORMAT Vertical;

DROP TABLE pp_date;
DROP TABLE pp_time;
