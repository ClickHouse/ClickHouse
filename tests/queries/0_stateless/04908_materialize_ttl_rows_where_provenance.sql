-- A ROWS WHERE TTL can remove rows after the rows-TTL bounds have been collected. Once the
-- conditional TTL is removed, a later MODIFY TTL must not shift the stale bounds left by the
-- previous merge.
--
-- The merge that removes the rows drops the rows-TTL provenance (see `TTLTransform`). In this
-- sequence the part also keeps the obsolete ROWS WHERE TTL info: no TTL merge is due after the
-- conditional TTL is removed, so nothing rebuilds the TTL info of the part, and that info alone
-- already excludes the part from the metadata-only shift. The test pins the end result either way.
SET alter_sync = 2;

DROP TABLE IF EXISTS materialize_ttl_rows_where_provenance;
CREATE TABLE materialize_ttl_rows_where_provenance
(
    id UInt8,
    d DateTime('UTC'),
    value UInt64
)
ENGINE = MergeTree
ORDER BY id
TTL d + INTERVAL 300 DAY,
    d + INTERVAL 1 DAY WHERE id = 1;

-- TTL merges must stay enabled, otherwise `OPTIMIZE` does not apply the conditional TTL at all.
INSERT INTO materialize_ttl_rows_where_provenance VALUES (1, now('UTC') - INTERVAL 100 DAY, 1), (2, now('UTC') - INTERVAL 10 DAY, 1);
OPTIMIZE TABLE materialize_ttl_rows_where_provenance FINAL;

-- The conditional TTL has removed the row with `id = 1`.
SELECT groupArray(id) FROM materialize_ttl_rows_where_provenance;

-- Remove the conditional TTL without materializing. The following merge does not recalculate the
-- unexpired rows TTL, whose old minimum is 90 days behind the row left by the conditional delete.
ALTER TABLE materialize_ttl_rows_where_provenance MODIFY TTL d + INTERVAL 300 DAY SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE materialize_ttl_rows_where_provenance FINAL;

SELECT delete_ttl_info_min < now('UTC') + INTERVAL 250 DAY FROM system.parts
WHERE database = currentDatabase() AND table = 'materialize_ttl_rows_where_provenance' AND active;

-- Shifting the stale bounds by -250 days would put them in the past (and drop the row);
-- the recalculated ones are about 40 days ahead.
ALTER TABLE materialize_ttl_rows_where_provenance MODIFY TTL d + INTERVAL 50 DAY;

SELECT groupArray(id) FROM materialize_ttl_rows_where_provenance;
SELECT delete_ttl_info_min > now('UTC') + INTERVAL 30 DAY FROM system.parts
WHERE database = currentDatabase() AND table = 'materialize_ttl_rows_where_provenance' AND active;

DROP TABLE materialize_ttl_rows_where_provenance;
