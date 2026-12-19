-- A GROUP BY TTL can reduce rows after the rows-TTL bounds have been collected. Once the GROUP BY
-- TTL is removed, a later shiftable MODIFY TTL must recalculate those bounds instead of shifting the
-- stale ones left by the previous merge.
SET alter_sync = 2;
SET allow_suspicious_ttl_expressions = 1;

DROP TABLE IF EXISTS materialize_ttl_group_by_provenance;
CREATE TABLE materialize_ttl_group_by_provenance
(
    id UInt8,
    d DateTime('UTC'),
    value UInt64
)
ENGINE = MergeTree
ORDER BY id
TTL d + INTERVAL 300 DAY,
    d + INTERVAL 1 DAY GROUP BY id SET d = max(d), value = sum(value);

-- TTL merges must stay enabled: otherwise `OPTIMIZE` neither aggregates the rows nor clears the
-- obsolete GROUP BY TTL info, and the final MODIFY TTL takes the regular rewrite regardless of the
-- provenance of the rows-TTL bounds.
INSERT INTO materialize_ttl_group_by_provenance VALUES (1, now('UTC') - INTERVAL 100 DAY, 1), (1, now('UTC') - INTERVAL 10 DAY, 1);
OPTIMIZE TABLE materialize_ttl_group_by_provenance FINAL;

-- The GROUP BY TTL has aggregated the rows.
SELECT count(), sum(value), d > now('UTC') - INTERVAL 20 DAY FROM materialize_ttl_group_by_provenance GROUP BY d;

-- Remove the GROUP BY TTL without materializing. The following merge clears its TTL metadata but
-- does not recalculate the unexpired rows TTL, whose old minimum is 90 days behind the aggregated row.
ALTER TABLE materialize_ttl_group_by_provenance MODIFY TTL d + INTERVAL 300 DAY SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE materialize_ttl_group_by_provenance FINAL;

-- The GROUP BY TTL info is gone, while the rows-TTL bounds are still the stale ones
-- (about 200 days ahead instead of about 290 days for the aggregated row).
SELECT empty(group_by_ttl_info.expression), delete_ttl_info_min < now('UTC') + INTERVAL 250 DAY FROM system.parts
WHERE database = currentDatabase() AND table = 'materialize_ttl_group_by_provenance' AND active;

-- Shifting the stale bounds by -250 days would put them in the past (and drop the row);
-- the recalculated ones are about 40 days ahead.
ALTER TABLE materialize_ttl_group_by_provenance MODIFY TTL d + INTERVAL 50 DAY;

SELECT count() FROM materialize_ttl_group_by_provenance;
SELECT delete_ttl_info_min > now('UTC') + INTERVAL 30 DAY FROM system.parts
WHERE database = currentDatabase() AND table = 'materialize_ttl_group_by_provenance' AND active;

DROP TABLE materialize_ttl_group_by_provenance;
