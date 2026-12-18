#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# Tag no-shared-merge-tree: the inner tables are SharedMergeTree outside of a `Replicated` database there, which could be truncated by
# another replica, so the deduplication caches are not used.

# After a TTL is added to an inner tags or metric families table, materialized and removed, the next insert writes the removed rows again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"

# The inner tables use MergeTree, so a row written twice is counted twice.
${CLICKHOUSE_CLIENT} --enable_time_series_table 1 -q "
    CREATE TABLE ${db}.ts ENGINE = TimeSeries
        TAGS INNER COLUMNS (written DateTime DEFAULT toDateTime(1))
        TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id)
        METRIC FAMILIES INNER COLUMNS (written DateTime DEFAULT toDateTime(1))
        METRIC FAMILIES INNER ENGINE = MergeTree ORDER BY metric_family;
"

inner_table()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner%.$1.%'"
}
tags_table=$(inner_table tags)
metric_families_table=$(inner_table metricfamilies)

insert()
{
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO ${db}.ts (metric_name, tags, samples) VALUES ('m', {'job': 'api'}, [(toDateTime64($1, 3), $1)]);
        INSERT INTO ${db}.ts (metric_family, type, unit, help) VALUES ('m', 'gauge', '', 'help');
    "
}

counts()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT
            (SELECT count() FROM timeSeriesTags(${db}.ts)) AS tags,
            (SELECT count() FROM timeSeriesMetricFamilies(${db}.ts)) AS metric_families,
            (SELECT sum(length(samples)) FROM timeSeriesSamples(${db}.ts)) AS samples,
            (SELECT sum(length(samples)) FROM timeSeriesSamples(${db}.ts) WHERE id IN (SELECT id FROM timeSeriesTags(${db}.ts))) AS samples_with_tags
        FORMAT TSVWithNames
    "
}

echo '--- the second insert of the same rows is skipped by the caches ---'
insert 100
insert 101
counts

echo '--- a TTL added, materialized and removed: the rows are gone ---'
for table in "${tags_table}" "${metric_families_table}"
do
    ${CLICKHOUSE_CLIENT} -q "
        ALTER TABLE ${db}.\`${table}\` MODIFY TTL written SETTINGS materialize_ttl_after_modify = 0;
        ALTER TABLE ${db}.\`${table}\` MATERIALIZE TTL SETTINGS mutations_sync = 2;
        ALTER TABLE ${db}.\`${table}\` REMOVE TTL;
    "
done
counts

echo '--- the next insert writes them again ---'
insert 102
counts

echo '--- and the caches are used again ---'
insert 103
counts

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${db}.ts"
