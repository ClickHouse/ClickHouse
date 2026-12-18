-- Exercise the shard-side conversion directly: the stateless cluster shares a server and
-- would otherwise use the same time zone on the initiator and on both shards.
SET session_timezone = 'Asia/Tokyo';

WITH toDateTime(1577836800 + number) AS dt, toDateTime64(1577836800 + number, 3) AS dt64
SELECT
    dynamicType(__castColumn(dt, 'Dynamic', 'UTC')),
    dynamicType(__castColumn(dt64, 'Dynamic', 'UTC')),
    dynamicType(__castColumn(toTimeZone(dt, 'Asia/Tokyo'), 'Dynamic', 'UTC')),
    __castColumn(dt, 'String', 'UTC')
FROM numbers(1);

SELECT count() FROM (
    SELECT __castColumn(toDateTime(1577836800 + number), 'Dynamic', 'UTC') AS v FROM numbers(1)
    INTERSECT ALL
    SELECT toDateTime(1577836800 + number)::Dynamic AS v FROM numbers(1)
);
