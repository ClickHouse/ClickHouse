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

-- Infer `DateTime` and `DateTime64(9)` in regular and shared `JSON` paths. The declared
-- Tokyo path and ordinary `toString` must ignore the other conversions' UTC override.
SET input_format_try_infer_datetimes = 1, input_format_try_infer_datetimes_only_datetime64 = 0,
    date_time_input_format = 'basic', date_time_output_format = 'simple';

WITH
    materialize('{"dt":"2020-01-01 09:00:00"}') AS text,
    CAST(text AS JSON) AS obj,
    CAST(materialize('{"dt":"2020-01-01 09:00:00.123456789"}') AS JSON(max_dynamic_paths=0)) AS shared_obj,
    CAST(text AS JSON(dt DateTime('Asia/Tokyo'))) AS explicit_obj
SELECT
    __castColumn(obj, 'String', 'UTC'),
    __castColumn(shared_obj, 'String', 'UTC'),
    __castColumn(explicit_obj, 'String', 'UTC'),
    toString(obj);

SELECT count() FROM (
    SELECT __castColumn(materialize('{"dt":"2020-01-01 09:00:00"}')::JSON, 'String', 'UTC') AS v
    INTERSECT DISTINCT
    SELECT '{"dt":"2020-01-01 00:00:00"}' AS v
);
