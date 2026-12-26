-- A constant nullable timestamp must stay nullable when the time zone is a dictionary column.
WITH materialize(toLowCardinality('UTC')) AS tz,
     CAST(NULL AS Nullable(DateTime('UTC'))) AS dt,
     CAST(NULL AS Nullable(UInt32)) AS ts
SELECT formatDateTime(dt, '%F %T', tz) AS a, toTypeName(a),
       formatDateTimeInJodaSyntax(dt, 'yyyy-MM-dd', tz) AS b, toTypeName(b),
       fromUnixTimestamp(ts, '%F %T', tz) AS c, toTypeName(c),
       fromUnixTimestampInJodaSyntax(ts, 'yyyy-MM-dd', tz) AS d, toTypeName(d);

SELECT formatDateTime(toNullable(toDateTime(1, 'UTC')), '%F %T', materialize(toLowCardinality('UTC'))) AS formatted,
       toTypeName(formatted);

-- A constant null time zone must not be evaluated as an empty string.
WITH CAST(NULL AS Nullable(String)) AS tz,
     materialize(toLowCardinality(toDateTime(1, 'UTC'))) AS dt,
     materialize(toLowCardinality(toUInt32(1))) AS ts
SELECT formatDateTime(dt, '%F %T', tz) AS a, toTypeName(a),
       formatDateTimeInJodaSyntax(dt, 'yyyy-MM-dd', tz) AS b, toTypeName(b),
       fromUnixTimestamp(ts, '%F %T', tz) AS c, toTypeName(c),
       fromUnixTimestampInJodaSyntax(ts, 'yyyy-MM-dd', tz) AS d, toTypeName(d);

-- The null entry in the time zone dictionary must be skipped even without short-circuit evaluation.
WITH toLowCardinality(arrayJoin(['UTC', NULL])) AS tz
SELECT formatDateTime(toDateTime(1, 'UTC'), '%F %T', tz) AS formatted, toTypeName(formatted)
ORDER BY isNull(tz)
SETTINGS short_circuit_function_evaluation_for_nulls = 0;
