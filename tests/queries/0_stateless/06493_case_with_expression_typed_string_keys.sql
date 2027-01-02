-- A simple `CASE` with constant branches uses `transform`. A valid date literal should match as it does with `=`.
SELECT
    d = '2020-01-01',
    CASE d WHEN '2020-01-01' THEN 'match' ELSE 'miss' END,
    transform(d, ['2020-01-01'], ['match'], 'miss')
FROM (SELECT toDate('2020-01-01') + number AS d FROM numbers(2))
ORDER BY d;

SELECT CASE materialize(toDate32('1960-02-03')) WHEN '1960-02-03' THEN 1 END;
SELECT CASE materialize(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo')) WHEN '2020-01-01 00:00:00' THEN 1 ELSE 0 END;
SELECT CASE materialize(toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC')) WHEN '2020-01-01 00:00:00.123' THEN 1 ELSE 0 END;

-- Several strings can name the same key. The first match wins.
SELECT transform(materialize(toDate('2020-01-01')), ['2020-1-1', '2020-01-01'], [1, 2], 0);
SELECT transform(materialize(toDate('2020-01-01')), [toFixedString('2020-01-01', 10)], [1], 0);
SELECT transform(materialize(toDecimal32('1.50', 2)), ['1.5'], [1], 0);
SELECT transform(materialize(toDecimal128('1.50', 2)), ['1.5'], [1], 0);
SELECT CASE materialize(toIPv4('192.0.2.1')) WHEN '192.0.2.1' THEN 1 ELSE 0 END;
SELECT CASE materialize(toIPv6('2001:db8::1')) WHEN '2001:db8::1' THEN 1 ELSE 0 END;
SELECT CASE materialize(toUUID('00000000-0000-0000-0000-000000000001')) WHEN '00000000-0000-0000-0000-000000000001' THEN 1 ELSE 0 END;

SET enable_time_time64_type = 1;
SELECT CASE materialize(toTime('12:34:56')) WHEN '12:34:56' THEN 1 ELSE 0 END;
SELECT CASE materialize(toTime64('12:34:56.123', 3)) WHEN '12:34:56.123' THEN 1 ELSE 0 END;

-- A failed cast must not shadow a real `NULL` mapping or match a null input.
SELECT transform(materialize(toNullable(toDate('2020-01-01'))), ['2020-01-01'], [1], 0);
SELECT transform(materialize(CAST(NULL AS Nullable(Date))), ['bad', NULL], [1, 2], 0);
SELECT transform(materialize(CAST(NULL AS Nullable(Date))), ['bad'], [1], 0);
SELECT transform(materialize(toDate('2020-01-01')), ['not-a-date'], [1], 0); -- { serverError CANNOT_PARSE_DATE }

-- Use the same parser and overflow policy as `=`, even when every branch is constant.
SELECT CASE materialize(toDateTime('2020-01-01 00:00:00', 'UTC')) WHEN '2020-01-01T00:00:00Z' THEN 1 ELSE 0 END
    SETTINGS cast_string_to_date_time_mode = 'best_effort';
SELECT CASE materialize(toDateTime64(0, 3, 'UTC')) WHEN '' THEN 1 ELSE 0 END
    SETTINGS cast_string_to_date_time_mode = 'best_effort'; -- { serverError CANNOT_PARSE_DATETIME }
SELECT CASE materialize(toDateTime(0, 'UTC')) WHEN '1900-01-01 00:00:00' THEN 1 ELSE 0 END
    SETTINGS date_time_overflow_behavior = 'throw', cast_string_to_date_time_mode = 'basic'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT CASE materialize(toDate('2020-01-01')) WHEN '2020-01-01 01:02:03' THEN 1 ELSE 0 END; -- { serverError TYPE_MISMATCH }
SELECT transform(materialize(toDate('2020-01-01')), ['2020-01-01', NULL], [1, 2], 0); -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

-- Numeric overflow and narrowing must not introduce a match.
SELECT transform(materialize(toUInt8(1)), ['257'], [1], 0);
SELECT transform(materialize(toUInt8(1)), [1.5], [1], 0);
SELECT transform(materialize(toDecimal32('1.5', 1)), [toDecimal32('1.51', 2)], [1], 0);
