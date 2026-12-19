-- `range` accepts `IPv4` as `UInt32`, and the forms with two and three arguments cast it. The form with one argument
-- only looked for native integer columns and threw ILLEGAL_COLUMN for `range(toIPv4(3))`.
-- https://github.com/ClickHouse/ClickHouse/issues/139893

SELECT range(toIPv4(3));
SELECT range(toIPv4('0.0.0.0'));
SELECT range(materialize(toIPv4(3)));
SELECT range(toNullable(toIPv4(3)));
SELECT toTypeName(range(toIPv4(3)));
SELECT range(ip) FROM (SELECT arrayJoin([toIPv4(1), toIPv4(3)]) AS ip);
SELECT range(ip) FROM (SELECT arrayJoin([toNullable(toIPv4(1)), toNullable(toIPv4(2))]) AS ip);
-- A NULL is still rejected.
SELECT range(ip) FROM (SELECT arrayJoin([toNullable(toIPv4(1)), CAST(NULL, 'Nullable(IPv4)')]) AS ip); -- { serverError BAD_ARGUMENTS }

-- The other forms are unchanged.
SELECT range(toIPv4(0), toIPv4(3)), range(toIPv4(1), 4), range(toIPv4(0), toIPv4(6), 2);
SELECT range(toUInt32(3)), range(toUInt8(2));
