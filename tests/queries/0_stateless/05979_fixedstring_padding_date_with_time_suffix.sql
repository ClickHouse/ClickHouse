-- Zero padding of `FixedString` must not change whether a time suffix is accepted when converting to `Date`/`Date32`.

SELECT
    toDateOrNull(toFixedString('2024-03-20 01:02:03', 20)),
    toDateOrNull(toFixedString('2024-03-20T01:02:03', 25)),
    toDateOrNull(toFixedString('2024-03-20 01:02:03.123', 30)),
    toDate32OrNull(toFixedString('2024-03-20 01:02:03', 20)),
    toDate(toFixedString('2024-03-20 01:02:03', 20)),
    toDateOrZero(toFixedString('2024-03-20 01:02:03', 20));

SELECT
    toDateOrNull(toFixedString('2024-03-20 x', 19)),
    toDateOrNull(toFixedString('2024-03-20 01:02:03.12x', 30)),
    toDate32OrNull(toFixedString('2024-03-20 x', 19)),
    toDateOrZero(toFixedString('2024-03-20 x', 19)),
    toDateOrNull(toFixedString(concat('2024-3-20', char(0), ' 01:02:03'), 20));

SELECT
    toDateOrNull(toFixedString('2024-03-20 01:02:03', 19)),
    toDateOrNull(toFixedString('2024-03-20 01:02:03.123', 23)),
    toDateOrNull('2024-03-20 01:02:03'),
    toDateOrNull('2024-03-20 x');
