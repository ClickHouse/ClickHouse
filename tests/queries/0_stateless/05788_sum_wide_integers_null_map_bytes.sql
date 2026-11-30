-- A NULL may be marked by any nonzero byte of the null map, and Native input keeps the bytes a sender wrote. Each column
-- below holds [1, NULL] with the null map bytes 0 and 2, and the value 2 hidden under the NULL must be ignored.
CREATE TABLE t_wide (i128 Nullable(Int128), u128 Nullable(UInt128), i256 Nullable(Int256), u256 Nullable(UInt256), d128 Nullable(Decimal(38, 0)), d256 Nullable(Decimal(76, 0))) ENGINE = Memory;
INSERT INTO t_wide SELECT * FROM format(Native, concat('\x06\x02',
    '\x04i128\x10Nullable(Int128)', '\x00\x02', '\x01', repeat('\x00', 15), '\x02', repeat('\x00', 15),
    '\x04u128\x11Nullable(UInt128)', '\x00\x02', '\x01', repeat('\x00', 15), '\x02', repeat('\x00', 15),
    '\x04i256\x10Nullable(Int256)', '\x00\x02', '\x01', repeat('\x00', 31), '\x02', repeat('\x00', 31),
    '\x04u256\x11Nullable(UInt256)', '\x00\x02', '\x01', repeat('\x00', 31), '\x02', repeat('\x00', 31),
    '\x04d128\x18Nullable(Decimal(38, 0))', '\x00\x02', '\x01', repeat('\x00', 15), '\x02', repeat('\x00', 15),
    '\x04d256\x18Nullable(Decimal(76, 0))', '\x00\x02', '\x01', repeat('\x00', 31), '\x02', repeat('\x00', 31)));

SELECT
    sum(i128),
    sum(u128),
    sum(i256),
    sum(u256),
    sum(d128),
    sum(d256),
    sumWithOverflow(i256),
    avg(i256),
    avg(d128),
    avg(d256)
FROM t_wide;

-- For `sumIf` any nonzero condition byte means true, so the row with a condition byte of 2 must be added.
SELECT
    sumIf(toInt128(number + 1), toUInt8(number * 2)),
    sumIf(toUInt256(number + 1), toUInt8(number * 2)),
    sumIf(toDecimal128(number + 1, 0), toUInt8(number * 2))
FROM numbers(2);
