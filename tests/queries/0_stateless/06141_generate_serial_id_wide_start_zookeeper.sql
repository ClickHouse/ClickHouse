-- Tags: zookeeper

-- The start value of generateSerialID is a UInt64 counter. A UInt128 or UInt256 start value that does not fit it
-- was cut to its low 64 bits: 18446744073709551621 created the series at 5. It must be rejected, and no series is created.
-- https://github.com/ClickHouse/ClickHouse/issues/139915

SELECT generateSerialID(currentDatabase() || '_wide', toUInt128('18446744073709551621')); -- { serverError CANNOT_CONVERT_TYPE }
SELECT generateSerialID(currentDatabase() || '_wide', toUInt256('18446744073709551621')); -- { serverError CANNOT_CONVERT_TYPE }
SELECT generateSerialID(materialize(currentDatabase() || '_wide'), toUInt128('18446744073709551621')); -- { serverError CANNOT_CONVERT_TYPE }
-- Nothing was created under that name, so this call starts the series.
SELECT generateSerialID(currentDatabase() || '_wide', 5);

-- A UInt128 or UInt256 start value that fits UInt64 is used as before.
SELECT generateSerialID(currentDatabase() || '_wide_fits', toUInt128(7));
SELECT generateSerialID(currentDatabase() || '_wide_fits', toUInt256(7));
