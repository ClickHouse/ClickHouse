-- Tags: no-fasttest
-- no-fasttest: the Protobuf format is not in the fasttest build.

-- `Protobuf` reads and writes an `AggregateFunction` state in the state version of the column type, as the other formats do.

SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message M { bytes s = 1; }';
SET format_schema_message_name = 'M';

SELECT 'uniq';
-- The state as the other formats write it: the version 1 layout.
SELECT hex(CAST(uniqState(number + 1), 'String')) FROM numbers(2);
SELECT uniqMerge(s) FROM format(ProtobufSingle, 's AggregateFunction(1, uniq, UInt64)', '\x0a\x0b\x00\x00\x02\x2c\xcb\xc2\x34\xe7\x83\x06\x65');
SELECT finalizeAggregation(arrayJoin(a)) FROM format(ProtobufSingle, 'a Array(AggregateFunction(1, uniq, UInt64))', '\x0a\x0b\x00\x00\x02\x2c\xcb\xc2\x34\xe7\x83\x06\x65')
    SETTINGS format_schema = 'syntax = "proto3"; message L { repeated bytes a = 1; }', format_schema_message_name = 'L';
-- With version 0 in the type, the state is read in the version 0 layout.
SELECT uniqMerge(s) FROM format(ProtobufSingle, 's AggregateFunction(0, uniq, UInt64)', '\x0a\x0a\x00\x02\x2c\xcb\xc2\x34\xe7\x83\x06\x65');
-- A state in the layout of the other version leaves trailing bytes and is rejected.
-- The version 0 state of `uniqState(number) FROM numbers(2)`, read as version 0 and as version 1:
SELECT uniqMerge(s) FROM format(ProtobufSingle, 's AggregateFunction(0, uniq, UInt64)', '\x0a\x0a\x00\x02\x00\x00\x00\x00\x2c\xcb\xc2\x34');
SELECT uniqMerge(s) FROM format(ProtobufSingle, 's AggregateFunction(1, uniq, UInt64)', '\x0a\x0a\x00\x02\x00\x00\x00\x00\x2c\xcb\xc2\x34'); -- { serverError BAD_ARGUMENTS }
-- The version 1 state above, read as version 0:
SELECT uniqMerge(s) FROM format(ProtobufSingle, 's AggregateFunction(0, uniq, UInt64)', '\x0a\x0b\x00\x00\x02\x2c\xcb\xc2\x34\xe7\x83\x06\x65'); -- { serverError BAD_ARGUMENTS }
INSERT INTO FUNCTION file(currentDatabase() || '_pb_state_version_uniq.pb', ProtobufSingle, 's AggregateFunction(1, uniq, UInt64)')
    SELECT uniqState(number + 1) FROM numbers(2) SETTINGS engine_file_truncate_on_insert = 1;
SELECT hex(raw_blob) FROM file(currentDatabase() || '_pb_state_version_uniq.pb', RawBLOB);
-- With version 0 in the type, the state is written in the version 0 layout.
INSERT INTO FUNCTION file(currentDatabase() || '_pb_state_version_uniq_v0.pb', ProtobufSingle, 's AggregateFunction(0, uniq, UInt64)')
    SELECT uniqState(number + 1) FROM numbers(2) SETTINGS engine_file_truncate_on_insert = 1;
SELECT hex(raw_blob) FROM file(currentDatabase() || '_pb_state_version_uniq_v0.pb', RawBLOB);

SELECT 'quantileDeterministic';
CREATE TABLE states (s AggregateFunction(1, quantileDeterministic(0.5), UInt64, UInt64)) ENGINE = Memory;
INSERT INTO states SELECT quantileDeterministicState(0.5)(number, number) FROM numbers(100000);
INSERT INTO states SELECT quantileDeterministicState(0.5)(1000000 + number, 200000 + number) FROM numbers(10000);
SELECT quantileDeterministicMerge(0.5)(s) FROM states;
INSERT INTO FUNCTION file(currentDatabase() || '_pb_state_version_quantile.pb', Protobuf, 's AggregateFunction(1, quantileDeterministic(0.5), UInt64, UInt64)')
    SELECT s FROM states SETTINGS engine_file_truncate_on_insert = 1;
SELECT quantileDeterministicMerge(0.5)(s) FROM file(currentDatabase() || '_pb_state_version_quantile.pb', Protobuf, 's AggregateFunction(1, quantileDeterministic(0.5), UInt64, UInt64)');
DROP TABLE states;
