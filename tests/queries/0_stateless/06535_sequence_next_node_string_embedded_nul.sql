-- Events sharing a timestamp are ordered by every byte of the String value, including bytes after an embedded NUL.
SET enable_funnel_functions = 1;

SELECT hex(sequenceNextNode('forward', 'head')(t, page, page = unhex('410061'), toUInt8(1)))
FROM values('t UInt32, page String', (0, unhex('410062')), (0, unhex('410061')));

SELECT hex(sequenceNextNode('forward', 'head')(t, page, page = unhex('410061'), toUInt8(1)))
FROM values('t UInt32, page String', (0, unhex('410061')), (0, unhex('410062')));

SELECT hex(sequenceNextNode('backward', 'tail')(t, page, page = unhex('410062'), toUInt8(1)))
FROM values('t UInt32, page String', (0, unhex('410062')), (0, unhex('410061')));

-- States written before the fix are marked as sorted, but their events are ordered only up to the zero byte.
CREATE TEMPORARY TABLE old_states (id UInt8, s AggregateFunction(sequenceNextNode('forward', 'first_match'), UInt32, String, UInt8, UInt8));

INSERT INTO old_states
SELECT 1, CAST(unhex('010203410062000000000100000000000000000341006100000000010000000000000001')
    AS AggregateFunction(sequenceNextNode('forward', 'first_match'), UInt32, String, UInt8, UInt8));

INSERT INTO old_states
SELECT 2, CAST(unhex('010203410063000000000100000000000000000341006000000000010000000000000000')
    AS AggregateFunction(sequenceNextNode('forward', 'first_match'), UInt32, String, UInt8, UInt8));

SELECT hex(finalizeAggregation(s)) FROM old_states WHERE id = 1;
SELECT hex(sequenceNextNodeMerge('forward', 'first_match')(s)) FROM old_states WHERE id = 1;
SELECT hex(sequenceNextNodeMerge('forward', 'first_match')(s)) FROM old_states;
