-- Events sharing a timestamp are ordered by every byte of the String value, including bytes after an embedded NUL.
SET enable_funnel_functions = 1;

SELECT hex(sequenceNextNode('forward', 'head')(t, page, page = unhex('410061'), toUInt8(1)))
FROM values('t UInt32, page String', (0, unhex('410062')), (0, unhex('410061')));

SELECT hex(sequenceNextNode('forward', 'head')(t, page, page = unhex('410061'), toUInt8(1)))
FROM values('t UInt32, page String', (0, unhex('410061')), (0, unhex('410062')));

SELECT hex(sequenceNextNode('backward', 'tail')(t, page, page = unhex('410062'), toUInt8(1)))
FROM values('t UInt32, page String', (0, unhex('410062')), (0, unhex('410061')));
