-- One Native block with a single String column and 128 rows.
SET input_format_native_decode_types_in_binary_format = 0;

-- Change length after a run of equal lengths, then cross the short-string and VarUInt boundaries.
SELECT groupArray(s) = arrayConcat(
    arrayWithConstant(40, 'ab'),
    ['a\0b', '', repeat('c', 15), repeat('d', 16), repeat('e', 128)],
    arrayWithConstant(83, 'abcdef'))
FROM format(Native, 's String', concat(
    char(1, 128, 1, 1), 's', char(6), 'String',
    repeat(concat(char(2), 'ab'), 40),
    char(3), 'a\0b', char(0), char(15), repeat('c', 15), char(16), repeat('d', 16),
    char(128, 1), repeat('e', 128), repeat(concat(char(6), 'abcdef'), 83)))
SETTINGS max_threads = 1;

-- Same block header, alternating short lengths.
SELECT groupArray(s) = arrayFlatten(arrayWithConstant(64, ['ab', 'abcdef']))
FROM format(Native, 's String', concat(
    char(1, 128, 1, 1), 's', char(6), 'String',
    repeat(concat(char(2), 'ab', char(6), 'abcdef'), 64)))
SETTINGS max_threads = 1;
