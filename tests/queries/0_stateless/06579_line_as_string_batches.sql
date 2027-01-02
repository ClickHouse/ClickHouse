-- Empty lines, embedded zero bytes, a carriage return and an unterminated last line across small blocks.
SELECT hex(s) FROM format(LineAsString, 's String', 'a\n\nxyz\r\nb\0c\nd\nlast') SETTINGS max_block_size = 2;

-- Several batches per block and a final line without a newline.
SELECT count(), sum(length(s)), countIf(s = 'abc')
FROM format(LineAsString, 's String', concat(repeat('abc\n', 17000), '12345'))
SETTINGS max_block_size = 9000;
