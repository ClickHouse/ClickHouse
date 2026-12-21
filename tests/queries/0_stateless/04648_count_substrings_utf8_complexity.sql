-- 11 MB haystack with 1M matches. `materialize` is required: the hang is in the
-- non-constant haystack code path.
SELECT countSubstringsCaseInsensitiveUTF8(materialize(repeat('\0\0\0\0\0\0\0\0\0\0', 1000000)), 'a');
SELECT countSubstringsCaseInsensitiveUTF8(materialize(repeat('\0\0\0\0\0\0\0\0\0\0a', 1000000)), 'a');
-- Many matches spread over several rows, each row with its own start position.
SELECT countSubstringsCaseInsensitiveUTF8(materialize(repeat('Я\0\0\0\0\0\0\0\0\0', number + 100000)), 'я', materialize(number + 2)) FROM numbers(4);
-- The start position counts characters, not bytes, from the beginning of the row, not from the
-- previous match. Multibyte characters sit before the matches, and the start position is past the
-- distance between two matches.
SELECT countSubstringsCaseInsensitiveUTF8(materialize('ЯaЯaЯa'), 'a', 5);
-- Same, over two rows: the start position of the second row counts from the beginning of that row.
SELECT countSubstringsCaseInsensitiveUTF8(materialize('ЯaЯaЯa'), 'a', materialize(1 + number * 5)) FROM numbers(2);
