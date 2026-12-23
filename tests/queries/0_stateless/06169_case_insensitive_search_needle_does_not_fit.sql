-- Case-insensitive search does not try positions where the needle cannot fit. Without that each of the first seven queries ran for hours.
-- They disable the server-side AST fuzzer (`ast_fuzzer_runs = 0`): with a mutated size they turn into the quadratic worst case of a naive search.

-- The needle is longer than the haystack.
SELECT positionCaseInsensitiveUTF8(repeat(repeat('a', 1024), 4096), concat(repeat(repeat('a', 1024), 4096), 'a')) SETTINGS ast_fuzzer_runs = 0;
SELECT positionCaseInsensitiveUTF8(materialize(repeat(repeat('a', 1024), 4096)), concat(repeat(repeat('a', 1024), 4096), 'a')) SETTINGS ast_fuzzer_runs = 0;
SELECT notMatchCaseInsensitive(repeat(repeat('a', 1024), 4096), concat(repeat(repeat('a', 1024), 4096), 'a')) SETTINGS ast_fuzzer_runs = 0;
SELECT repeat(repeat('a', 1024), 4096) ILIKE concat('%', repeat(repeat('a', 1024), 4096), 'a%') SETTINGS ast_fuzzer_runs = 0;
-- The same with a 2-byte character: the haystack has more bytes than the needle has characters.
SELECT positionCaseInsensitiveUTF8(repeat(repeat('я', 1024), 2048), concat(repeat(repeat('я', 1024), 2048), 'Я')) SETTINGS ast_fuzzer_runs = 0;

-- The needle fits only at the start of the haystack and its last byte differs.
SELECT positionCaseInsensitiveUTF8(repeat(repeat('a', 1024), 4096), concat(repeat(repeat('a', 1024), 4095), repeat('a', 1023), 'b')) SETTINGS ast_fuzzer_runs = 0;
SELECT positionCaseInsensitive(concat(repeat(repeat('a', 1024), 4096), repeat('a', 16)), concat(repeat(repeat('a', 1024), 4095), repeat('a', 1023), 'b')) SETTINGS ast_fuzzer_runs = 0;

-- A haystack that ends with many continuation bytes (not valid UTF-8): the search after each match stays short.
SELECT countSubstringsCaseInsensitiveUTF8(concat(repeat('a', 1000000), repeat('\x80', 1000000)), 'a') SETTINGS ast_fuzzer_runs = 0;
-- A match before such a tail is still found.
SELECT positionCaseInsensitiveUTF8(concat('xAb', repeat('\x80', 100)), 'aB');

-- A match can be shorter in bytes than its needle: `ⱥ` takes 3 bytes, `Ⱥ` takes 2.
SELECT positionCaseInsensitiveUTF8(repeat('Ⱥ', 3), repeat('ⱥ', 3)), positionCaseInsensitiveUTF8(concat('x', repeat('Ⱥ', 3)), repeat('ⱥ', 3)), countSubstringsCaseInsensitiveUTF8(repeat('Ⱥ', 4), 'ⱥⱥ');
