SELECT countSubstrings(materialize('aaa'), 'aa', 2), countSubstrings(materialize('aaa'), materialize('aa'), 2);
SELECT countSubstringsCaseInsensitive(materialize('aaaa'), 'AA', 3);
SELECT countSubstringsCaseInsensitiveUTF8(materialize('ȺȺȺ'), 'ⱥⱥ', 2);
SELECT s, n, countSubstrings(s, 'aa', n) FROM values('s String, n UInt8', ('a', 1), ('a', 2), ('aaa', 9), ('aaaa', 1), ('aaa', 2)) ORDER BY s, n;

-- Constant haystack and needle with a non-constant start position: https://github.com/ClickHouse/ClickHouse/issues/139057
SELECT countSubstrings('aaa', 'aa', materialize(2)), countSubstringsCaseInsensitive('aaa', 'AA', materialize(2)), countSubstringsCaseInsensitiveUTF8('ȺȺȺ', 'ⱥⱥ', materialize(2));
SELECT number,
    countSubstrings('abcabcabc', 'abc', number), countSubstrings(materialize('abcabcabc'), 'abc', number),
    countSubstringsCaseInsensitive('aBcAbCabc', 'ABC', number), countSubstringsCaseInsensitive(materialize('aBcAbCabc'), 'ABC', number),
    countSubstringsCaseInsensitiveUTF8('ȺȺȺȺ', 'ⱥⱥ', number), countSubstringsCaseInsensitiveUTF8(materialize('ȺȺȺȺ'), 'ⱥⱥ', number)
FROM numbers(11);
SELECT countSubstrings('aaa', '', materialize(1)), countSubstrings('', 'a', materialize(1)),
    countSubstrings(CAST('aaa', 'Enum8(\'aaa\' = 1)'), 'aa', materialize(2)),
    countSubstrings(toNullable('aaa'), 'aa', materialize(2)), countSubstrings(toLowCardinality('aaa'), 'aa', materialize(2)),
    countSubstrings('aaa', 'aa', materialize(toNullable(2))), countSubstrings('aaa', 'aa', materialize(CAST(NULL, 'Nullable(UInt8)')));
