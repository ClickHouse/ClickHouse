SELECT countIf(NOT isValidUTF8(obfuscated)) FROM (SELECT obfuscateQueryWithSeed('SELECT ''Привет, мир! Grüße 😀 中文''', number) AS obfuscated FROM numbers(1000));
