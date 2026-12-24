-- Inputs of every length across the sizes of the vector blocks of the base64 functions, so that each tail and block path runs.

-- Round trips.
WITH substring(arrayStringConcat(arrayMap(i -> reinterpretAsString(cityHash64(n, i)), range(40))), 1, n) AS s
SELECT count(), countIf(base64Decode(base64Encode(s)) = s), countIf(base64URLDecode(base64URLEncode(s)) = s),
    sum(cityHash64(base64Encode(s))), sum(cityHash64(base64URLEncode(s)))
FROM (SELECT number AS n FROM numbers(300));

-- Whitespace at any offset is ignored, and an invalid character at any offset rejects the input.
WITH substring(arrayStringConcat(arrayMap(i -> reinterpretAsString(cityHash64(n, i)), range(30))), 1, n) AS s,
    base64Encode(s) AS e,
    arrayJoin(range(length(e) + 1)) AS p,
    concat(substring(e, 1, p), '\n', substring(e, p + 1)) AS with_newline,
    concat(substring(e, 1, p), ' \t\r\f', substring(e, p + 1)) AS with_spaces,
    concat(substring(e, 1, p), '!', substring(e, p + 1)) AS with_invalid
SELECT count(), countIf(base64Decode(with_newline) = s), countIf(tryBase64Decode(with_spaces) = s),
    countIf(tryBase64Decode(with_invalid) = ''), countIf(tryBase64URLDecode(with_newline) = s)
FROM (SELECT number AS n FROM numbers(0, 200, 7));

-- The URL variant accepts both alphabets, and padding only where it completes the final chunk.
WITH substring(arrayStringConcat(arrayMap(i -> reinterpretAsString(cityHash64(n, i)), range(40))), 1, n) AS s,
    base64URLEncode(s) AS u
SELECT count(), countIf(base64URLDecode(replaceAll(replaceAll(u, '-', '+'), '_', '/')) = s),
    countIf(tryBase64URLDecode(concat(u, '=')) = s), countIf(tryBase64URLDecode(concat(u, '==')) = s),
    countIf(tryBase64Decode(u) = s)
FROM (SELECT number AS n FROM numbers(300));
