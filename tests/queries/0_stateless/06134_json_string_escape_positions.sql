-- Each byte that JSON output escapes, and some that it does not, at each position of values up to 47 bytes long,
-- alone and in pairs: the search for the next byte to escape checks 16 bytes at a time.

CREATE TEMPORARY TABLE escapes (c String, e String, e_no_slash String);

INSERT INTO escapes SELECT * FROM values('c String, e String, e_no_slash String',
    ('"', '\\"', '\\"'), ('\\', '\\\\', '\\\\'), ('/', '\\/', '/'), ('\b', '\\b', '\\b'), ('\f', '\\f', '\\f'),
    ('\n', '\\n', '\\n'), ('\r', '\\r', '\\r'), ('\t', '\\t', '\\t'));

-- Truncated `E2` / `E2 80` and the near miss `E2 80 AA` are not escaped, nor are 0x20, 0x7F and 0xFF.
INSERT INTO escapes SELECT c, e, e FROM (SELECT arrayJoin([
    (unhex('00'), '\\u0000'), (unhex('1F'), '\\u001F'), (unhex('E280A8'), '\\u2028'), (unhex('E280A9'), '\\u2029'),
    (unhex('E2'), unhex('E2')), (unhex('E280'), unhex('E280')), (unhex('E280AA'), unhex('E280AA')),
    (unhex('20'), ' '), (unhex('7F'), unhex('7F')), (unhex('FF'), unhex('FF'))]) AS t, t.1 AS c, t.2 AS e);

-- One byte at each position: `p` bytes before it, `q` after it.
SELECT count(), countIf(toJSONString(concat(repeat('x', p), c, repeat('x', q))) != concat('"', repeat('x', p), e, repeat('x', q), '"'))
FROM (SELECT before.number AS p, after.number AS q, c, e FROM numbers(48) AS before, numbers(48) AS after, escapes WHERE p + length(c) + q <= 47)
SETTINGS output_format_json_escape_forward_slashes = 1;

SELECT count(), countIf(toJSONString(concat(repeat('x', p), c, repeat('x', q))) != concat('"', repeat('x', p), e_no_slash, repeat('x', q), '"'))
FROM (SELECT before.number AS p, after.number AS q, c, e_no_slash FROM numbers(48) AS before, numbers(48) AS after, escapes WHERE p + length(c) + q <= 47)
SETTINGS output_format_json_escape_forward_slashes = 0;

-- Two of them: `a` bytes before the first, `b` between them, `d` after the second.
SELECT count(), countIf(toJSONString(concat(repeat('x', a), c1, repeat('x', b), c2, repeat('x', d)))
        != concat('"', repeat('x', a), e1, repeat('x', b), e2, repeat('x', d), '"'))
FROM
(
    SELECT x.number AS a, y.number AS b, z.number AS d, first.c AS c1, first.e AS e1, second.c AS c2, second.e AS e2
    FROM numbers(40) AS x, numbers(40) AS y, numbers(40) AS z,
        (SELECT c, e FROM escapes WHERE c IN ('"', '\n', unhex('E280A8'))) AS first,
        (SELECT c, e FROM escapes WHERE c IN ('"', '\n', unhex('E280A8'))) AS second
    WHERE a + length(c1) + b + length(c2) + d <= 39
)
SETTINGS output_format_json_escape_forward_slashes = 1;
