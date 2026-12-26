-- Tokens around the 16-byte boundary of the short-token path.
SELECT tokens(concat(repeat('a', 15), ' ', repeat('b', 16), ' ', repeat('c', 17), ' ', repeat('d', 33)));
SELECT tokens(concat(repeat('a', 15), ',', repeat('b', 16), ';', repeat('c', 17)), 'splitByString', [',', ';']);

-- The result outgrows the chars of the input: n-grams longer than 16 bytes and `FixedString` input.
SELECT tokens(repeat('abcdefghij', 4), 'ngrams', 20);
SELECT tokens(toFixedString(concat(repeat('x', 20), ' ', repeat('y', 40)), 64));

SELECT sum(length(t)), sum(cityHash64(t))
FROM (SELECT arrayJoin(tokens(concat(repeat('k', number % 40), ' ', repeat('m', (number * 7) % 50), ' ', toString(number)))) AS t FROM numbers(1000));
SELECT sum(length(t)), sum(cityHash64(t))
FROM (SELECT arrayJoin(tokens(repeat(toString(number), 10), 'ngrams', 18)) AS t FROM numbers(500));
SELECT sum(length(t)), sum(cityHash64(t))
FROM (SELECT arrayJoin(tokens(toFixedString(concat(repeat(hex(number), 3), ' ', hex(number)), 64))) AS t FROM numbers(500));
