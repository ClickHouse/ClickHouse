SELECT
    countIf(s = 'k5'),
    countIf(s != 'k5'),
    countIf(s = 'missing'),
    countIf(s != 'missing'),
    countIf(s = ''),
    countIf('k5' = s),
    countIf('missing' != s)
FROM
(
    SELECT toLowCardinality(if(number % 10 = 0, '', concat('k', toString(number % 20)))) AS s
    FROM numbers(1000)
);

SELECT
    countIf(s = 'k3'),
    countIf(s != 'k3'),
    countIf(isNull(s = 'k3')),
    countIf(s = 'missing'),
    countIf(s != 'missing'),
    countIf(isNull(s = 'missing')),
    countIf(s = ''),
    countIf(s != '')
FROM
(
    SELECT toLowCardinality(if(number % 5 = 0, NULL, if(number % 10 = 1, '', concat('k', toString(number % 20))))) AS s
    FROM numbers(1000)
);

SELECT
    countIf(s = toFixedString('ab', 4)),
    countIf(s != toFixedString('ab', 4)),
    countIf(s = toFixedString('zz', 4))
FROM
(
    SELECT toLowCardinality(toFixedString(if(number % 10 = 0, 'ab', 'cd'), 4)) AS s
    FROM numbers(1000)
);

SELECT
    countIf(s = 'v300'),
    countIf(s != 'v300'),
    countIf(s = 'absent')
FROM
(
    SELECT toLowCardinality(concat('v', toString(number % 400))) AS s
    FROM numbers(1200)
);
