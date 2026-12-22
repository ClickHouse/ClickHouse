-- `hasPhrase` with a stateful tokenizer (`regexpMasked`) evaluated by many threads at once must not share the tokenizer.

SELECT
    count(),
    countIf(hasPhrase(s, 'took 1.5GB', 'regexpMasked(splitByNonAlpha)')),
    countIf(hasPhrase(s, 'at 10.0.0.1', 'regexpMasked(splitByNonAlpha)')),
    countIf(hasPhrase([s], 'took 1.5GB', 'regexpMasked(splitByNonAlpha)'))
FROM
(
    SELECT concat('req ', toString(number), ' took ', toString(number % 7), '.5GB at 10.0.0.', toString(number % 5)) AS s
    FROM numbers_mt(200000)
)
SETTINGS max_threads = 8, max_block_size = 1000;
