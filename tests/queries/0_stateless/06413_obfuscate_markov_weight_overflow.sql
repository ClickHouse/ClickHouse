-- Every 4-code-point context of these strings is unique, so the model reproduces them exactly and reaches the context where the string ends far past the desired size.
SELECT count(), countIf(s = arrayStringConcat(arrayMap(i -> concat(char(65 + i % 26), char(97 + intDiv(i, 26) % 26)), range(500))))
FROM (SELECT s FROM obfuscate(SELECT arrayStringConcat(arrayMap(i -> concat(char(65 + i % 26), char(97 + intDiv(i, 26) % 26)), range(500))) AS s) LIMIT 64
    SETTINGS obfuscate_seed = 'end-weight', obfuscate_markov_order = 5, obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_num_buckets_cutoff = 0, obfuscate_markov_frequency_desaturate = 0, obfuscate_markov_determinator_sliding_window_size = 8, obfuscate_markov_frequency_add = 0);

-- Long enough for the END weight multiplier to become infinite.
SELECT count(), countIf(s = arrayStringConcat(arrayMap(i -> concat(char(65 + i % 26), char(97 + intDiv(i, 26) % 26), char(48 + intDiv(i, 676) % 10)), range(2730))))
FROM (SELECT s FROM obfuscate(SELECT arrayStringConcat(arrayMap(i -> concat(char(65 + i % 26), char(97 + intDiv(i, 26) % 26), char(48 + intDiv(i, 676) % 10)), range(2730))) AS s) LIMIT 64
    SETTINGS obfuscate_seed = 'end-weight', obfuscate_markov_order = 5, obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_num_buckets_cutoff = 0, obfuscate_markov_frequency_desaturate = 0, obfuscate_markov_determinator_sliding_window_size = 8, obfuscate_markov_frequency_add = 0);

-- One code point: every histogram has one bucket, so frequency_add brings total and count_end close to 2^63 without an error.
SELECT count(), countIf(match(s, '^a+$'))
FROM (SELECT s FROM obfuscate(SELECT 'aaaa' AS s) LIMIT 16
    SETTINGS obfuscate_seed = 'end-weight', obfuscate_markov_order = 5, obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_num_buckets_cutoff = 0, obfuscate_markov_frequency_desaturate = 0, obfuscate_markov_determinator_sliding_window_size = 8, obfuscate_markov_frequency_add = 9223372036854775808);

-- The frequency_desaturate pass overflows the counters after a huge frequency_add.
SELECT * FROM obfuscate(SELECT 'ab' AS s) LIMIT 1 SETTINGS obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_frequency_add = 9223372036854775806, obfuscate_markov_frequency_desaturate = 1; -- { serverError BAD_ARGUMENTS }
SELECT * FROM obfuscate(SELECT 'aaaa' AS s) LIMIT 1 SETTINGS obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_frequency_add = 18446744073709551611, obfuscate_markov_frequency_desaturate = 0.5; -- { serverError BAD_ARGUMENTS }

-- Counters close to 2^64: END must keep its weight past the desired size (at most 127), so no row fills its buffer (twice the desired size).
SELECT count(), max(length(s)) < 160
FROM (SELECT s FROM obfuscate(SELECT repeat('a', 100) AS s) LIMIT 256
    SETTINGS obfuscate_seed = 'end-weight', obfuscate_markov_order = 5, obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_num_buckets_cutoff = 0, obfuscate_markov_frequency_desaturate = 0, obfuscate_markov_determinator_sliding_window_size = 8, obfuscate_markov_frequency_add = 18446744073709551324);

-- Ten equally frequent code points and counters close to 2^64: past the desired size (at most 127) END keeps its small relative weight, so some row runs past 128 bytes (END always would stop at the desired size + 1) and none reaches 160 (END never fills the buffer).
SELECT count(), max(length(s)) > 128, max(length(s)) < 160
FROM (SELECT s FROM obfuscate(SELECT repeat('abcdefghij', 10) AS s) LIMIT 256
    SETTINGS obfuscate_seed = 'end-weight', obfuscate_markov_order = 1, obfuscate_markov_frequency_cutoff = 1, obfuscate_markov_num_buckets_cutoff = 0, obfuscate_markov_frequency_desaturate = 0, obfuscate_markov_determinator_sliding_window_size = 8, obfuscate_markov_frequency_add = 1700000000000000000);
