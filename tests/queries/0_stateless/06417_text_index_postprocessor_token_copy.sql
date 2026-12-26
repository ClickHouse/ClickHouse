-- With a postprocessor the tokens are copied into a separate column before they are added to a text index.
-- `identity` must not change the index, for tokens of all lengths, for overlapping tokens and for all types of the column.

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    s String,
    words String MATERIALIZED s,
    words_copy String MATERIALIZED words,
    ngrams String MATERIALIZED s,
    ngrams_copy String MATERIALIZED ngrams,
    long_ngrams String MATERIALIZED s,
    long_ngrams_copy String MATERIALIZED long_ngrams,
    sparse_grams String MATERIALIZED s,
    sparse_grams_copy String MATERIALIZED sparse_grams,
    array_values Array(String) MATERIALIZED splitByChar(' ', s),
    array_values_copy Array(String) MATERIALIZED array_values,
    array_ngrams Array(String) MATERIALIZED splitByChar(' ', s),
    array_ngrams_copy Array(String) MATERIALIZED array_ngrams,
    fixed_words FixedString(100) MATERIALIZED toFixedString(substring(s, 1, 100), 100),
    fixed_words_copy FixedString(100) MATERIALIZED fixed_words,
    nullable_words Nullable(String) MATERIALIZED if(cityHash64(s) % 5 = 0, NULL, s),
    nullable_words_copy Nullable(String) MATERIALIZED nullable_words,
    INDEX idx_words words TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_words_copy words_copy TYPE text(tokenizer = splitByNonAlpha, postprocessor = identity(words_copy)),
    INDEX idx_ngrams ngrams TYPE text(tokenizer = ngrams(3)),
    INDEX idx_ngrams_copy ngrams_copy TYPE text(tokenizer = ngrams(3), postprocessor = identity(ngrams_copy)),
    INDEX idx_long_ngrams long_ngrams TYPE text(tokenizer = ngrams(20)),
    INDEX idx_long_ngrams_copy long_ngrams_copy TYPE text(tokenizer = ngrams(20), postprocessor = identity(long_ngrams_copy)),
    INDEX idx_sparse_grams sparse_grams TYPE text(tokenizer = sparseGrams),
    INDEX idx_sparse_grams_copy sparse_grams_copy TYPE text(tokenizer = sparseGrams, postprocessor = identity(sparse_grams_copy)),
    INDEX idx_array_values array_values TYPE text(tokenizer = array),
    INDEX idx_array_values_copy array_values_copy TYPE text(tokenizer = array, postprocessor = identity(array_values_copy)),
    INDEX idx_array_ngrams array_ngrams TYPE text(tokenizer = ngrams(20)),
    INDEX idx_array_ngrams_copy array_ngrams_copy TYPE text(tokenizer = ngrams(20), postprocessor = identity(array_ngrams_copy)),
    INDEX idx_fixed_words fixed_words TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_fixed_words_copy fixed_words_copy TYPE text(tokenizer = splitByNonAlpha, postprocessor = identity(fixed_words_copy)),
    INDEX idx_nullable_words nullable_words TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_nullable_words_copy nullable_words_copy TYPE text(tokenizer = splitByNonAlpha, postprocessor = identity(nullable_words_copy))
)
ENGINE = MergeTree ORDER BY tuple();

-- Words of 1 to 70 bytes. The last word of a row is not followed by a separator.
INSERT INTO tab
SELECT arrayStringConcat(arrayMap(i -> substring(repeat(hex(sipHash64(number, i)), 5), 1, 1 + (number * 7 + i * 13) % 70), range(number % 20)), ' ')
FROM numbers(100)
SETTINGS max_insert_threads = 1;

OPTIMIZE TABLE tab FINAL;

SELECT 'words', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_words_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_words);
SELECT 'ngrams', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_ngrams_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_ngrams);
SELECT 'long_ngrams', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_long_ngrams_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_long_ngrams);
SELECT 'sparse_grams', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_sparse_grams_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_sparse_grams);
SELECT 'array_values', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_array_values_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_array_values);
SELECT 'array_ngrams', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_array_ngrams_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_array_ngrams);
SELECT 'fixed_words', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_fixed_words_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_fixed_words);
SELECT 'nullable_words', count() > 100, groupBitXor(sipHash64(token, cardinality)) = (SELECT groupBitXor(sipHash64(token, cardinality)) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_nullable_words_copy))
FROM mergeTreeTextIndex(currentDatabase(), tab, idx_nullable_words);

DROP TABLE tab;
