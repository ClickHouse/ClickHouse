-- An index on `Array(String)` stores tokens from each element. `LIKE` also sees the brackets and quotes.
SET allow_implicit_string_conversion_in_like = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;

DROP TABLE IF EXISTS t_like_arrays;
CREATE TABLE t_like_arrays
(
    a Array(String),
    b Array(String),
    INDEX a_ngram a TYPE ngrambf_v1(3, 1024, 3, 0) GRANULARITY 1,
    INDEX b_text b TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_like_arrays VALUES (['alpha'], ['alpha']), (['beta'], ['beta']);

SELECT count() FROM t_like_arrays WHERE a LIKE '[\'alp%]' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_like_arrays WHERE a LIKE '[\'alp%]' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_like_arrays WHERE b LIKE '[\'alp%]' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_like_arrays WHERE b LIKE '[\'alp%]' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_like_arrays WHERE b ILIKE '[\'ALP%]' SETTINGS use_skip_indexes = 1;

DROP TABLE t_like_arrays;
