-- Index expressions used to be compiled through `TreeRewriter`, which folded an `if` with a constant
-- condition before naming the result, so a text index `preprocessor` persisted by an older server may
-- refer to the index expression by that folded name. Such a table must keep loading.

SET enable_full_text_index = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    arr Array(String),
    INDEX idx arrayFilter(x -> if(1, x != '', 0), arr)
        TYPE text(tokenizer = 'array', preprocessor = lower(arrayFilter(x -> x != '', arr)))
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES (['Hello', '']);

DETACH TABLE tab;
ATTACH TABLE tab;

SELECT count() FROM tab;
SELECT arr FROM tab;

DROP TABLE tab;

-- The same for a non-array index expression.
CREATE TABLE tab
(
    s String,
    INDEX idx concat(s, if(1, '', 'unused'))
        TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(concat(s, '')))
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ('Hello World');

DETACH TABLE tab;
ATTACH TABLE tab;

SELECT count() FROM tab;

DROP TABLE tab;
