-- `enable_text_index_phrase_search` (enabled by default) allows `support_phrase_search`, and `allow_experimental_text_index_phrase_search` is its alias.

DROP TABLE IF EXISTS tab;

SELECT 'allowed by default';

CREATE TABLE tab (
    s String,
    INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ('the quick brown fox'), ('brown quick');

SELECT count() FROM tab WHERE hasPhrase(s, 'quick brown');

DROP TABLE tab;

SELECT 'rejected with enable_text_index_phrase_search = 0';

CREATE TABLE tab (
    s String,
    INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS enable_text_index_phrase_search = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT 'rejected with the alias allow_experimental_text_index_phrase_search = 0';

CREATE TABLE tab (
    s String,
    INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS allow_experimental_text_index_phrase_search = 0; -- { serverError SUPPORT_IS_DISABLED }

SELECT 'tier';
SELECT name, tier FROM system.merge_tree_settings WHERE name = 'enable_text_index_phrase_search';
