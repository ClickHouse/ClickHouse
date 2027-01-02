-- Tags: no-replicated-database, no-parallel-replicas
-- Dictionary and source table live on the same server.
DROP DICTIONARY IF EXISTS review_dict;
DROP TABLE IF EXISTS review_dict_src;
CREATE TABLE review_dict_src (k UInt64, s String) ENGINE = Memory;
INSERT INTO review_dict_src VALUES (1, 'zz');
CREATE DICTIONARY review_dict (k UInt64, s String DEFAULT 'ab')
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'review_dict_src'))
LAYOUT(HASHED()) LIFETIME(0);
SELECT count() FROM numbers(2)
WHERE dictGetString('review_dict', 's', number)
      IN (CAST(toFixedString('ab', 2) AS Dynamic))
SETTINGS optimize_inverse_dictionary_lookup = 0;
SELECT count() FROM numbers(2)
WHERE dictGetString('review_dict', 's', number)
      IN (CAST(toFixedString('ab', 2) AS Dynamic))
SETTINGS optimize_inverse_dictionary_lookup = 1;
DROP DICTIONARY review_dict;
DROP TABLE review_dict_src;
