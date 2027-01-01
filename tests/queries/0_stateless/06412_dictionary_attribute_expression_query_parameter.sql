-- A query parameter that is the whole `EXPRESSION` of a dictionary attribute is substituted, and its value stays a value.

SET param_word = 'abc';
SET param_col = 'k';
SET param_subquery = '(SELECT any(x) FROM secret)';
SET param_num = 7;

DROP DICTIONARY IF EXISTS d;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS secret;
CREATE TABLE src (k UInt64, v String) ENGINE = Memory;
INSERT INTO src VALUES (5, 'x');
CREATE TABLE secret (x String) ENGINE = Memory;
INSERT INTO secret VALUES ('hidden');

CREATE DICTIONARY d
(
    k UInt64,
    word String EXPRESSION {word:String},
    col String EXPRESSION {col:String},
    subquery String EXPRESSION {subquery:String},
    num UInt64 EXPRESSION {num:UInt64},
    concatenated String EXPRESSION concat({word:String}, '!'),
    upper_v String EXPRESSION 'upper(v)'
)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);

SELECT dictGet('d', ('word', 'col', 'subquery', 'num', 'concatenated', 'upper_v'), 5::UInt64);
DETACH DICTIONARY d;
ATTACH DICTIONARY d;
SELECT dictGet('d', ('word', 'col', 'subquery', 'num', 'concatenated', 'upper_v'), 5::UInt64);

DROP DICTIONARY d;
DROP TABLE secret;
DROP TABLE src;
