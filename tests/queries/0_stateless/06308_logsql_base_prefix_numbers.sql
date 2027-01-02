-- LogsQL comparison and equality filters accept the same numeric grammar as range():
-- besides plain numbers also underscores, base prefixes ("0x10"), durations, byte sizes
-- and "inf", while a word that merely starts like a number stays textual. Expected
-- behaviour source: the comment on LogsQLParser::makeComparisonFilter in
-- src/Parsers/LogsQL/LogsQLParser.cpp. This test pins the base-prefix spellings: both
-- letter cases of 0x, 0b and 0o, a sign in front of the prefix, and the spellings that
-- have to be rejected because they are not a number at all.

SET session_timezone = 'UTC';

DROP TABLE IF EXISTS logs_06308;
CREATE TABLE logs_06308
(
    `_time` DateTime64(9, 'UTC'),
    `_msg` String,
    `num` Int64
) ENGINE = MergeTree ORDER BY _time;

INSERT INTO logs_06308 VALUES
    ('2024-01-01 00:00:00', 'hex', 255),
    ('2024-01-01 01:00:00', 'neg', -255),
    ('2024-01-01 02:00:00', 'bin', 5),
    ('2024-01-01 03:00:00', 'oct', 15);

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_06308';
SET dialect = 'logsql';

-- The prefix letter is case-insensitive: 0x is base 16, 0b is base 2, 0o is base 8.
num:=0xFF | fields _msg;
num:=0XFF | fields _msg;
num:=0b101 | fields _msg;
num:=0B101 | fields _msg;
num:=0o17 | fields _msg;
num:=0O17 | fields _msg;

-- '_' digit separators are removed before the prefixed digits are parsed.
num:=0xF_F | fields _msg;

-- A sign in front of the prefix is kept, so a negative hexadecimal value is comparable.
num:=+0xFF | fields _msg;
num:=-0xFF | fields _msg;

-- Rejected as a syntax error instead of being compared as text: a prefix without any
-- digit, an unknown prefix letter, digits that do not belong to the base, and a
-- trailing character behind the digits.
num:=0x | fields _msg; -- { error SYNTAX_ERROR }
num:=0q12 | fields _msg; -- { error SYNTAX_ERROR }
num:=0xZZ | fields _msg; -- { error SYNTAX_ERROR }
num:=0xFFg | fields _msg; -- { error SYNTAX_ERROR }

SET dialect = 'clickhouse';
DROP TABLE logs_06308;
