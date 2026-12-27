-- The expression of an EPHEMERAL column can start with a column named `comment`, which is stored without quotes.
-- COMMENT right after EPHEMERAL is the comment clause only if a string literal follows.

SELECT formatQuerySingleLine('CREATE TABLE t (comment String, a String EPHEMERAL comment) ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (comment String, a UInt8 EPHEMERAL COMMENT LIKE \'x%\') ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (comment String, a String EPHEMERAL comment COMMENT \'c\') ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (a String EPHEMERAL comment(\'x\')) ENGINE = Memory');
SELECT formatQuerySingleLine('CREATE TABLE t (a String EPHEMERAL COMMENT \'c\') ENGINE = Memory');

DROP TABLE IF EXISTS t_ephemeral_comment;

CREATE TABLE t_ephemeral_comment
(
    comment String,
    a String EPHEMERAL `comment`,
    b UInt8 EPHEMERAL `comment` LIKE 'x%' COMMENT 'text of b',
    c String EPHEMERAL COMMENT 'text of c',
    d String DEFAULT a,
    e UInt8 DEFAULT b
)
ENGINE = MergeTree ORDER BY tuple();

DETACH TABLE t_ephemeral_comment;
ATTACH TABLE t_ephemeral_comment;

SELECT name, default_kind, default_expression, comment FROM system.columns
WHERE database = currentDatabase() AND table = 't_ephemeral_comment' ORDER BY position;

INSERT INTO t_ephemeral_comment (comment) VALUES ('xyz');
SELECT comment, d, e FROM t_ephemeral_comment;

ALTER TABLE t_ephemeral_comment ADD COLUMN f String EPHEMERAL `comment`;
ALTER TABLE t_ephemeral_comment MODIFY COLUMN c String EPHEMERAL `comment`;

DETACH TABLE t_ephemeral_comment;
ATTACH TABLE t_ephemeral_comment;

SELECT name, default_kind, default_expression, comment FROM system.columns
WHERE database = currentDatabase() AND table = 't_ephemeral_comment' ORDER BY position;

DROP TABLE t_ephemeral_comment;
