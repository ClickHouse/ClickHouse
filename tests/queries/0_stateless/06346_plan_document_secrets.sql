-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- The server runs a plan document as it is, so a document cannot have a value in a hidden form. When the document of
-- a query would show a value that the server hides, the server does not return the document.

DROP TABLE IF EXISTS t_doc_secret;
DROP VIEW IF EXISTS v_doc_secret;

CREATE TABLE t_doc_secret (x String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_secret VALUES ('payload');
CREATE VIEW v_doc_secret AS SELECT hex(encrypt('aes-128-ecb', x, 'Sixteen byte key')) AS encrypted FROM t_doc_secret;

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET format_display_secrets_in_show_and_select = 0;

SELECT '-- a secret argument of a function';
EXPLAIN plan_document = 1 SELECT hex(encrypt('aes-128-ecb', x, 'Sixteen byte key')) AS encrypted FROM t_doc_secret; -- { serverError ACCESS_DENIED }
SELECT '-- a secret argument in a condition';
EXPLAIN plan_document = 1 SELECT x FROM t_doc_secret WHERE encrypt('aes-128-ecb', x, 'Sixteen byte key') != ''; -- { serverError ACCESS_DENIED }
SELECT '-- a secret argument in the query of a view';
EXPLAIN plan_document = 1 SELECT encrypted FROM v_doc_secret; -- { serverError ACCESS_DENIED }
SELECT '-- credentials in a URL';
EXPLAIN plan_document = 1 SELECT concat(x, 'https://user:K06346PASSWORD@host/path') AS y FROM t_doc_secret; -- { serverError ACCESS_DENIED }
SELECT '-- no value to hide';
EXPLAIN plan_document = 1 SELECT concat(x, ' text') AS y FROM t_doc_secret FORMAT TSVRaw;

DROP VIEW v_doc_secret;
DROP TABLE t_doc_secret;
