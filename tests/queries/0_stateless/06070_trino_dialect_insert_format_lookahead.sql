-- The Trino dialect parser looks one token ahead after `FORMAT` in an `INSERT` to see
-- if the inline data starts there. The lookahead can make the token storage grow, and the
-- parser kept a reference to the current token across it (heap-use-after-free under ASan).
-- `FORMAT` is at different positions here, because the storage grows at different sizes.
-- A string literal after `FORMAT` is not a format name, so each statement is a syntax error.

SET enable_trino_dialect = 1;
SET dialect = 'trino';

INSERT FORMAT 'x'; -- { clientError SYNTAX_ERROR }
INSERT INTO t FORMAT 'x'; -- { clientError SYNTAX_ERROR }
INSERT INTO a.b.c FORMAT 'x'; -- { clientError SYNTAX_ERROR }
INSERT INTO t (a, b, c, d, e) FORMAT 'x'; -- { clientError SYNTAX_ERROR }

SELECT 1;
