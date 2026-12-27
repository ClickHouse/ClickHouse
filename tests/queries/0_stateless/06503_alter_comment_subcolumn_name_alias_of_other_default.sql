-- The defaults of the columns share one scope of aliases, so `c.a` in the default of `c` may be the alias defined in
-- the default of `a` rather than a subcolumn of `c` itself. A comment-only `ALTER` does not reject such a default.

DROP TABLE IF EXISTS t_alias_of_other_default;
CREATE TABLE t_alias_of_other_default
(
    id UInt8,
    a UInt8 DEFAULT (1 AS `c.a`),
    c Tuple(a UInt8, b UInt8) DEFAULT tuple(0, `c.a`)
) ENGINE = Memory;
INSERT INTO t_alias_of_other_default (id, c) VALUES (1, (0, 1));
SELECT a, c FROM t_alias_of_other_default;
ALTER TABLE t_alias_of_other_default MODIFY COLUMN c COMMENT 'comment';
SELECT comment FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_of_other_default' AND name = 'c';

DROP TABLE t_alias_of_other_default;
