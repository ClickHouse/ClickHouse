-- A default expression cannot depend on its own column: a reference to a subcolumn is bound to another column
-- owning it (here the dotted column `c.n`), even if the defined column `c` is a shorter owner.

DROP TABLE IF EXISTS t_dotted_owner;

CREATE TABLE t_dotted_owner
(
    `c.n` Tuple(x UInt8),
    c Tuple(n Tuple(x UInt8)) DEFAULT tuple(tuple(`c.n.x`))
) ENGINE = Memory;

INSERT INTO t_dotted_owner (`c.n`) VALUES (tuple(7));
SELECT * FROM t_dotted_owner;

ALTER TABLE t_dotted_owner MODIFY COLUMN c Tuple(n Tuple(x UInt8)) COMMENT 'comment';
INSERT INTO t_dotted_owner (`c.n`) VALUES (tuple(8));
SELECT * FROM t_dotted_owner ORDER BY `c.n`;

DROP TABLE t_dotted_owner;

-- Without another owner, the reference to its own subcolumn is still rejected.
CREATE TABLE t_dotted_owner (c Tuple(n Tuple(x UInt8)), d UInt8) ENGINE = Memory;
ALTER TABLE t_dotted_owner MODIFY COLUMN c Tuple(n Tuple(x UInt8)) DEFAULT tuple(tuple(`c.n.x`)); -- { serverError BAD_ARGUMENTS }
DROP TABLE t_dotted_owner;
