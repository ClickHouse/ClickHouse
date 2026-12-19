-- `ON LOCAL GROUP` settings commands form a segment of `AlterCommands` of their own. The normalization of
-- tuple element defaults must see the column `c.z` added by the preceding segment, so that the conditional
-- rename makes `c.a` an independent column rather than a self-reference to the subcolumn of `c`.
-- The engine does not support `ON LOCAL GROUP`, which is reported after the normalization.

DROP TABLE IF EXISTS t_06297;
CREATE TABLE t_06297 (id UInt8, c Tuple(a UInt8, b UInt8)) ENGINE = Memory;

ALTER TABLE t_06297
    ADD COLUMN `c.z` UInt8,
    MODIFY SETTING parts_to_throw_insert = 10000 ON LOCAL GROUP,
    RENAME COLUMN IF EXISTS `c.z` TO `c.a`,
    MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT `c.a`); -- { serverError NOT_IMPLEMENTED }

-- Without the settings command there is one segment, and `c.z` did not exist before it: the rename is skipped,
-- so `c.a` is the subcolumn of `c` and refers to the column the default is written in.
ALTER TABLE t_06297
    ADD COLUMN `c.z` UInt8,
    RENAME COLUMN IF EXISTS `c.z` TO `c.a`,
    MODIFY COLUMN c Tuple(a UInt8, b UInt8 DEFAULT `c.a`); -- { serverError BAD_ARGUMENTS }

DROP TABLE t_06297;
