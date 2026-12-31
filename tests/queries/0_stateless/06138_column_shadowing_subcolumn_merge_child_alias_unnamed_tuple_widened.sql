-- The `Merge` table gives `a.x.z.1` as a subcolumn of its column `a.x`, which the child has as an `ALIAS` column of
-- another type. The `ALIAS` column is converted to the `Merge` type before the subcolumn is extracted, where unnamed
-- tuples of different sizes are paired by position, as for the column read as a whole.

DROP TABLE IF EXISTS m_alias_widened;
DROP TABLE IF EXISTS b_alias_widened;

CREATE TABLE b_alias_widened (a JSON, `a.x` Tuple(z Tuple(UInt64)) ALIAS tuple(tuple(8))) ENGINE = Memory;
INSERT INTO b_alias_widened (a) VALUES ('{"x":{"z":{"1":5}}}');
CREATE TABLE m_alias_widened (a JSON, `a.x` Tuple(z Tuple(UInt64, UInt64))) ENGINE = Merge(currentDatabase(), '^b_alias_widened$');

SELECT `a.x` FROM m_alias_widened;
SELECT `a.x.z.1` FROM m_alias_widened;
SELECT `a.x.z.2` FROM m_alias_widened;
SELECT `a.x`, `a.x.z.1`, `a.x.z.2` FROM m_alias_widened;

DROP TABLE m_alias_widened;
DROP TABLE b_alias_widened;
