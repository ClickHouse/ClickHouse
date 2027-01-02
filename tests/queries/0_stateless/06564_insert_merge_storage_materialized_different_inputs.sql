-- A `MATERIALIZED` column of the target table with the same expression text in the `Merge` table is forwarded only if
-- the whole computation is the same: otherwise the target table computes it itself, as with a direct `INSERT`.

DROP TABLE IF EXISTS m_type;
DROP TABLE IF EXISTS m_alias;
DROP TABLE IF EXISTS m_same;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS dst_alias;

-- The referenced column has a different type in the `Merge` table: its values are converted only after the expression.
CREATE TABLE dst (a UInt64, b UInt64 MATERIALIZED a * 2) ENGINE = Memory;
CREATE TABLE m_type (a Float64, b UInt64 MATERIALIZED a * 2) ENGINE = Merge(currentDatabase(), '^dst$', dst);
INSERT INTO dst (a) VALUES (1.9);
INSERT INTO m_type (a) VALUES (1.9);
SELECT 'type', a, b FROM dst ORDER BY b;

-- The referenced `ALIAS` column has a different expression.
CREATE TABLE dst_alias (a UInt64, x UInt64 ALIAS a + 1, b UInt64 MATERIALIZED x, raw String EPHEMERAL, c UInt64 MATERIALIZED x + length(raw)) ENGINE = Memory;
CREATE TABLE m_alias (a UInt64, x UInt64 ALIAS a + 10, b UInt64 MATERIALIZED x) ENGINE = Merge(currentDatabase(), '^dst_alias$', dst_alias);
-- The same definitions: the column depending on the `EPHEMERAL` one is forwarded.
CREATE TABLE m_same (a UInt64, x UInt64 ALIAS a + 1, b UInt64 MATERIALIZED x, raw String EPHEMERAL, c UInt64 MATERIALIZED x + length(raw)) ENGINE = Merge(currentDatabase(), '^dst_alias$', dst_alias);
INSERT INTO m_alias (a) VALUES (1);
INSERT INTO m_same (a, raw) VALUES (2, 'abc');
SELECT 'alias', a, b, c FROM dst_alias ORDER BY a;

DROP TABLE m_type;
DROP TABLE m_alias;
DROP TABLE m_same;
DROP TABLE dst;
DROP TABLE dst_alias;
