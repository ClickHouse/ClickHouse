-- A `MATERIALIZED` column of the target table that depends on an `EPHEMERAL` column is forwarded by a `Merge` table
-- computing it with the same expression: the `EPHEMERAL` column is not forwarded, so the target could not compute it again.

DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS m_other;
DROP TABLE IF EXISTS dst;

CREATE TABLE dst (a UInt64, raw String EPHEMERAL, b UInt64 MATERIALIZED length(raw)) ENGINE = Memory;
CREATE TABLE m ENGINE = Merge(currentDatabase(), '^dst$', dst);
-- A different expression: the target computes the column itself, as with a direct `INSERT`.
CREATE TABLE m_other (a UInt64, raw String EPHEMERAL, b UInt64 MATERIALIZED length(raw) + 100) ENGINE = Merge(currentDatabase(), '^dst$', dst);

INSERT INTO dst (a, raw) VALUES (1, 'abc');
INSERT INTO m (a, raw) VALUES (2, 'abc');
INSERT INTO m_other (a, raw) VALUES (3, 'abc');
INSERT INTO m (a) VALUES (4);

SELECT a, b FROM dst ORDER BY a;

DROP TABLE m;
DROP TABLE m_other;
DROP TABLE dst;
