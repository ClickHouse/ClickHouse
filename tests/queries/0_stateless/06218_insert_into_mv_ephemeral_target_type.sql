-- An insert into a materialized view converts the EPHEMERAL columns of its target to their declared types
-- before the defaults of the target read them, as a direct insert into the target does.

DROP TABLE IF EXISTS mv_06218;
DROP TABLE IF EXISTS src_06218;
DROP TABLE IF EXISTS dst_06218;
DROP TABLE IF EXISTS nullable_06218;

CREATE TABLE src_06218 (a String) ENGINE = Memory;
CREATE TABLE dst_06218
(
    via String,
    e Int32 EPHEMERAL,
    t String DEFAULT toTypeName(e),
    s String MATERIALIZED toString(e),
    y Int32 DEFAULT e + 1
) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_06218 TO dst_06218 AS SELECT 'view' AS via, a AS e FROM src_06218;

INSERT INTO mv_06218 (via, e) VALUES ('view', '042');
INSERT INTO dst_06218 (via, e) VALUES ('target', '7');
SELECT via, t, s, y FROM dst_06218 ORDER BY ALL;

-- A NULL inserted into an EPHEMERAL column is still seen by the defaults.
CREATE TABLE nullable_06218 (e Int32 EPHEMERAL, t String DEFAULT toTypeName(e), y Int32 DEFAULT ifNull(e, 0) + 1) ENGINE = Memory;
INSERT INTO nullable_06218 (e) SELECT CAST(NULL AS Nullable(Int32));
INSERT INTO nullable_06218 (e) SELECT CAST(5 AS Nullable(Int32));
SELECT t, y FROM nullable_06218 ORDER BY ALL;

DROP TABLE mv_06218;
DROP TABLE src_06218;
DROP TABLE dst_06218;
DROP TABLE nullable_06218;
