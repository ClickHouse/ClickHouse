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

-- A NULL inserted into a non-Nullable EPHEMERAL column is replaced by its default (`insert_null_as_default`), as with INSERT VALUES.
CREATE TABLE nullable_06218 (e Int32 EPHEMERAL, t String DEFAULT toTypeName(e), y Int32 DEFAULT ifNull(e, 0) + 1) ENGINE = Memory;
INSERT INTO nullable_06218 (e) SELECT CAST(NULL AS Nullable(Int32));
INSERT INTO nullable_06218 (e) SELECT CAST(5 AS Nullable(Int32));
SELECT t, y FROM nullable_06218 ORDER BY ALL;

-- A string that is not a number is still an error, and is not taken for a NULL; a NULL is replaced by the default.
CREATE TABLE nsrc_06218 (a Nullable(String)) ENGINE = Memory;
CREATE TABLE ndst_06218 (e Int32 EPHEMERAL, y Int32 DEFAULT ifNull(e, -1)) ENGINE = Memory;
CREATE MATERIALIZED VIEW nmv_06218 TO ndst_06218 AS SELECT a AS e FROM nsrc_06218;
INSERT INTO nmv_06218 (e) SELECT CAST('bad' AS Nullable(String)) SETTINGS insert_null_as_default = 1; -- { serverError CANNOT_PARSE_TEXT }
INSERT INTO nmv_06218 (e) SELECT CAST(NULL AS Nullable(String)) SETTINGS insert_null_as_default = 1;
SELECT y FROM ndst_06218;

-- The declared time zone and `Bool` are kept, although the types are equal to the ones of the view query.
CREATE TABLE tsrc_06218 (a DateTime('UTC'), b UInt8) ENGINE = Memory;
CREATE TABLE tdst_06218
(
    via String,
    e DateTime('Asia/Tokyo') EPHEMERAL,
    b Bool EPHEMERAL,
    h UInt8 DEFAULT toHour(e),
    t String DEFAULT toTypeName(b)
) ENGINE = Memory;
CREATE MATERIALIZED VIEW tmv_06218 TO tdst_06218 AS SELECT 'view' AS via, a AS e, b FROM tsrc_06218;
INSERT INTO tmv_06218 (via, e, b) VALUES ('view', '2026-01-01 00:00:00', 1);
INSERT INTO tdst_06218 (via, e, b) VALUES ('target', '2026-01-01 09:00:00', 1);
SELECT via, h, t FROM tdst_06218 ORDER BY via;

DROP TABLE nmv_06218;
DROP TABLE nsrc_06218;
DROP TABLE ndst_06218;
DROP TABLE tmv_06218;
DROP TABLE tsrc_06218;
DROP TABLE tdst_06218;
DROP TABLE mv_06218;
DROP TABLE src_06218;
DROP TABLE dst_06218;
DROP TABLE nullable_06218;
