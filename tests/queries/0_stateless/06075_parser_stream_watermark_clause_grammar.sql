-- The `STREAM` grammar documented in src/Parsers/ASTStreamSettings.h is
--   FROM t STREAM [BOUNDED] [UNORDERED] [CURSOR '{...}']
--                 [WATERMARK FOR <col> AS <expr> [IDLE TIMEOUT INTERVAL N SECOND]]
-- This test checks that every element the WATERMARK clause makes mandatory is
-- really required, element by element, which `parseWatermarkClause` in
-- src/Parsers/ParserStreamSettings.cpp decides. `formatQueryOrNull` runs the
-- parser of the server and returns NULL for a statement that does not parse,
-- so each row states whether a shape is accepted without reading the exception.
-- An idle timeout above the range of Int64 milliseconds is left out on purpose:
-- it becomes negative and the formatter then drops the whole clause, which is a
-- known defect, https://github.com/ClickHouse/ClickHouse/issues/138687

-- `FOR` is mandatory.
SELECT 'no FOR', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK ts AS ts') IS NULL;

-- The time attribute is an identifier, not a literal.
SELECT 'time attribute is a literal', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK FOR 1 AS ts') IS NULL;

-- `AS` is mandatory ...
SELECT 'no AS', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK FOR ts ts') IS NULL;

-- ... and it needs an expression.
SELECT 'AS without an expression', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK FOR ts AS') IS NULL;

-- The optional idle timeout is spelled `IDLE TIMEOUT INTERVAL <N> <kind>`: the
-- `INTERVAL` keyword is not optional ...
SELECT 'IDLE TIMEOUT without INTERVAL', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT 1 SECOND') IS NULL;

-- ... the number of units is an unsigned integer ...
SELECT 'negative number of interval units', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL -1 SECOND') IS NULL;

-- ... and the unit is one of the kinds of `parseIntervalKind`
-- (src/Parsers/parseIntervalKind.cpp).
SELECT 'unknown interval kind', formatQueryOrNull('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 1 PARSEC') IS NULL;

-- The documented shape is accepted, with an expression over the time attribute.
-- `INTERVAL 5 SECOND` is the sugar for the function `toIntervalSecond(5)`, which
-- is how the expression formats back.
SELECT formatQuerySingleLine('SELECT * FROM t STREAM WATERMARK FOR ts AS ts - INTERVAL 5 SECOND');

-- With the idle timeout. `WatermarkSettings::idle_timeout` is a
-- `std::chrono::milliseconds` (src/Core/Streaming/Settings.h), and
-- `formatWatermark` in src/Parsers/ASTStreamSettings.cpp prints that number of
-- milliseconds, so `INTERVAL 1 SECOND` formats back as `INTERVAL 1000 MILLISECOND`.
SELECT formatQuerySingleLine('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 1 SECOND');
