-- A `Buffer` table flushes the columns that are `EPHEMERAL` in the destination, so the result is the same as of a direct `INSERT`.

-- A flush warns about converted and discarded columns.
SET send_logs_level = 'error';

DROP TABLE IF EXISTS buf, buf_unbuffered, buf_materialized, buf_only, dst, dst_only;

CREATE TABLE dst
(
    via String,
    e UInt32 EPHEMERAL,
    h UInt32 DEFAULT e + 1,
    t String DEFAULT toTypeName(e),
    m String MATERIALIZED toString(e)
)
ENGINE = Memory;

-- The type of `e` differs, so it has to be converted before the defaults read it.
CREATE TABLE buf (via String, e String, m String)
ENGINE = Buffer(currentDatabase(), dst, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

-- At most 0 rows: every block is written without buffering.
CREATE TABLE buf_unbuffered (via String, e String)
ENGINE = Buffer(currentDatabase(), dst, 1, 3600, 7200, 0, 0, 100000000, 200000000);

INSERT INTO dst (via, e) VALUES ('direct insert', 41);
INSERT INTO buf_unbuffered VALUES ('unbuffered', '41');
SELECT 'before the flush', count() FROM dst;

-- `m` is `MATERIALIZED` in the destination: the given value is discarded.
INSERT INTO buf VALUES ('flush', '41', 'given');
OPTIMIZE TABLE buf;

-- The `EPHEMERAL` column is the only common one.
CREATE TABLE dst_only (e String EPHEMERAL, h UInt64 DEFAULT length(e)) ENGINE = Memory;
CREATE TABLE buf_only (e String)
ENGINE = Buffer(currentDatabase(), dst_only, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

INSERT INTO buf_only VALUES ('hello_world');
OPTIMIZE TABLE buf_only;
SELECT 'only ephemeral', h FROM dst_only;

-- A `Buffer` table reads this setting when it is created. The given value of `m` is kept.
SET insert_allow_materialized_columns = 1;
CREATE TABLE buf_materialized (via String, e String, m String)
ENGINE = Buffer(currentDatabase(), dst, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

INSERT INTO buf_materialized VALUES ('flush, given m', '41', 'given');
OPTIMIZE TABLE buf_materialized;

SELECT via, h, t, m FROM dst ORDER BY via;

DROP TABLE buf, buf_unbuffered, buf_materialized, buf_only, dst, dst_only;
