-- Tags: no-fasttest
-- no-fasttest: the ORC format is not included in the fast test
-- A flattened subcolumn of a top-level column whose own name has a dot (`d.e.a` of the struct `d.e`) is read from that column.

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_05896.orc', 'ORC') SELECT
    number AS id,
    tuple(toInt32(10 + number), tuple(toInt32(20 + number)), toInt32(30 + number))::Tuple(a Int32, b Tuple(c Int32), `f.g` Int32) AS `d.e`,
    [tuple(toInt32(number), 'p'), tuple(toInt32(number + 1), 'q')]::Array(Tuple(x Int32, y String)) AS `n.m`,
    [tuple(toDate32('2200-01-01'))]::Array(Tuple(t Date32)) AS `l.q`
FROM numbers(2);

SELECT 'struct', id, `d.e.a` FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `d.e.a` Int32') ORDER BY id;
SELECT 'nested', id, `d.e.b.c`, `d.e.f.g` FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `d.e.b.c` Int32, `d.e.f.g` Int32') ORDER BY id;
SELECT 'list', id, `n.m.x`, `n.m.y` FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `n.m.x` Array(Int32), `n.m.y` Array(String)') ORDER BY id;
SELECT 'filter', id FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `d.e.a` Int32') WHERE `d.e.a` = 11;
SELECT 'case-insensitive', id, `D.E.A` FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `D.E.A` Int32') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT 'with the struct', id, `d.e`, `d.e.a` FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `d.e` Tuple(a Int32, b Tuple(c Int32), `f.g` Int32), `d.e.a` Int32') ORDER BY id;
SELECT 'no missing columns', id, `d.e.a` FROM file(currentDatabase() || '_05896.orc', 'ORC', 'id UInt64, `d.e.a` Int32') ORDER BY id SETTINGS input_format_orc_allow_missing_columns = 0;
SELECT * FROM file(currentDatabase() || '_05896.orc', 'ORC', '`l.q.t` Array(DateTime(\'UTC\'))'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- The shortest prefix that is a column with the requested subcolumn is read, whatever the order of the columns in the file.
INSERT INTO FUNCTION file(currentDatabase() || '_05896_prefixes.orc', 'ORC') SELECT
    number AS id,
    tuple(toInt32(100 + number))::Tuple(s Int32) AS `q.r`,
    tuple(tuple(toInt32(200 + number)))::Tuple(r Tuple(s Int32)) AS q,
    tuple(toInt32(300 + number))::Tuple(t Int32) AS `u.v.w`,
    tuple(tuple(toInt32(400 + number)))::Tuple(w Tuple(t Int32)) AS `u.v`,
    toInt32(500 + number) AS a,
    tuple(toInt32(600 + number))::Tuple(c Int32) AS `a.b`,
    tuple(toInt32(700 + number))::Tuple(y Int32) AS x,
    tuple(toInt32(800 + number))::Tuple(z Int32) AS `x.y`
FROM numbers(2);

SELECT 'two prefixes', id, `q.r.s`, `u.v.w.t` FROM file(currentDatabase() || '_05896_prefixes.orc', 'ORC', 'id UInt64, `q.r.s` Int32, `u.v.w.t` Int32') ORDER BY id;
SELECT 'two prefixes, filter', id FROM file(currentDatabase() || '_05896_prefixes.orc', 'ORC', 'id UInt64, `q.r.s` Int32, `u.v.w.t` Int32') WHERE `q.r.s` = 201 AND `u.v.w.t` = 401;
SELECT 'without the subcolumn', id, `a.b.c`, `x.y.z` FROM file(currentDatabase() || '_05896_prefixes.orc', 'ORC', 'id UInt64, `a.b.c` Int32, `x.y.z` Int32') ORDER BY id;
SELECT 'read too', id, a, `a.b.c`, x, `x.y.z` FROM file(currentDatabase() || '_05896_prefixes.orc', 'ORC', 'id UInt64, a Int32, `a.b.c` Int32, x Tuple(y Int32), `x.y.z` Int32') ORDER BY id;

-- The filter on the longer prefix is pushed down: `indexHint` alone leaves no rows.
SELECT 'pushed down', count() FROM file(currentDatabase() || '_05896_prefixes.orc', 'ORC', 'id UInt64, `a.b.c` Int32') WHERE indexHint(`a.b.c` = 1) SETTINGS input_format_orc_filter_push_down = 1;

-- A subcolumn that is not a field, such as the sizes of a list, counts too: the filter is not pushed down to the field of the longer prefix.
INSERT INTO FUNCTION file(currentDatabase() || '_05896_sizes.orc', 'ORC') SELECT
    tuple([1, 2])::Tuple(m Array(Int32)) AS g,
    tuple(7)::Tuple(size0 Int64) AS `g.m`,
    tuple(7)::Tuple(size0 Int64) AS `h.m`,
    tuple([1, 2])::Tuple(m Array(Int32)) AS h;

SELECT 'sizes', g, `g.m.size0` FROM file(currentDatabase() || '_05896_sizes.orc', 'ORC', 'g Tuple(m Array(Int32)), `g.m.size0` Int64') WHERE `g.m.size0` = 2 SETTINGS input_format_orc_filter_push_down = 1;
SELECT 'sizes', h, `h.m.size0` FROM file(currentDatabase() || '_05896_sizes.orc', 'ORC', 'h Tuple(m Array(Int32)), `h.m.size0` Int64') WHERE `h.m.size0` = 2 SETTINGS input_format_orc_filter_push_down = 1;
