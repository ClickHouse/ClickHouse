-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds
-- A top-level column named like the dotted path of a field of another top-level column (`a.x` and the field `x` of the
-- struct `a`) is decoded with its own requested type only, and that field with none of it.

SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06158_a.vortex', 'Vortex')
    SELECT tuple(toDate32('2200-01-01'), 7)::Tuple(x Date32, y Int32) AS a, toDate32('2000-01-01') AS `a.x`;
SELECT * FROM file(currentDatabase() || '_06158_a.vortex', 'Vortex', '`a.x` DateTime(\'UTC\')');
SELECT * FROM file(currentDatabase() || '_06158_a.vortex', 'Vortex', '`a.x` DateTime(\'UTC\'), `a.y` Int32');

INSERT INTO FUNCTION file(currentDatabase() || '_06158_q1.vortex', 'Vortex')
    SELECT tuple(tuple(toDate32('2200-01-01')))::Tuple(r Tuple(s Date32)) AS q, tuple(toDate32('2000-01-01'))::Tuple(s Date32) AS `q.r`;
SELECT * FROM file(currentDatabase() || '_06158_q1.vortex', 'Vortex', '`q.r` Tuple(s DateTime(\'UTC\')), `q.r.s` Date32');

INSERT INTO FUNCTION file(currentDatabase() || '_06158_q3.vortex', 'Vortex')
    SELECT tuple(tuple(toDate32('2000-01-01')))::Tuple(r Tuple(s Date32)) AS q, tuple(toDate32('2200-01-01'), 5)::Tuple(s Date32, t Int32) AS `q.r`;
SELECT * FROM file(currentDatabase() || '_06158_q3.vortex', 'Vortex', '`q.r` Tuple(t Int32), `q.r.s` DateTime(\'UTC\')');

INSERT INTO FUNCTION file(currentDatabase() || '_06158_q4.vortex', 'Vortex')
    SELECT tuple(tuple(toDate32('2200-01-01')))::Tuple(r Tuple(s Date32)) AS q, tuple('whole')::Tuple(s String) AS `q.r`;
SELECT * FROM file(currentDatabase() || '_06158_q4.vortex', 'Vortex', '`q.r.s` DateTime(\'UTC\')'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT * FROM file(currentDatabase() || '_06158_q4.vortex', 'Vortex', '`q.r` Tuple(s String), `q.r.s` DateTime(\'UTC\')'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- A subcolumn of a top-level field with a dot in its name: `a.b.c` is read from the shortest prefix that has it.
INSERT INTO FUNCTION file(currentDatabase() || '_06158_p1.vortex', 'Vortex')
    SELECT tuple(toDate32('2200-01-01'))::Tuple(c Date32) AS `a.b`;
SELECT * FROM file(currentDatabase() || '_06158_p1.vortex', 'Vortex', '`a.b.c` DateTime(\'UTC\')'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT * FROM file(currentDatabase() || '_06158_p1.vortex', 'Vortex', '`A.B.C` DateTime(\'UTC\')') SETTINGS input_format_arrow_case_insensitive_column_matching = 1; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

INSERT INTO FUNCTION file(currentDatabase() || '_06158_p2.vortex', 'Vortex')
    SELECT 7::UInt8 AS a, tuple(toDate32('2200-01-01'))::Tuple(c Date32) AS `a.b`;
SELECT * FROM file(currentDatabase() || '_06158_p2.vortex', 'Vortex', '`a.b.c` DateTime(\'UTC\')'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

INSERT INTO FUNCTION file(currentDatabase() || '_06158_p3.vortex', 'Vortex')
    SELECT tuple(tuple(toDate32('2000-01-01')))::Tuple(b Tuple(c Date32)) AS a, tuple(toDate32('2200-01-01'))::Tuple(c Date32) AS `a.b`;
SELECT * FROM file(currentDatabase() || '_06158_p3.vortex', 'Vortex', '`a.b.c` DateTime(\'UTC\')');

-- A `Map` has the subcolumns `keys` and `values`: `m.value.c` is read from `m.value`, `m.values.c` from `m`.
INSERT INTO FUNCTION file(currentDatabase() || '_06158_p4.vortex', 'Vortex')
    SELECT map('k', tuple(toDate32('2000-01-01'))::Tuple(c Date32)) AS m, tuple(toDate32('2200-01-01'))::Tuple(c Date32) AS `m.value`;
SELECT * FROM file(currentDatabase() || '_06158_p4.vortex', 'Vortex', '`m.value.c` DateTime(\'UTC\')'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT * FROM file(currentDatabase() || '_06158_p4.vortex', 'Vortex', '`m.values.c` Array(DateTime(\'UTC\'))');
