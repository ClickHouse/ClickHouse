-- Tags: no-fasttest
-- no-fasttest: ORC is not in the fast test build

SET engine_file_truncate_on_insert = 1;

-- A whole struct and one of its fields, requested with different types.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_y.orc', ORC) SELECT tuple(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC'), tuple(toDate32('2020-01-01'), toDateTime64('2300-01-01 00:00:00.5', 3, 'UTC')))::Tuple(y DateTime64(3, 'UTC'), x Tuple(a Date32, b DateTime64(3, 'UTC'))) AS s;
SELECT * FROM file(currentDatabase() || '_06155_y.orc', ORC, '`s.y` DateTime64(3, \'UTC\'), `s.x` Tuple(a Int32, b DateTime64(3, \'UTC\')), `s.x.a` DateTime(\'UTC\')');
SELECT * FROM file(currentDatabase() || '_06155_y.orc', ORC, '`s.x.a` DateTime(\'UTC\'), `s.x` Tuple(a Int32, b DateTime64(3, \'UTC\'))');

-- A whole list of structs, an element of it and its size.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_l.orc', ORC) SELECT tuple([tuple(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC'))])::Tuple(l Array(Tuple(t DateTime64(3, 'UTC')))) AS s;
SELECT * FROM file(currentDatabase() || '_06155_l.orc', ORC, '`s.l.size0` UInt32, `s.l.t` Array(DateTime64(6, \'UTC\')), `s.l` Array(Tuple(t DateTime64(3, \'UTC\')))');

-- One element of a top-level list of structs under two spellings.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_r.orc', ORC) SELECT [tuple(toDate32('2020-01-01'))]::Array(Tuple(a Date32)) AS l;
SELECT * FROM file(currentDatabase() || '_06155_r.orc', ORC, '`l.a` Array(Int32), `l.A` Array(DateTime(\'UTC\'))') SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_06155_r.orc', ORC, '`l.A` Array(DateTime(\'UTC\')), `l.a` Array(Int32)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- One field of a struct under two spellings.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_c.orc', ORC) SELECT tuple(toDate32('2200-01-01'))::Tuple(a Date32) AS S;
SELECT * FROM file(currentDatabase() || '_06155_c.orc', ORC, '`S.a` Int32, `S.A` DateTime(\'UTC\')') SETTINGS input_format_orc_case_insensitive_column_matching = 1, date_time_overflow_behavior = 'saturate';
SELECT * FROM file(currentDatabase() || '_06155_c.orc', ORC, '`S.a` Int32, `S.A` DateTime(\'UTC\')') SETTINGS input_format_orc_case_insensitive_column_matching = 1, date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- `null` is the null map of a struct that has a field `Null`, with and without NULL rows, and next to a whole request.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_n.orc', ORC) SELECT number AS id, [CAST(tuple(7), 'Tuple(`Null` UInt8)'), NULL][number + 1] AS d, CAST(tuple(number + 7), 'Nullable(Tuple(`Null` UInt8))') AS e, tuple(tuple(number + 7), tuple(tuple(number + 7)), [tuple(number + 7)])::Tuple(t Tuple(`Null` UInt8), x Tuple(y Tuple(`Null` UInt8)), l Array(Tuple(`Null` UInt8))) AS s FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_06155_n.orc', ORC, 'id UInt64, `d.null` UInt8, `e.null` UInt8') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_06155_n.orc', ORC, 'id UInt64, `d.null` UInt8, `d.Null` UInt8, `e.null` UInt8, `e.Null` UInt8') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_06155_n.orc', ORC, 'id UInt64, `s.t` Tuple(`Null` UInt8), `s.t.null` UInt8') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_06155_n.orc', ORC, 'id UInt64, `s.x` Tuple(y Tuple(`Null` UInt8)), `s.x.y.null` UInt8') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
SELECT * FROM file(currentDatabase() || '_06155_n.orc', ORC, 'id UInt64, `s.l` Array(Tuple(`Null` UInt8)), `s.l.null` Array(UInt8)') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- A whole field that is not a struct, next to its null map.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_p.orc', ORC) SELECT tuple(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC'))::Tuple(p DateTime64(3, 'UTC')) AS s;
SELECT * FROM file(currentDatabase() || '_06155_p.orc', ORC, '`s.p` Nullable(DateTime64(3, \'UTC\')), `s.p.null` UInt8');

-- A field with a dot in its name, next to the field that its name starts with.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_d.orc', ORC) SELECT tuple(1, tuple(101))::Tuple(`a.b` UInt32, a Tuple(b UInt32)) AS c0;
SELECT * FROM file(currentDatabase() || '_06155_d.orc', ORC, '`c0.a.b` UInt32, `c0.a` Tuple(b UInt32)');

-- A field with a dot in its name after the field that its name starts with, which the path takes, next to a whole request.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_e.orc', ORC) SELECT tuple(tuple(toDate32('2020-01-01')), toDate32('2100-01-01'))::Tuple(a Tuple(b Date32), `a.b` Date32) AS c0;
SELECT * FROM file(currentDatabase() || '_06155_e.orc', ORC, 'c0 Tuple(a Tuple(b Date32), `a.b` Date32), `c0.a` Tuple(b Int32), `c0.a.b` DateTime(\'UTC\')');

-- A field with a dot in its name that matches only case-insensitively, next to the field that matches exactly.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_f.orc', ORC) SELECT tuple(toDate32('2100-01-01'), tuple(toDate32('2020-01-01')))::Tuple(`A.b` Date32, a Tuple(b Date32)) AS c0;
SELECT * FROM file(currentDatabase() || '_06155_f.orc', ORC, '`c0.A.b` Date32, `c0.a` Tuple(b Int32), `c0.a.b` DateTime(\'UTC\')') SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- A whole field that holds a union of structs, next to the union requested with fewer fields of the struct.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_u.orc', ORC) SELECT tuple(tuple(CAST(CAST(tuple(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), toDateTime64('2300-01-01 00:00:00', 3, 'UTC')), 'Tuple(a DateTime64(3, \'UTC\'), b DateTime64(3, \'UTC\'))'), 'Variant(Tuple(a DateTime64(3, \'UTC\'), b DateTime64(3, \'UTC\')), String)')))::Tuple(x Tuple(u Variant(Tuple(a DateTime64(3, 'UTC'), b DateTime64(3, 'UTC')), String))) AS s;
SELECT * FROM file(currentDatabase() || '_06155_u.orc', ORC, '`s.x` Tuple(u Variant(Tuple(a DateTime64(3, \'UTC\'), b DateTime64(3, \'UTC\')), String)), `s.x.u` Variant(Tuple(a DateTime64(3, \'UTC\')), String)');

-- A whole field requested with fewer fields, next to a field that it does not name, in a struct and in a list.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_w.orc', ORC) SELECT tuple(tuple(toInt32(7), toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')))::Tuple(x Tuple(a Int32, b DateTime64(3, 'UTC'))) AS s;
SELECT * FROM file(currentDatabase() || '_06155_w.orc', ORC, '`s.x` Tuple(a Int32), `s.x.b` DateTime64(3, \'UTC\')');
INSERT INTO FUNCTION file(currentDatabase() || '_06155_a.orc', ORC) SELECT tuple([tuple(toInt32(7), toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC'))])::Tuple(l Array(Tuple(a Int32, b DateTime64(3, 'UTC')))) AS s;
SELECT * FROM file(currentDatabase() || '_06155_a.orc', ORC, '`s.l` Array(Tuple(a Int32)), `s.l.b` Array(DateTime64(3, \'UTC\'))');

-- `null` is the null map of a struct whose field `Null` holds a timestamp after 2262.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_z.orc', ORC) SELECT number AS id, [CAST(tuple(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')), 'Tuple(`Null` DateTime64(3, \'UTC\'))'), NULL][number + 1] AS d FROM numbers(2);
SELECT * FROM file(currentDatabase() || '_06155_z.orc', ORC, 'id UInt64, `d.null` UInt8') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- One union field under two spellings that name different fields of its struct.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_v.orc', ORC) SELECT tuple(CAST(CAST(tuple(toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), toDateTime64('2300-01-01 00:00:00', 3, 'UTC')), 'Tuple(a DateTime64(3, \'UTC\'), b DateTime64(3, \'UTC\'))'), 'Variant(Tuple(a DateTime64(3, \'UTC\'), b DateTime64(3, \'UTC\')), String)'))::Tuple(u Variant(Tuple(a DateTime64(3, 'UTC'), b DateTime64(3, 'UTC')), String)) AS s;
SELECT * FROM file(currentDatabase() || '_06155_v.orc', ORC, '`s.u` Variant(Tuple(a DateTime64(3, \'UTC\')), String), `s.U` Variant(Tuple(b DateTime64(3, \'UTC\')), String)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- Two fields of one struct field, requested under two spellings of that field.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_s.orc', ORC) SELECT tuple(tuple(1, 2))::Tuple(a Tuple(x UInt32, y UInt32)) AS s;
SELECT * FROM file(currentDatabase() || '_06155_s.orc', ORC, '`s.a.x` UInt32, `s.A.y` UInt32') SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- A whole field requested as an unnamed tuple with fewer elements, next to a field after them.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_t.orc', ORC) SELECT tuple(tuple(1, 2))::Tuple(x Tuple(a UInt32, b UInt32)) AS s;
SELECT * FROM file(currentDatabase() || '_06155_t.orc', ORC, '`s.x` Tuple(UInt32), `s.x.b` UInt32');

-- A column of the file whose name is the path of a struct field, next to that struct field.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_k.orc', ORC) SELECT tuple(tuple(toDateTime64('2300-01-01 00:00:00.123', 3, 'UTC')))::Tuple(a Tuple(x DateTime64(3, 'UTC'))) AS s, toUInt8(7) AS `s.a.x`;
SELECT * FROM file(currentDatabase() || '_06155_k.orc', ORC, '`s.a` Tuple(x DateTime64(3, \'UTC\')), `s.a.x` UInt8');
SELECT * FROM file(currentDatabase() || '_06155_k.orc', ORC, '`s.a` Tuple(x DateTime64(3, \'UTC\')), `s.A.X` UInt8') SETTINGS input_format_orc_case_insensitive_column_matching = 1;

-- A whole column requested with fewer fields, next to a field that it does not name, and next to a request with fewer fields.
INSERT INTO FUNCTION file(currentDatabase() || '_06155_g.orc', ORC) SELECT tuple(7, toDateTime64('2290-01-01 00:00:00.123', 3, 'UTC'))::Tuple(a UInt32, b DateTime64(3, 'UTC')) AS s, [tuple(7, toDateTime64('2290-01-01 00:00:00.123', 3, 'UTC'), tuple(8))]::Array(Tuple(a UInt32, b DateTime64(3, 'UTC'), c Tuple(x UInt32))) AS l;
SELECT * FROM file(currentDatabase() || '_06155_g.orc', ORC, 's Tuple(a UInt32), `s.b` DateTime64(3, \'UTC\')');
SELECT * FROM file(currentDatabase() || '_06155_g.orc', ORC, '`s.b` DateTime64(3, \'UTC\'), s Tuple(UInt32)');
SELECT * FROM file(currentDatabase() || '_06155_g.orc', ORC, 'l Array(Tuple(a UInt32)), `l.b` Array(DateTime64(3, \'UTC\'))');
SELECT * FROM file(currentDatabase() || '_06155_g.orc', ORC, '`l.a` Array(UInt32), l Array(Tuple(a UInt32, b DateTime64(3, \'UTC\')))');
SELECT * FROM file(currentDatabase() || '_06155_g.orc', ORC, '`l.a` Array(UInt32), `l.c.x` Array(UInt32)');
