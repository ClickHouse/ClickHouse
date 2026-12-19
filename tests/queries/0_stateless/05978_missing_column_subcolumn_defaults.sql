-- A `DEFAULT` that reads a subcolumn of a column added by `ALTER` is computed for an old part from the default
-- of that column, so the row of the old part and the newly inserted row agree.

DROP TABLE IF EXISTS missing_subcolumn_defaults;
CREATE TABLE missing_subcolumn_defaults (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO missing_subcolumn_defaults VALUES (1);

ALTER TABLE missing_subcolumn_defaults
    ADD COLUMN payload Tuple(note Nullable(String)),
    ADD COLUMN note_type String DEFAULT toTypeName(assumeNotNull(payload.note)),
    ADD COLUMN m Map(String, UInt8),
    ADD COLUMN keys_type String DEFAULT toTypeName(m.keys),
    ADD COLUMN j JSON(a UInt32),
    ADD COLUMN a_type String DEFAULT toTypeName(j.a),
    ADD COLUMN p Tuple(x UInt32) DEFAULT tuple(7),
    ADD COLUMN px UInt32 DEFAULT p.x;

INSERT INTO missing_subcolumn_defaults (id) VALUES (2);

SELECT id, note_type, keys_type, a_type, px FROM missing_subcolumn_defaults ORDER BY id;

DROP TABLE missing_subcolumn_defaults;

-- The values of subcolumns of the default of the added column, including a subcolumn that differs from the default
-- of its own type: `.null` of a `NULL` is 1.
DROP TABLE IF EXISTS missing_subcolumn_values;
CREATE TABLE missing_subcolumn_values (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO missing_subcolumn_values VALUES (1);

ALTER TABLE missing_subcolumn_values
    ADD COLUMN payload Tuple(note Nullable(String)),
    ADD COLUMN note_is_null UInt8 DEFAULT isNull(payload.note),
    ADD COLUMN m Map(String, UInt8),
    ADD COLUMN keys_count UInt64 DEFAULT length(m.keys),
    ADD COLUMN n Nullable(UInt32),
    ADD COLUMN n_null UInt8 DEFAULT n.null,
    ADD COLUMN j JSON(a UInt32),
    ADD COLUMN a_value UInt32 DEFAULT j.a;

SELECT id, note_is_null, keys_count, n_null, a_value FROM missing_subcolumn_values;

DROP TABLE missing_subcolumn_values;

-- A subcolumn of a lambda parameter is not a subcolumn of the table column with the same name: selecting `d` must not
-- evaluate the `DEFAULT` of the table column `p`, which fails on the stored value.
DROP TABLE IF EXISTS missing_subcolumn_lambda;
CREATE TABLE missing_subcolumn_lambda (id UInt32, raw String, num UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO missing_subcolumn_lambda VALUES (1, 'bad', 42);

ALTER TABLE missing_subcolumn_lambda
    ADD COLUMN p Tuple(x UInt32) DEFAULT tuple(toUInt32(raw)),
    ADD COLUMN d Array(UInt32) DEFAULT arrayMap(p -> p.x, [CAST((7,), 'Tuple(x UInt32)')]),
    ADD COLUMN q Tuple(x UInt32) DEFAULT tuple(num),
    ADD COLUMN qx UInt32 DEFAULT q.x;

-- `qx` reads a subcolumn of a missing column whose own `DEFAULT` reads the stored `num`.
SELECT id, d, qx FROM missing_subcolumn_lambda;

DROP TABLE missing_subcolumn_lambda;
