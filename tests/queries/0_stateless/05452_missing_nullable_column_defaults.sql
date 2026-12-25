DROP TABLE IF EXISTS missing_nullable_defaults;
CREATE TABLE missing_nullable_defaults (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO missing_nullable_defaults VALUES (1), (2);

ALTER TABLE missing_nullable_defaults
    ADD COLUMN text Nullable(String),
    ADD COLUMN text_type String DEFAULT toTypeName(assumeNotNull(text)),
    ADD COLUMN number Nullable(UInt32),
    ADD COLUMN number_type String DEFAULT toTypeName(assumeNotNull(number)),
    ADD COLUMN lc_text LowCardinality(Nullable(String)),
    ADD COLUMN lc_type String DEFAULT toTypeName(assumeNotNull(lc_text)),
    ADD COLUMN json_value String DEFAULT JSONExtract(assumeNotNull(text), 'class', 'String');

SELECT id, text_type, number_type, lc_type FROM missing_nullable_defaults ORDER BY id;
SELECT id, json_value = JSONExtract(assumeNotNull(CAST(NULL AS Nullable(String))), 'class', 'String') AS matches_typed_null
FROM missing_nullable_defaults ORDER BY id;

INSERT INTO missing_nullable_defaults (id, text, number, lc_text) VALUES
    (3, '{"class":"Mage"}', 7, 'stored'),
    (4, NULL, NULL, NULL);

SELECT id, text_type, number_type, lc_type FROM missing_nullable_defaults WHERE id >= 3 ORDER BY id;
SELECT id, json_value FROM missing_nullable_defaults WHERE id = 3;
SELECT id, json_value = JSONExtract(assumeNotNull(CAST(NULL AS Nullable(String))), 'class', 'String') AS matches_typed_null
FROM missing_nullable_defaults WHERE id = 4;

DROP TABLE missing_nullable_defaults;

-- The same for the types that are not `Nullable`: the row of the old part and the newly inserted row must agree.
DROP TABLE IF EXISTS missing_typed_defaults;
CREATE TABLE missing_typed_defaults (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO missing_typed_defaults VALUES (1);

ALTER TABLE missing_typed_defaults
    ADD COLUMN fs FixedString(3),
    ADD COLUMN fs_len UInt64 DEFAULT length(fs),
    ADD COLUMN arr Array(UInt32),
    ADD COLUMN arr_type String DEFAULT toTypeName(arr),
    ADD COLUMN d Date,
    ADD COLUMN d_str String DEFAULT toString(d),
    ADD COLUMN dt DateTime64(3, 'UTC'),
    ADD COLUMN dt_str String DEFAULT toString(dt),
    ADD COLUMN e Enum8('a' = 1, 'b' = 2),
    ADD COLUMN e_str String DEFAULT toString(e),
    ADD COLUMN m Map(String, UInt8),
    ADD COLUMN m_type String DEFAULT toTypeName(m),
    ADD COLUMN q QBit(Int8, 8),
    ADD COLUMN q_type String DEFAULT toTypeName(q),
    ADD COLUMN tq Tuple(QBit(Int8, 8)),
    ADD COLUMN tq_type String DEFAULT toTypeName(tq);

INSERT INTO missing_typed_defaults (id) VALUES (2);

SELECT id, fs_len, arr_type, d_str, dt_str, e_str, m_type, q_type, tq_type FROM missing_typed_defaults ORDER BY id;

DROP TABLE missing_typed_defaults;
