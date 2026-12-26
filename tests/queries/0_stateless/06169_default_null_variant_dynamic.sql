DROP TABLE IF EXISTS default_null_variant_dynamic;

CREATE TABLE default_null_variant_dynamic
(
    id UInt8,
    v Variant(UInt64, String) DEFAULT NULL,
    d Dynamic DEFAULT NULL,
    n UInt64 DEFAULT NULL
) ENGINE = Memory;

INSERT INTO default_null_variant_dynamic (id) VALUES (1);
SELECT isNull(v), isNull(d), isNull(n), toTypeName(n) FROM default_null_variant_dynamic;

DROP TABLE default_null_variant_dynamic;
