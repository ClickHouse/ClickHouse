SET insert_null_as_default = 1;
SET prefer_column_name_to_alias = 1;

CREATE TEMPORARY TABLE null_default_dependency
(
    p UInt64 DEFAULT 5,
    d UInt64 DEFAULT p,
    m UInt64 MATERIALIZED d + p
);

INSERT INTO null_default_dependency (p) SELECT arrayJoin([NULL, toUInt64(7)]);
SELECT p, d, m FROM null_default_dependency ORDER BY p;

-- The change to default resolution must not affect user queries.
SELECT toUInt8(getSetting('prefer_column_name_to_alias'));

SET prefer_column_name_to_alias = 0;
INSERT INTO null_default_dependency (p) SELECT CAST(NULL, 'Nullable(UInt64)');
SELECT p, d, m FROM null_default_dependency ORDER BY p;
