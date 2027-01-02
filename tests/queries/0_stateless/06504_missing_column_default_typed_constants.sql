DROP TABLE IF EXISTS typed_default_aliases;
CREATE TABLE typed_default_aliases (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO typed_default_aliases VALUES (1);
ALTER TABLE typed_default_aliases
    ADD COLUMN n UInt32,
    ADD COLUMN d UInt32 DEFAULT n + arraySum(arrayMap((x -> 42) AS f, [1])),
    ADD COLUMN e UInt32 DEFAULT arraySum(arrayMap(f AS defaultValueOfTypeName, [1]));

SELECT d, e FROM typed_default_aliases;
SELECT e, d FROM typed_default_aliases;
DROP TABLE typed_default_aliases;

DROP TABLE IF EXISTS typed_default_qbit;
CREATE TABLE typed_default_qbit (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO typed_default_qbit VALUES (1);
ALTER TABLE typed_default_qbit
    ADD COLUMN q Tuple(QBit(Int8, 8)),
    ADD COLUMN d String DEFAULT toTypeName(q),
    ADD COLUMN e UInt32 DEFAULT arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1]));

SELECT d FROM typed_default_qbit;
SELECT d, e FROM typed_default_qbit;
SELECT e, d FROM typed_default_qbit;
DROP TABLE typed_default_qbit;

DROP TABLE IF EXISTS typed_default_nullable;
CREATE TABLE typed_default_nullable (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO typed_default_nullable VALUES (1);
ALTER TABLE typed_default_nullable
    ADD COLUMN n Nullable(String),
    ADD COLUMN d String DEFAULT toTypeName(assumeNotNull(n)),
    ADD COLUMN fs FixedString(3),
    ADD COLUMN fs_len UInt64 DEFAULT length(fs),
    ADD COLUMN e UInt32 DEFAULT arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1]));

SELECT d, fs_len FROM typed_default_nullable;
SELECT d, fs_len, e FROM typed_default_nullable;
DROP TABLE typed_default_nullable;