-- Tags: no-replicated-database, no-shared-merge-tree
-- The compatibility mode is only supported for non-replicated tables.
DROP TABLE IF EXISTS modulo_compat_ddl;
DROP VIEW IF EXISTS modulo_compat_mv;

-- The legacy remainder is 5. Re-evaluating it as -1 during metadata validation would give an invalid scale of 255.
CREATE TABLE modulo_compat_ddl (n UInt8)
ENGINE = MergeTree
ORDER BY toDecimal32(n, toUInt8(modulo(toInt32(-1), toUInt32(10))))
SETTINGS use_pre_26_9_modulo_for_sorting_key = 1;

INSERT INTO modulo_compat_ddl VALUES (1);
ALTER TABLE modulo_compat_ddl COMMENT COLUMN n 'updated';
-- Relaxed type checks rebuild the keys in the stricter mode used on reload.
ALTER TABLE modulo_compat_ddl COMMENT COLUMN n 'variant' SETTINGS variant_throw_on_type_mismatch = 0;
ALTER TABLE modulo_compat_ddl COMMENT COLUMN n 'dynamic' SETTINGS dynamic_throw_on_type_mismatch = 0;
ALTER TABLE modulo_compat_ddl MODIFY SETTING use_pre_26_9_modulo_for_sorting_key = 1;
DETACH TABLE modulo_compat_ddl SYNC;
ATTACH TABLE modulo_compat_ddl;
ALTER TABLE modulo_compat_ddl MODIFY SETTING use_pre_26_9_modulo_for_sorting_key = 1;
ALTER TABLE modulo_compat_ddl MODIFY SETTING use_pre_26_9_modulo_for_sorting_key = 0; -- { serverError READONLY_SETTING }
ALTER TABLE modulo_compat_ddl RESET SETTING use_pre_26_9_modulo_for_sorting_key; -- { serverError READONLY_SETTING }

CREATE MATERIALIZED VIEW modulo_compat_mv (n UInt8)
ENGINE = MergeTree
PRIMARY KEY toDecimal32(n, toUInt8(modulo(toInt32(-1), toUInt32(10))))
SETTINGS use_pre_26_9_modulo_for_sorting_key = 1
AS SELECT n FROM modulo_compat_ddl;
INSERT INTO modulo_compat_ddl VALUES (2);
-- A comment change rebuilds the view's primary key, which must keep the pinned mode on reload.
ALTER TABLE modulo_compat_mv MODIFY COMMENT 'updated';
DETACH TABLE modulo_compat_mv SYNC;
ATTACH TABLE modulo_compat_mv;
INSERT INTO modulo_compat_ddl VALUES (3);
SELECT n FROM modulo_compat_mv ORDER BY n;
SELECT n FROM modulo_compat_ddl ORDER BY n;

DROP VIEW modulo_compat_mv;
DROP TABLE modulo_compat_ddl;
