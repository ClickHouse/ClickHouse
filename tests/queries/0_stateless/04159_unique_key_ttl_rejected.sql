-- Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-object-storage, no-s3-storage
-- UNIQUE KEY + TTL is rejected on every entry path, a full-definition ATTACH included.
-- no-parallel: case 2 ATTACHes a fixed UUID, which collides across concurrent runs.

SET enable_unique_key = 1;

-- 1. CREATE and ALTER: red if a CREATE or an ALTER stops refusing TTL.
DROP TABLE IF EXISTS uk_ttl;

CREATE TABLE uk_ttl (id UInt64, d Date, v String)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id)
TTL d + INTERVAL 1 DAY; -- { serverError SUPPORT_IS_DISABLED }

CREATE TABLE uk_ttl (id UInt64, d Date, v String TTL d + INTERVAL 1 DAY)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id); -- { serverError SUPPORT_IS_DISABLED }

CREATE TABLE uk_ttl (id UInt64, d Date, v String)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id);

ALTER TABLE uk_ttl MODIFY TTL d + INTERVAL 1 DAY; -- { serverError SUPPORT_IS_DISABLED }

ALTER TABLE uk_ttl ADD COLUMN w String TTL d + INTERVAL 1 DAY; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE uk_ttl MODIFY COLUMN v String TTL d + INTERVAL 1 DAY; -- { serverError SUPPORT_IS_DISABLED }

ALTER TABLE uk_ttl ADD COLUMN w String;
-- A change of a default expression needs a mutation by default, see `freeze_column_defaults_on_alter`.
ALTER TABLE uk_ttl MODIFY COLUMN w String DEFAULT 'w' SETTINGS freeze_column_defaults_on_alter = 0;

DROP TABLE uk_ttl;

-- 2. ATTACH: red if a full-definition ATTACH stops being rejected like CREATE. A stored UNIQUE KEY + TTL table
-- still loads, see `unique_key_ttl_stored_definition`. Fixed UUID for the Atomic database engine (cf. 04046).
ATTACH TABLE uk_ttl_attach UUID '00000000-0000-0000-0000-000000004159'
(id UInt64, d Date, v String)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id)
TTL d + INTERVAL 1 DAY; -- { serverError SUPPORT_IS_DISABLED }

-- 3. plain table: red if the TTL refusal applies to a table without UNIQUE KEY.
DROP TABLE IF EXISTS plain_ttl;
CREATE TABLE plain_ttl (id UInt64, d Date) ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY;
DROP TABLE plain_ttl;

SELECT 'ok' AS step;
