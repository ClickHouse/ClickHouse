-- With shared offsets a Nested member named `size0` takes the name of the group's array sizes, so it is
-- rejected on every fresh definition. `CREATE` and `ALTER` are covered in 04936; this checks that an
-- explicit `ATTACH` with a structure is rejected too. A table loaded from existing metadata at server
-- start is not a fresh definition and still attaches (with an error logged), so the server comes up after
-- an upgrade; that path is not reproducible in a stateless test.
SET allow_deprecated_database_ordinary = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
-- A full ATTACH with a structure needs a UUID in an Atomic database, so use an Ordinary one.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;

ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_wide (`n.size0` Array(UInt64), `n.x` Array(String))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0; -- { serverError BAD_ARGUMENTS }
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_compact (`n.size0` Array(UInt64), `n.x` Array(String))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = '10G'; -- { serverError BAD_ARGUMENTS }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
