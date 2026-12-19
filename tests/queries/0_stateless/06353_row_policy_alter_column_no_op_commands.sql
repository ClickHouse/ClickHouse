-- Tags: no-replicated-database, no-tsan
-- no-replicated-database: that configuration replaces the user directories, so there is no `memory` storage.
-- no-tsan: the filter below nests 550 levels, past an AST depth of 1000; the thread sanitizer needs more stack per level of the format recursion than the stack-size guard of a server thread allows.

-- an alter that mixes column commands without effect with a real one, next to a row policy of the table
-- IF NOT EXISTS and IF EXISTS leave a column command without effect: docs/reference/statements/alter/column.mdx
-- such a command neither removes nor creates a column, and a filter that cannot be parsed back stops the
-- alter instead of widening the policy: src/Interpreters/Access/RowPolicyAlterColumns.cpp:112, 121, 148

CREATE TABLE ti (id UInt32, keep UInt32, guarded UInt32) ENGINE = Memory;
INSERT INTO ti VALUES (1, 1, 1), (2, 2, 0);
CREATE ROW POLICY pi ON ti USING guarded = 1 TO ALL;

-- commands without effect next to a real drop remove nothing and create nothing
ALTER TABLE ti DROP COLUMN keep, DROP COLUMN IF EXISTS absent, ADD COLUMN IF NOT EXISTS id UInt32;
SELECT 'the policy still filters', arraySort(groupArray(id)) FROM ti;

-- an add without effect does not keep the name that the policy reads
ALTER TABLE ti ADD COLUMN IF NOT EXISTS guarded UInt32, DROP COLUMN guarded; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- a rename without effect does not give that name back either
ALTER TABLE ti RENAME COLUMN guarded TO moved, RENAME COLUMN IF EXISTS absent TO guarded; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'guarded is still a column', count() FROM system.columns WHERE database = currentDatabase() AND table = 'ti' AND name = 'guarded';
DROP ROW POLICY pi ON ti;

-- a filter nested deeper than the parse limit of the server is no longer readable, so the alter stops.
-- `memory` keeps the filter as it is, while a storage on disk writes it back through the same parser.
SET max_parser_depth = 0, max_ast_depth = 0;
CREATE ROW POLICY pp ON ti IN memory USING -(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(-(guarded)))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))) = 1 TO ALL;
SET max_parser_depth = 1000, max_ast_depth = 1000;
ALTER TABLE ti DROP COLUMN guarded; -- { serverError TOO_DEEP_AST }
DROP ROW POLICY pp ON ti;
SELECT 'the unreadable filter kept the column', count() FROM system.columns WHERE database = currentDatabase() AND table = 'ti' AND name = 'guarded';
