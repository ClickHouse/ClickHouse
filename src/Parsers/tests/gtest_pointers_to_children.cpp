#include <gtest/gtest.h>

#include <Parsers/IAST.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

#include <functional>

using namespace DB;

/// AST nodes are copy-on-write. A node that is being modified takes its child for modification with
/// `IAST::mutableChild`, which replaces the child by a copy if it is shared with another tree.
/// A child is often referenced by its parent more than once: from `children` and from a member
/// (`ASTFunction::arguments`, `ASTCreateQuery::storage`). The parent lists these members in
/// `forEachPointerToChild`, and `mutableChild` relies on the list to be complete:
/// - a smart pointer that is not listed makes the child look shared, so it is copied for no reason;
/// - any member that is not listed keeps pointing to the old node after the child is replaced by the copy.
///
/// The queries below are meant to cover the AST classes that have such members.

namespace
{

const std::string queries[] = {
    "SELECT 1",
    "SELECT a, b AS c, count(*) FROM t WHERE x = 1 GROUP BY a, b HAVING count() > 1 ORDER BY a DESC NULLS LAST, b ASC LIMIT 10 OFFSET 5",
    "WITH 1 AS one, (SELECT max(x) FROM u) AS m SELECT one + m, * FROM db.t AS tt FINAL SAMPLE 1 / 10 OFFSET 1 / 2 PREWHERE p = 1 WHERE q IN (1, 2, 3) SETTINGS max_threads = 1",
    "SELECT x BETWEEN 1 AND 10, y NOT BETWEEN a AND b, CASE WHEN x = 1 THEN 'a' ELSE 'b' END, CAST(x AS UInt8), x::String, arr[1], tup.1, -x, NOT y FROM t",
    "SELECT sum(x) OVER w, rank() OVER (PARTITION BY a ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t WINDOW w AS (PARTITION BY a ORDER BY b) QUALIFY rank() OVER w = 1",
    "SELECT quantiles(0.5, 0.9)(x), countIf(x > 1), arrayMap(v -> v + 1, arr), arrayFilter((v, i) -> v > i, arr, arr2) FROM t",
    "SELECT * FROM t1 AS a INNER JOIN t2 AS b ON a.id = b.id AND a.x > b.y LEFT JOIN t3 USING (id, k) CROSS JOIN t4",
    "SELECT x FROM t ARRAY JOIN arr AS x, arrayEnumerate(arr) AS i LEFT ARRAY JOIN nested.a AS na",
    "SELECT a, b FROM t GROUP BY GROUPING SETS ((a), (a, b), ()) WITH TOTALS ORDER BY a WITH FILL FROM 1 TO 10 STEP 2 INTERPOLATE (b AS b + 1)",
    "SELECT a FROM t ORDER BY a LIMIT 2 BY b LIMIT 3 WITH TIES",
    "SELECT * EXCEPT (a) REPLACE (b + 1 AS b) APPLY (toString), COLUMNS('^x') APPLY (sum), t.* FROM t",
    "SELECT 1 UNION ALL SELECT 2 UNION DISTINCT SELECT 3 INTERSECT SELECT 3 EXCEPT SELECT 4",
    "SELECT * FROM (SELECT number FROM numbers(10)) AS s WHERE number IN (SELECT number FROM system.numbers LIMIT 3) AND EXISTS (SELECT 1)",
    "SELECT * FROM remote('127.0.0.1', db.t) AS r, file('a.csv', 'CSV', 'a UInt8') AS f, view(SELECT 1) AS v",
    "SELECT {p:UInt64} + 1, [1, 2, 3], (1, 'a'), map('k', 1), NULL, toIntervalDay(1), INTERVAL 1 DAY, DATE '2020-01-01'",
    "SELECT x FROM t WHERE x GLOBAL IN (SELECT y FROM u) AND match(s, '^a') AND s LIKE 'a%' AND s ILIKE '%b' AND x IS NOT NULL",
    "INSERT INTO db.t (a, b) VALUES (1, 'x')",
    "INSERT INTO t SELECT * FROM u WHERE x = 1",
    "INSERT INTO t WITH y AS (SELECT 1) SELECT * FROM y UNION ALL SELECT * FROM y",
    "INSERT INTO FUNCTION file('a.csv', 'CSV', 'a UInt8') SELECT 1 SETTINGS max_threads = 1",
    "INSERT INTO t SETTINGS async_insert = 1 FORMAT JSONEachRow",
    "CREATE TABLE db.t (a UInt64 DEFAULT 1 CODEC(ZSTD(3)) TTL d + INTERVAL 1 DAY COMMENT 'c', b String MATERIALIZED toString(a), c Nullable(String) ALIAS b, d Date, INDEX i1 a + 1 TYPE minmax GRANULARITY 3, CONSTRAINT c1 CHECK a > 0, PROJECTION p1 (SELECT a, count() GROUP BY a)) ENGINE = MergeTree PARTITION BY toYYYYMM(d) PRIMARY KEY a ORDER BY (a, b) SAMPLE BY a TTL d + INTERVAL 1 MONTH DELETE WHERE a = 1, d + INTERVAL 1 YEAR TO DISK 'x' SETTINGS index_granularity = 8192 COMMENT 'table'",
    "CREATE TABLE t2 AS t ENGINE = Memory",
    "CREATE TABLE t3 ENGINE = Memory AS SELECT 1 AS x",
    "CREATE TABLE t4 AS remote('h', db.t)",
    "CREATE TABLE t5 (a UInt8, b Tuple(x UInt8, y String), c Array(LowCardinality(String)), d Enum8('a' = 1, 'b' = 2), e Decimal(10, 2), f DateTime64(3, 'UTC')) ENGINE = ReplicatedMergeTree('/p/{shard}', '{replica}') ORDER BY tuple()",
    "CREATE VIEW v (a, b) AS SELECT 1, 2",
    "CREATE MATERIALIZED VIEW mv TO db.dst (a UInt8) AS SELECT a FROM src",
    "CREATE MATERIALIZED VIEW mv2 ENGINE = MergeTree ORDER BY a POPULATE AS SELECT a FROM src",
    "CREATE MATERIALIZED VIEW mv3 REFRESH EVERY 1 HOUR OFFSET 5 MINUTE RANDOMIZE FOR 1 MINUTE DEPENDS ON db.a SETTINGS refresh_retries = 3 ENGINE = Memory AS SELECT 1 AS x",
    "CREATE DICTIONARY d (id UInt64, v String DEFAULT '' EXPRESSION upper(v) HIERARCHICAL) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't' DB 'db')) LAYOUT(HASHED(SHARDS 2)) LIFETIME(MIN 1 MAX 10) RANGE(MIN a MAX b) SETTINGS(max_threads = 1) COMMENT 'dict'",
    "CREATE DATABASE db ENGINE = Replicated('/p', '{shard}', '{replica}') SETTINGS max_broken_tables_ratio = 1 COMMENT 'db'",
    "CREATE FUNCTION f AS (x, y) -> x + y",
    "CREATE INDEX i ON t (a + 1) TYPE minmax GRANULARITY 2",
    "DROP INDEX i ON t",
    "CREATE NAMED COLLECTION nc AS a = 1, b = 'x' OVERRIDABLE",
    "ALTER NAMED COLLECTION nc SET a = 2 DELETE b",
    "ALTER TABLE t ADD COLUMN IF NOT EXISTS x UInt8 DEFAULT 1 AFTER a, DROP COLUMN y, MODIFY COLUMN z String CODEC(LZ4), RENAME COLUMN a TO b, COMMENT COLUMN c 'x', CLEAR COLUMN d IN PARTITION 1",
    "ALTER TABLE t ADD INDEX i a TYPE set(10) GRANULARITY 1 FIRST, DROP INDEX j, MATERIALIZE INDEX k IN PARTITION ID 'p', ADD CONSTRAINT c CHECK a > 1, DROP CONSTRAINT d, ADD PROJECTION p (SELECT a ORDER BY b), DROP PROJECTION q",
    "ALTER TABLE t UPDATE a = a + 1, b = 'x' IN PARTITION 1 WHERE c = 2",
    "ALTER TABLE t DELETE WHERE a = 1, MODIFY ORDER BY (a, b), MODIFY SAMPLE BY a, MODIFY SETTING x = 1",
    "ALTER TABLE t RESET SETTING y",
    "ALTER TABLE t MODIFY COMMENT 'c'",
    "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY, d + INTERVAL 2 DAY TO VOLUME 'v'",
    "ALTER TABLE v MODIFY QUERY SELECT 1",
    "ALTER TABLE t ATTACH PARTITION 1 FROM u, DETACH PARTITION 2, DROP PARTITION ID '3', MOVE PARTITION 4 TO TABLE v, REPLACE PARTITION 5 FROM w, FREEZE PARTITION 6 WITH NAME 'n', FETCH PARTITION 7 FROM '/p', MOVE PART 'p' TO DISK 'd'",
    "ALTER TABLE t MODIFY COLUMN e Enum8('a' = 1, 'b' = 2), ADD STATISTICS a TYPE tdigest",
    "ALTER TABLE v MODIFY REFRESH EVERY 1 DAY",
    "ALTER TABLE v MODIFY SQL SECURITY DEFINER",
    "DELETE FROM t WHERE a = 1",
    "UPDATE t SET a = 1, b = b + 1 WHERE c = 2",
    "OPTIMIZE TABLE db.t PARTITION 1 FINAL DEDUPLICATE BY a, b",
    "RENAME TABLE a TO b, db.c TO db.d",
    "EXCHANGE TABLES a AND b",
    "DROP TABLE IF EXISTS a, db.b SYNC",
    "TRUNCATE TABLE t",
    "DETACH TABLE t PERMANENTLY",
    "ATTACH TABLE t",
    "SYSTEM FLUSH LOGS",
    "SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE db.t INDEX idx",
    "SYSTEM SYNC REPLICA db.t LIGHTWEIGHT",
    "SYSTEM RELOAD DICTIONARY d",
    "KILL QUERY WHERE query_id = 'x' SYNC",
    "KILL MUTATION WHERE database = 'd' AND table = 't' TEST",
    "SHOW TABLES FROM db LIKE '%a%' LIMIT 3",
    "SHOW CREATE TABLE db.t",
    "SHOW COLUMNS FROM t WHERE field = 'a'",
    "SHOW INDEXES FROM t WHERE key_name = 'a'",
    "SHOW DATABASES ILIKE '%a%'",
    "SHOW PROCESSLIST",
    "DESCRIBE TABLE db.t",
    "DESCRIBE (SELECT 1)",
    "EXPLAIN PLAN actions = 1 SELECT 1",
    "EXPLAIN AST SELECT a FROM t",
    "EXISTS TABLE db.t",
    "CHECK TABLE db.t PARTITION 1",
    "USE db",
    "SET max_threads = 1, max_memory_usage = 100",
    "SET param_x = 1",
    "GRANT SELECT(a, b), INSERT ON db.t TO u1, r1 WITH GRANT OPTION",
    "REVOKE ALL ON *.* FROM u1",
    "GRANT r1, r2 TO u1 WITH ADMIN OPTION",
    "CREATE USER u1 IDENTIFIED WITH sha256_password BY 'p' HOST IP '127.0.0.1' DEFAULT ROLE r1 SETTINGS max_threads = 1 READONLY GRANTEES u2 DEFAULT DATABASE db",
    "ALTER USER u1 RENAME TO u2 ADD HOST LOCAL DROP SETTINGS x",
    "CREATE ROLE r1 SETTINGS PROFILE 'p'",
    "CREATE ROW POLICY p ON db.t FOR SELECT USING a = 1 AS RESTRICTIVE TO r1, u1",
    "CREATE QUOTA q FOR INTERVAL 1 HOUR MAX queries = 10 TO r1",
    "CREATE SETTINGS PROFILE sp SETTINGS max_threads = 1 MIN 1 MAX 8 TO r1",
    "DROP USER IF EXISTS u1, u2",
    "DROP ROW POLICY p ON db.t",
    "SET ROLE r1, r2",
    "SET DEFAULT ROLE r1 TO u1",
    "SHOW GRANTS FOR u1",
    "SHOW CREATE USER u1",
    "BACKUP TABLE db.t PARTITION 1, DATABASE d2 EXCEPT TABLES a TO Disk('d', 'p') SETTINGS id = 'x'",
    "RESTORE TABLE db.t AS db.t2 FROM Disk('d', 'p') SETTINGS allow_non_empty_tables = 1",
    "CREATE TABLE t ON CLUSTER c (a UInt8) ENGINE = Memory",
    "SELECT 1 FORMAT JSON SETTINGS output_format_json_quote_64bit_integers = 0",
    "SELECT 1 INTO OUTFILE 'f' COMPRESSION 'gzip' FORMAT CSV",
    "SELECT a FROM t WHERE (a, b) IN ((1, 2), (3, 4)) OR a IN [1, 2]",
    "SELECT toStartOfInterval(d, INTERVAL 5 MINUTE), extract(YEAR FROM d), substring(s FROM 1 FOR 2), trim(BOTH ' ' FROM s), position('a' IN s)",
    "ALTER TABLE t MODIFY COLUMN e ADD ENUM VALUES ('c' = 3)",
    "CREATE USER {u:Identifier} IDENTIFIED WITH no_password",
    "GRANT {r:Identifier} TO {u:Identifier}",
    "DROP ROLE {r:Identifier}",
    "CREATE ROLE {r:Identifier} SETTINGS max_threads = 1",
    "ALTER USER {u:Identifier} RENAME TO {v:Identifier}",
    "CREATE USER u IDENTIFIED WITH sha256_password BY 'p', plaintext_password BY 'q'",
    "SELECT x AS {a:Identifier} FROM t",
    "CREATE VIEW v DEFINER = u SQL SECURITY DEFINER AS SELECT 1",
    "CREATE TABLE t (a UInt8) ENGINE = Memory AS SELECT 1 SETTINGS max_threads = 1",
    "SELECT * FROM t SETTINGS disk = disk(type = 'local', path = '/x/')",
    "CREATE TABLE t (a UInt8, PRIMARY KEY a) ENGINE = MergeTree SETTINGS disk = disk(name = 'd', type = 'local', path = '/x/')",
};

MutableASTPtr parse(const std::string & query)
{
    ParserQuery parser(query.data() + query.size());
    return parseQuery(parser, query, /* max_query_size = */ 0, /* max_parser_depth = */ 1000, /* max_parser_backtracks = */ 1000000);
}

/// Calls `f(parent, index)` for every child of every node, parents first.
/// The tree belongs to the test, so its nodes are taken for modification as they are.
void forEachChild(IAST & node, const std::function<void(IAST &, size_t)> & f)
{
    for (size_t i = 0; i < node.children.size(); ++i)
    {
        f(node, i);
        forEachChild(node.children[i]->assumeMutableRef(), f);
    }
}

}

TEST(PointersToChildren, EveryReferenceIsAccountedFor)
{
    for (const auto & query : queries)
    {
        SCOPED_TRACE(query);

        auto ast = parse(query);
        EXPECT_EQ(ast->validatePointersToChildren(), "");

        auto copy = ast->clone();
        EXPECT_EQ(copy->validatePointersToChildren(), "");
    }
}

TEST(PointersToChildren, MembersFollowCopiedChildren)
{
    for (const auto & query : queries)
    {
        SCOPED_TRACE(query);

        /// A tree from the parser can refer to the same node twice (the subject of `BETWEEN`).
        /// Its copy is a tree in which every node has one parent.
        auto pattern = parse(query)->clone();
        const String text = pattern->formatWithSecretsOneLine();
        const auto hash = pattern->getTreeHash(/* ignore_aliases = */ false);

        size_t num_children = 0;
        forEachChild(*pattern, [&](IAST &, size_t) { ++num_children; });

        /// Every child in turn is made shared, and then taken for modification.
        for (size_t target = 0; target < num_children; ++target)
        {
            SCOPED_TRACE(target);

            auto tree = pattern->clone();

            /// What the child was before it was copied. It is kept until the end of the check.
            ASTPtr shared;

            size_t position = 0;
            forEachChild(*tree, [&](IAST & parent, size_t index)
            {
                const size_t current = position;
                ++position;
                if (current != target)
                    return;

                shared = parent.children[index];
                IAST & copy = parent.mutableChild(index);

                EXPECT_NE(&copy, shared.get());
                EXPECT_EQ(parent.children[index].get(), &copy);
            });

            ASSERT_TRUE(shared);

            /// Nothing in the tree refers to the old node anymore. A member that still does would format
            /// the old node, so make the old node look different: parentheses are printed for any node.
            const bool parenthesized = shared->isParenthesized();
            shared->assumeMutableRef().setParenthesized(!parenthesized);

            EXPECT_EQ(tree->formatWithSecretsOneLine(), text);
            EXPECT_EQ(tree->getTreeHash(/* ignore_aliases = */ false), hash);
            EXPECT_EQ(tree->validatePointersToChildren(), "");

            shared->assumeMutableRef().setParenthesized(parenthesized);
        }
    }
}
