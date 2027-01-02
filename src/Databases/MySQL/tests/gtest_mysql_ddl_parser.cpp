#include <gtest/gtest.h>

#include <algorithm>

#include <Databases/MySQL/MySQLDDLParser.h>
#include <Common/Exception.h>

using namespace DB;
using namespace DB::MySQLReplication;

namespace
{

using Kind = Statement::Kind;
using Type = ColumnDataType::Kind;

String describe(const ColumnDefinition & column)
{
    String res = column.name + " " + column.type.toString();
    if (!column.nullable)
        res += " NOT NULL";
    if (!column.charset.empty())
        res += " CHARSET " + column.charset;
    return res;
}

String describe(const TableSchema & schema)
{
    String res;
    for (const auto & column : schema.columns)
    {
        if (!res.empty())
            res += ", ";
        res += describe(column);
    }
    return res;
}

TableSchema create(const String & query, const String & database_charset = "utf8mb4")
{
    const Statement statement = parseStatement(query);
    EXPECT_EQ(statement.kind, Kind::CreateTable) << query;
    EXPECT_EQ(statement.parse_error, "") << query;
    return createTableSchema(statement, database_charset);
}

AlterResult alter(TableSchema & schema, const String & query)
{
    const Statement statement = parseStatement(query);
    EXPECT_EQ(statement.kind, Kind::AlterTable) << query;
    EXPECT_EQ(statement.parse_error, "") << query;
    return applyAlterActions(schema, statement.actions);
}

}

TEST(MySQLDDLParser, TransactionControl)
{
    EXPECT_EQ(parseStatement("BEGIN").kind, Kind::Begin);
    EXPECT_EQ(parseStatement("begin").kind, Kind::Begin);
    EXPECT_EQ(parseStatement("START TRANSACTION").kind, Kind::Begin);
    EXPECT_EQ(parseStatement("COMMIT").kind, Kind::Commit);
    EXPECT_EQ(parseStatement("COMMIT /* a comment */").kind, Kind::Commit);
    EXPECT_EQ(parseStatement("ROLLBACK").kind, Kind::Rollback);

    {
        const auto statement = parseStatement("SAVEPOINT `__EFSavePoint`");
        EXPECT_EQ(statement.kind, Kind::Savepoint);
        EXPECT_EQ(statement.savepoint, "__EFSavePoint");
    }
    {
        const auto statement = parseStatement("ROLLBACK TO SAVEPOINT trans2");
        EXPECT_EQ(statement.kind, Kind::RollbackToSavepoint);
        EXPECT_EQ(statement.savepoint, "trans2");
    }
    EXPECT_EQ(parseStatement("ROLLBACK TO `trans2`").kind, Kind::RollbackToSavepoint);
    EXPECT_EQ(parseStatement("RELEASE SAVEPOINT trans2").kind, Kind::ReleaseSavepoint);

    {
        const auto statement = parseStatement("XA START X'6162',X'63',1");
        EXPECT_EQ(statement.kind, Kind::XAStart);
        EXPECT_EQ(statement.xid, "X'6162',X'63',1");
    }
    EXPECT_EQ(parseStatement("XA END X'6162',X'63',1").kind, Kind::XAEnd);
    EXPECT_EQ(parseStatement("XA COMMIT X'6162',X'63',1").kind, Kind::XACommit);
    /// The identifier as the user writes it is the same transaction.
    EXPECT_EQ(parseStatement("XA ROLLBACK 'ab', 'c'").xid, "X'6162',X'63',1");
    EXPECT_EQ(parseStatement("XA ROLLBACK 'ab'").xid, "X'6162',X'',1");
    /// The format is any number of 32 bits.
    EXPECT_EQ(parseStatement("XA START 'x','',1234567890").xid, "X'78',X'',1234567890");
    EXPECT_EQ(parseStatement("XA START 'x','',4294967295").xid, "X'78',X'',4294967295");
    EXPECT_THROW(parseStatement("XA START 'x','',4294967296"), Exception);
    EXPECT_TRUE(parseStatement("XA COMMIT 'ab' ONE PHASE").xa_one_phase);
    EXPECT_FALSE(parseStatement("XA COMMIT 'ab'").xa_one_phase);
}

TEST(MySQLDDLParser, StatementsWhichDoNotMatter)
{
    for (const char * query : {
        "",
        "/* only a comment */",
        "FLUSH TABLES",
        "FLUSH PRIVILEGES",
        "ANALYZE TABLE t",
        "OPTIMIZE TABLE t",
        "GRANT SELECT ON db.* TO 'user'@'%'",
        "CREATE USER 'user'@'%' IDENTIFIED WITH 'caching_sha2_password' AS '$A$005$abc'",
        "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v` AS select 1 AS `1`",
        "CREATE OR REPLACE VIEW v AS SELECT * FROM t",
        "DROP VIEW v",
        "CREATE DEFINER=`root`@`%` TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
        "DROP TRIGGER tr",
        "CREATE DEFINER=`root`@`%` PROCEDURE p() BEGIN DROP TABLE t; END",
        "CREATE INDEX i ON t (a, b(10))",
        "CREATE FULLTEXT INDEX i ON t (a)",
        "SET PASSWORD FOR 'user'@'%' = 'x'",
        "RENAME USER a TO b",
        "DROP EVENT e",
        "something which is not SQL at all"})
    {
        EXPECT_EQ(parseStatement(query).kind, Kind::Ignored) << query;
    }

    EXPECT_EQ(parseStatement("INSERT INTO t VALUES (1)").kind, Kind::ChangeData);
    EXPECT_EQ(parseStatement("update t set a = 1").kind, Kind::ChangeData);
    EXPECT_EQ(parseStatement("DELETE FROM t").kind, Kind::ChangeData);
}

TEST(MySQLDDLParser, StatementsWhichChangeRows)
{
    /// They are in the binary log if their sessions did not write rows to it. The tables which they have changed
    /// are not looked for: the triggers and the stored functions change tables which a statement does not name.
    for (const char * query : {
        "INSERT INTO db.t VALUES (1)",
        "insert low_priority ignore into `db`.`t` (a, b) select a, b from other",
        "REPLACE INTO db.t VALUES (1)",
        "UPDATE db.t SET a = 1 WHERE b = 2",
        "UPDATE t1, t2 SET t1.a = t2.a WHERE t1.id = t2.id",
        "DELETE FROM db.t WHERE a = 1",
        "DELETE t1 FROM t1 JOIN t2 ON t1.id = t2.id",
        "LOAD DATA INFILE 'file' INTO TABLE db.t",
        "WITH c (id) AS (SELECT id FROM helper) UPDATE t SET v = 1 WHERE id IN (SELECT id FROM c)",
        /// A query which reads is in the binary log only if a stored function which it calls changes rows.
        "SELECT `db`.`f`(1)",
        "DO db.f(1)",
        })
    {
        EXPECT_EQ(parseStatement(query).kind, Kind::ChangeData) << query;
    }
}

TEST(MySQLDDLParser, EscapesOfPatternsAndAlterIgnore)
{
    /// `\%` and `\_` are for the patterns of `LIKE`: in a string both characters stay (the other characters lose the backslash).
    {
        const auto statement = parseStatement(R"(ALTER TABLE t ADD v VARCHAR(10) DEFAULT 'a\%', ADD w VARCHAR(10) DEFAULT 'b\_c\x\\%')");
        ASSERT_EQ(statement.actions.size(), 2);
        EXPECT_EQ(statement.actions[0].column_default.value, R"(a\%)");
        EXPECT_EQ(statement.actions[1].column_default.value, R"(b\_cx\%)");
    }
    {
        const auto statement = parseStatement(R"(CREATE TABLE t (id INT PRIMARY KEY, e ENUM('a\%', 'b\_c', 'd\n')))");
        ASSERT_EQ(statement.columns.size(), 2);
        EXPECT_EQ(statement.columns[1].type.values, (Strings{R"(a\%)", R"(b\_c)", "d\n"}));
    }

    /// `ALTER IGNORE TABLE` of MariaDB deletes the rows which do not fit the change.
    EXPECT_TRUE(parseStatement("ALTER IGNORE TABLE t ADD UNIQUE KEY u (v)").ignores_errors);
    EXPECT_TRUE(parseStatement("ALTER ONLINE IGNORE TABLE db.t MODIFY v INT").ignores_errors);
    EXPECT_FALSE(parseStatement("ALTER TABLE t ADD UNIQUE KEY u (v)").ignores_errors);
    EXPECT_EQ(parseStatement("ALTER IGNORE TABLE t ADD UNIQUE KEY u (v)").kind, Kind::AlterTable);
}

TEST(MySQLDDLParser, ForeignKeys)
{
    EXPECT_FALSE(parseStatement("CREATE TABLE t (id INT PRIMARY KEY, parent_id INT, KEY (parent_id))").has_foreign_key);
    EXPECT_TRUE(parseStatement(
        "CREATE TABLE t (id INT PRIMARY KEY, parent_id INT, FOREIGN KEY (parent_id) REFERENCES parent (id) ON DELETE CASCADE)").has_foreign_key);
    EXPECT_TRUE(parseStatement(
        "CREATE TABLE t (id INT PRIMARY KEY, parent_id INT, CONSTRAINT fk FOREIGN KEY (parent_id) REFERENCES parent (id))").has_foreign_key);
    /// In the definition of a column (MariaDB makes a foreign key of it).
    EXPECT_TRUE(parseStatement("CREATE TABLE t (id INT PRIMARY KEY, parent_id INT REFERENCES parent (id) ON DELETE SET NULL)").has_foreign_key);

    EXPECT_FALSE(parseStatement("ALTER TABLE t ADD COLUMN v INT, ADD KEY (v)").has_foreign_key);
    EXPECT_FALSE(parseStatement("ALTER TABLE t DROP FOREIGN KEY fk").has_foreign_key);
    EXPECT_TRUE(parseStatement("ALTER TABLE t ADD FOREIGN KEY (parent_id) REFERENCES parent (id) ON UPDATE CASCADE").has_foreign_key);
    EXPECT_TRUE(parseStatement("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (parent_id) REFERENCES parent (id)").has_foreign_key);
    EXPECT_TRUE(parseStatement("ALTER TABLE t ADD COLUMN v INT, ADD CONSTRAINT FOREIGN KEY fk (parent_id) REFERENCES parent (id)").has_foreign_key);
    EXPECT_TRUE(parseStatement("ALTER TABLE t ADD COLUMN parent_id INT REFERENCES parent (id)").has_foreign_key);
    EXPECT_TRUE(parseStatement("ALTER TABLE t MODIFY parent_id INT REFERENCES parent (id) ON DELETE CASCADE").has_foreign_key);
}

TEST(MySQLDDLParser, ForeignKeyActions)
{
    /// The definitions as the servers give them.
    EXPECT_EQ(findForeignKeyAction(
        "CREATE TABLE `child` (\n  `id` int NOT NULL,\n  `parent_id` int DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `child_fk` (`parent_id`),\n"
        "  CONSTRAINT `child_fk` FOREIGN KEY (`parent_id`) REFERENCES `parent` (`id`) ON DELETE CASCADE ON UPDATE SET NULL\n) ENGINE=InnoDB"),
        "ON DELETE CASCADE");
    EXPECT_EQ(findForeignKeyAction(
        "CREATE TABLE `child` (\n  `id` int NOT NULL,\n  CONSTRAINT `a` FOREIGN KEY (`x`) REFERENCES `parent` (`id`),\n"
        "  CONSTRAINT `b` FOREIGN KEY (`y`) REFERENCES `parent` (`id`) ON UPDATE SET NULL\n) ENGINE=InnoDB"),
        "ON UPDATE SET NULL");
    /// With `ANSI_QUOTES` in the mode of the session.
    EXPECT_EQ(findForeignKeyAction(
        "CREATE TABLE \"child\" (\n  \"id\" int NOT NULL,\n  CONSTRAINT \"a\" FOREIGN KEY (\"x\") REFERENCES \"parent\" (\"id\") ON UPDATE CASCADE\n)"),
        "ON UPDATE CASCADE");

    /// The rules which do not change the rows, and the words which are not rules.
    EXPECT_EQ(findForeignKeyAction(
        "CREATE TABLE `plain` (\n  `id` int NOT NULL,\n  `note` varchar(40) DEFAULT 'ON DELETE CASCADE' COMMENT 'ON UPDATE CASCADE',\n"
        "  CONSTRAINT `ON DELETE CASCADE` FOREIGN KEY (`ON UPDATE SET NULL`) REFERENCES `parent` (`id`) ON DELETE RESTRICT ON UPDATE NO ACTION,\n"
        "  CONSTRAINT `c` CHECK ((`id` > 0))\n) ENGINE=InnoDB COMMENT='ON DELETE CASCADE'"),
        "");
    EXPECT_EQ(findForeignKeyAction("CREATE TABLE `t` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"), "");
}

TEST(MySQLDDLParser, Strings)
{
    /// The default value of the column which the statement adds.
    auto get_default = [](const char * query)
    {
        const auto statement = parseStatement(query);
        const auto action = std::ranges::find_if(statement.actions, [](const AlterAction & candidate) { return candidate.kind == AlterAction::Kind::AddColumn; });
        EXPECT_NE(action, statement.actions.end()) << query;
        return action == statement.actions.end() ? ColumnDefaultValue() : action->column_default;
    };

    /// The strings which follow each other are one string.
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT 'ab' 'cd'").value, "abcd");
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT 'ab'\n  \"cd\" /* a comment */ 'ef' COMMENT 'x'").value, "abcdef");

    /// The bytes of a string with a character set before it are of that character set: its text is not known here.
    /// A national string is of `utf8mb3` whatever the character set of the client is.
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT N'ab'").kind, ColumnDefaultValue::Kind::Expression);
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT n'ab'").kind, ColumnDefaultValue::Kind::Expression);
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT _latin1'ab'").kind, ColumnDefaultValue::Kind::Expression);
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT _utf8mb4 'ab'").kind, ColumnDefaultValue::Kind::Expression);
    EXPECT_EQ(get_default("ALTER TABLE t ADD s VARCHAR(10) DEFAULT 'ab' _latin1'cd'").kind, ColumnDefaultValue::Kind::Expression);
    EXPECT_FALSE(parseStatement("CREATE TABLE t (e ENUM(_latin1'a', 'b'))").parse_error.empty());

    /// `SERIAL` is `AUTO_INCREMENT`.
    EXPECT_TRUE(get_default("ALTER TABLE t ADD seq SERIAL").is_auto_increment);
    EXPECT_TRUE(get_default("ALTER TABLE t ADD seq INT NOT NULL SERIAL DEFAULT VALUE").is_auto_increment);
    EXPECT_FALSE(get_default("ALTER TABLE t ADD seq BIGINT UNSIGNED NOT NULL UNIQUE").is_auto_increment);

    /// `DEFAULT` after `AUTO_INCREMENT` does not drop it.
    EXPECT_TRUE(get_default("ALTER TABLE t ADD seq BIGINT AUTO_INCREMENT DEFAULT NULL UNIQUE").is_auto_increment);
    EXPECT_TRUE(get_default("ALTER TABLE t ADD seq BIGINT AUTO_INCREMENT DEFAULT 1 UNIQUE").is_auto_increment);
    EXPECT_TRUE(get_default("ALTER TABLE t ADD seq BIGINT SERIAL DEFAULT VALUE DEFAULT NULL").is_auto_increment);

    /// A number with an exponent is one token, and MySQL evaluates it: it is not truncated to `1.0`.
    for (const char * query : {
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1.0e1",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1.0E+1",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1.0e-1",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT -1.5e2",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1.e1",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1e1",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1e-1",
             "ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1E+1 NOT NULL"})
    {
        const auto column_default = get_default(query);
        EXPECT_EQ(column_default.kind, ColumnDefaultValue::Kind::Expression) << query;
        EXPECT_TRUE(column_default.value.empty()) << query;
    }
    EXPECT_EQ(get_default("ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1.5").value, "1.5");
    EXPECT_EQ(get_default("ALTER TABLE t ADD d DECIMAL(10,2) DEFAULT 1.5 NOT NULL").value, "1.5");
}

TEST(MySQLDDLParser, ExecutableComments)
{
    const StatementSource mysql80{.is_mariadb = false, .version = 80046};
    const StatementSource mysql84{.is_mariadb = false, .version = 80413};
    const StatementSource mariadb{.is_mariadb = true, .version = 100434};

    auto columns = [](const char * query, const StatementSource & source)
    {
        const Statement statement = parseStatement(query, 0, source);
        EXPECT_EQ(statement.parse_error, "") << query;
        String res;
        for (const auto & column : statement.columns)
            res += (res.empty() ? "" : ", ") + column.name + " " + column.type.toString();
        return res;
    };

    for (const auto & source : {mysql80, mysql84, mariadb})
    {
        /// The content is executed, with a version or without it.
        EXPECT_EQ(columns("CREATE TABLE t (a INT /*!, b INT */)", source), "a int, b int");
        EXPECT_EQ(columns("CREATE TABLE t (a INT /*!50000, b INT */)", source), "a int, b int");
        EXPECT_EQ(columns("CREATE TABLE t (a INT /*!50000, b INT /* a comment inside */, c INT */)", source), "a int, b int, c int");
        /// A server which does not execute the content writes the statement to the binary log without `!`.
        EXPECT_EQ(columns("CREATE TABLE t (a INT /* 999999, b INT */)", source), "a int");
        EXPECT_EQ(columns("CREATE TABLE t (a INT /*M 999999, b INT */)", source), "a int");
    }

    /// The comments of MariaDB are comments for MySQL.
    for (const char * query : {"CREATE TABLE t (a INT /*M!, b INT */)", "CREATE TABLE t (a INT /*M!100000, b INT */)"})
    {
        EXPECT_EQ(columns(query, mysql80), "a int") << query;
        EXPECT_EQ(columns(query, mysql84), "a int") << query;
        EXPECT_EQ(columns(query, mariadb), "a int, b int") << query;
    }

    /// A version has five digits, or six in MariaDB and in the newer MySQL. MySQL 8.0 takes five of them.
    EXPECT_EQ(columns("CREATE TABLE t (a VARCHAR(/*!8004610 */))", mysql80), "a varchar(10)");
    EXPECT_EQ(columns("CREATE TABLE t (a VARCHAR(/*!0804131 */))", mysql84), "a varchar(1)");
    EXPECT_EQ(columns("CREATE TABLE t (a VARCHAR(/*!1004341 */))", mariadb), "a varchar(1)");
    /// Less than five digits are not a version.
    EXPECT_EQ(columns("CREATE TABLE t (a VARCHAR(/*!5000 */))", mysql80), "a varchar(5000)");
}

TEST(MySQLDDLParser, ModeOfSession)
{
    /// `REAL` is `FLOAT` with the `REAL_AS_FLOAT` mode.
    {
        const auto statement = parseStatement("CREATE TABLE t (a REAL, b DOUBLE, c REAL(10, 2))", sql_mode_real_as_float);
        EXPECT_EQ(statement.columns.at(0).type.toString(), "float");
        EXPECT_EQ(statement.columns.at(1).type.toString(), "double");
        EXPECT_EQ(statement.columns.at(2).type.toString(), "float(10,2)");
    }
    EXPECT_EQ(parseStatement("CREATE TABLE t (a REAL)", sql_mode_strict).columns.at(0).type.toString(), "double");

    /// A backslash is a usual character with the `NO_BACKSLASH_ESCAPES` mode.
    EXPECT_EQ(parseStatement(R"(CREATE TABLE t (e ENUM('a\\', 'b')))").columns.at(0).type.values.at(0), R"(a\)");
    EXPECT_EQ(parseStatement(R"(CREATE TABLE t (e ENUM('a\\', 'b')))", sql_mode_no_backslash_escapes).columns.at(0).type.values.at(0), R"(a\\)");

    /// MariaDB's `MSSQL` mode: the identifiers can be in square brackets.
    {
        const StatementSource mariadb{.is_mariadb = true, .version = 100434};
        const auto statement = parseStatement("ALTER TABLE [db].[t] MODIFY [v] VARCHAR(3)", sql_mode_mssql | sql_mode_ansi_quotes, mariadb);
        EXPECT_EQ(statement.kind, Kind::AlterTable);
        EXPECT_EQ(statement.parse_error, "");
        EXPECT_EQ(statement.table.database, "db");
        EXPECT_EQ(statement.table.table, "t");
        ASSERT_EQ(statement.actions.size(), 1);
        EXPECT_EQ(statement.actions[0].column.name, "v");
        EXPECT_EQ(parseStatement("DROP TABLE [a]]b]", sql_mode_mssql, mariadb).tables.at(0).table, "a]b");
    }

    /// A statement which changes a table or a database, but whose table or database is not understood, is not
    /// ignored: it could have changed any table.
    for (const char * query : {
             "ALTER TABLE [db].[t] MODIFY [v] VARCHAR(3)",
             "DROP TABLE [t]",
             "RENAME TABLE [a] TO [b]",
             "TRUNCATE TABLE [t]",
             "CREATE TABLE [t] (a INT)",
             "DROP DATABASE [db]"})
    {
        const auto statement = parseStatement(query);
        EXPECT_EQ(statement.kind, Kind::UnknownChange) << query;
        EXPECT_FALSE(statement.parse_error.empty()) << query;
    }
}

TEST(MySQLDDLParser, ValuesOfEnumAndSet)
{
    /// The spaces at the end of the values are removed, as MySQL does it, unless the character set is binary.
    {
        const auto schema = create(
            "CREATE TABLE t (e ENUM('x ', 'y', '  z  ', ' '), s SET('a ', 'b'), eb ENUM('p ', 'q') CHARACTER SET binary)");
        EXPECT_EQ(describe(schema),
            "e enum('x','y','  z','') CHARSET utf8mb4, s set('a','b') CHARSET utf8mb4, eb enum('p ','q') CHARSET binary");
    }
    /// `CONVERT TO CHARACTER SET` does not change the columns with the binary character set.
    {
        auto schema = create("CREATE TABLE t (e ENUM('x ', 'y') CHARACTER SET binary, s VARCHAR(10) CHARACTER SET latin1, b BINARY(4))");
        alter(schema, "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4");
        EXPECT_EQ(describe(schema), "e enum('x ','y') CHARSET binary, s varchar(10) CHARSET utf8mb4, b binary(4)");
    }
    {
        auto schema = create("CREATE TABLE t (e ENUM('x ')) DEFAULT CHARSET = binary");
        EXPECT_EQ(describe(schema), "e enum('x ') CHARSET binary");
        alter(schema, "ALTER TABLE t ADD f ENUM('y ') CHARACTER SET latin1, MODIFY e ENUM('x ', 'z ') CHARACTER SET utf8mb4");
        EXPECT_EQ(describe(schema), "e enum('x','z') CHARSET utf8mb4, f enum('y') CHARSET latin1");
    }

    /// MySQL converts the values to the character set of the column: `ENUM('é') CHARACTER SET ascii` is `ENUM('?')`.
    /// The result is not known here, so the table is read from MySQL, which tells the values as they are.
    EXPECT_EQ(describe(create("CREATE TABLE t (e ENUM('é'), s SET('😀'))")), "e enum('é') CHARSET utf8mb4, s set('😀') CHARSET utf8mb4");
    EXPECT_EQ(describe(create("CREATE TABLE t (e ENUM('é') CHARACTER SET utf8mb3)")), "e enum('é') CHARSET utf8mb3");
    EXPECT_EQ(describe(create("CREATE TABLE t (e ENUM('e') CHARACTER SET ascii)")), "e enum('e') CHARSET ascii");
    for (const char * query : {
             "CREATE TABLE t (e ENUM('é') CHARACTER SET ascii)",
             "CREATE TABLE t (e SET('é') CHARACTER SET latin1)",
             "CREATE TABLE t (e ENUM('😀') CHARACTER SET utf8mb3)",
             "CREATE TABLE t (e ENUM('é')) DEFAULT CHARSET = latin1"})
    {
        EXPECT_THROW(createTableSchema(parseStatement(query), "utf8mb4"), Exception) << query;
    }
    for (const char * query : {
             "ALTER TABLE t ADD f ENUM('é') CHARACTER SET ascii",
             "ALTER TABLE t MODIFY e ENUM('a', 'é') CHARACTER SET latin1",
             "ALTER TABLE t CONVERT TO CHARACTER SET latin1"})
    {
        auto schema = create("CREATE TABLE t (id INT PRIMARY KEY, e ENUM('a', 'é'))");
        EXPECT_FALSE(alter(schema, query).resync_reason.empty()) << query;
    }
    {
        auto schema = create("CREATE TABLE t (id INT PRIMARY KEY, e ENUM('a', 'é'))");
        EXPECT_TRUE(alter(schema, "ALTER TABLE t ADD f ENUM('b', 'ü'), ADD g ENUM('c') CHARACTER SET ascii").resync_reason.empty());
    }
}

TEST(MySQLDDLParser, TimestampWithoutAttributes)
{
    const char * query = "CREATE TABLE t (ts TIMESTAMP, other TIMESTAMP NULL, third TIMESTAMP NOT NULL, UNIQUE KEY (ts))";

    /// Without `explicit_defaults_for_timestamp` such a column is not nullable, so it can be the key.
    {
        const auto statement = parseStatement(query, 0, StatementSource{.explicit_defaults_for_timestamp = false});
        EXPECT_FALSE(statement.has_timestamp_with_unknown_nullability);
        EXPECT_FALSE(statement.columns.at(0).nullable);
        EXPECT_TRUE(statement.columns.at(1).nullable);
        EXPECT_FALSE(statement.columns.at(2).nullable);
        EXPECT_EQ(statement.key_columns, Strings{"ts"});
    }
    {
        const auto statement = parseStatement(query, 0, StatementSource{.explicit_defaults_for_timestamp = true});
        EXPECT_FALSE(statement.has_timestamp_with_unknown_nullability);
        EXPECT_TRUE(statement.columns.at(0).nullable);
        EXPECT_TRUE(statement.key_columns.empty());
    }
    /// The setting is not known: the structure has to be asked from the server.
    EXPECT_TRUE(parseStatement(query).has_timestamp_with_unknown_nullability);
    EXPECT_FALSE(parseStatement("CREATE TABLE t (ts TIMESTAMP NULL, third TIMESTAMP NOT NULL, d DATETIME)").has_timestamp_with_unknown_nullability);
}

TEST(MySQLDDLParser, AttributesOfColumns)
{
    const auto statement = parseStatement(
        "ALTER TABLE t ADD a TIMESTAMP NULL, ADD b TIMESTAMP, ADD c TIMESTAMP NOT NULL, MODIFY d TIMESTAMP NULL DEFAULT NULL, "
        "ADD e BIT(8) DEFAULT '1', ADD f BIT(8) DEFAULT b'1', CHANGE g h TIMESTAMP NULL");
    ASSERT_EQ(statement.actions.size(), 7);
    EXPECT_TRUE(statement.actions[0].column_has_null_attribute);
    EXPECT_FALSE(statement.actions[1].column_has_null_attribute);
    EXPECT_FALSE(statement.actions[2].column_has_null_attribute);
    EXPECT_TRUE(statement.actions[3].column_has_null_attribute);
    EXPECT_TRUE(statement.actions[6].column_has_null_attribute);

    /// A constant which is a string and a constant which is a number.
    EXPECT_TRUE(statement.actions[4].column_default.is_string);
    EXPECT_EQ(statement.actions[4].column_default.value, "1");
    EXPECT_FALSE(statement.actions[5].column_default.is_string);
    EXPECT_EQ(statement.actions[5].column_default.value, "1");
}

TEST(MySQLDDLParser, CreateTable)
{
    {
        const auto schema = create(R"(
            CREATE TABLE `orders` (
              `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT COMMENT 'the id, with a comma',
              `flag` bit(1) NOT NULL DEFAULT b'0',
              `kind` enum('a','b''c','d,e') CHARACTER SET latin1 COLLATE latin1_bin DEFAULT 'a',
              `duration` time(3) DEFAULT NULL,
              `created` timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
              `amount` decimal(16,2) unsigned zerofill DEFAULT '0.00',
              `plain_decimal` DECIMAL,
              `name` varchar(255) CHARACTER SET utf8 COLLATE utf8_bin NOT NULL DEFAULT 'NULL is not a keyword here',
              `payload` json DEFAULT NULL,
              `parent_id` bigint(20) unsigned DEFAULT NULL,
              `total` int GENERATED ALWAYS AS ((`id` + 1)) STORED NOT NULL,
              `checked` int CHECK (`checked` IS NOT NULL OR `id` > 0),
              PRIMARY KEY `pk_id`(`id`) USING BTREE,
              UNIQUE KEY `uk_name` (`name`(10)) USING BTREE,
              KEY `idx_created` (`created` DESC),
              CONSTRAINT `fk_parent` FOREIGN KEY (`parent_id`) REFERENCES `orders` (`id`) ON DELETE SET NULL ON UPDATE CASCADE
            ) ENGINE=InnoDB AUTO_INCREMENT=42 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci ROW_FORMAT=DYNAMIC COMMENT='a table, (with) punctuation'
            /*!50100 PARTITION BY HASH (`id`) PARTITIONS 4 */)");

        EXPECT_EQ(describe(schema),
            "id bigint unsigned NOT NULL, flag bit(1) NOT NULL, kind enum('a','b''c','d,e') CHARSET latin1, duration time(3), "
            "created timestamp(6) NOT NULL, amount decimal(16,2) unsigned, plain_decimal decimal(10,0), "
            "name varchar(255) NOT NULL CHARSET utf8mb3, payload json, parent_id bigint unsigned, total int NOT NULL, checked int");
        EXPECT_EQ(schema.key_name, "PRIMARY");
        EXPECT_EQ(schema.key_columns, Strings{"id"});
        EXPECT_EQ(schema.default_charset, "utf8mb4");
    }

    /// The columns of the primary key are not nullable, even if it is not said; the same for `AUTO_INCREMENT`.
    {
        const auto schema = create("create table test(id bigint auto_increment, name varchar(11), primary key(id))", "latin1");
        EXPECT_EQ(describe(schema), "id bigint NOT NULL, name varchar(11) CHARSET latin1");
        EXPECT_EQ(schema.key_columns, Strings{"id"});
    }

    /// A collation of MariaDB without a character set in its name: the character set is the one of the context.
    {
        const auto schema = create(
            "CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(10) COLLATE uca1400_ai_ci, b VARCHAR(10) CHARACTER SET latin1 COLLATE uca1400_ai_ci) "
            "DEFAULT CHARSET=latin1 COLLATE=uca1400_as_cs", "utf8mb4");
        EXPECT_EQ(describe(schema), "id int NOT NULL, a varchar(10) CHARSET latin1, b varchar(10) CHARSET latin1");
        EXPECT_EQ(schema.default_charset, "latin1");
    }
    {
        const auto schema = create("CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(10) COLLATE uca1400_ai_ci) COLLATE=uca1400_ai_ci", "utf8mb4");
        EXPECT_EQ(describe(schema), "id int NOT NULL, a varchar(10) CHARSET utf8mb4");
        EXPECT_EQ(schema.default_charset, "utf8mb4");
    }
    /// Such a collation of the table does not change its character set.
    {
        auto schema = create("CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=latin1", "utf8mb4");
        alter(schema, "ALTER TABLE t DEFAULT COLLATE uca1400_ai_ci");
        EXPECT_EQ(schema.default_charset, "latin1");
        alter(schema, "ALTER TABLE t ADD COLUMN s VARCHAR(10)");
        EXPECT_EQ(describe(schema), "id int NOT NULL, s varchar(10) CHARSET latin1");
        alter(schema, "ALTER TABLE t COLLATE = uca1400_as_cs, ADD COLUMN u VARCHAR(10)");
        EXPECT_EQ(describe(schema), "id int NOT NULL, s varchar(10) CHARSET latin1, u varchar(10) CHARSET latin1");
        EXPECT_EQ(schema.default_charset, "latin1");
    }
    EXPECT_EQ(getCharsetOfCollation("uca1400_ai_ci"), "");
    EXPECT_EQ(getCharsetOfCollation("utf8mb4_uca1400_ai_ci"), "utf8mb4");
    {
        const auto schema = create("CREATE TABLE t (a INT, b INT PRIMARY KEY, c INT KEY)");
        EXPECT_EQ(describe(schema), "a int, b int NOT NULL, c int NOT NULL");
    }

    /// Without a primary key the first unique key whose columns are not nullable identifies the rows.
    {
        const auto schema = create(
            "CREATE TABLE t (a INT NOT NULL, b INT, c INT NOT NULL UNIQUE, UNIQUE KEY nullable_key (a, b), UNIQUE KEY good_key (c, a))");
        EXPECT_EQ(schema.key_name, "c");
        EXPECT_EQ(schema.key_columns, Strings{"c"});
    }
    {
        const auto schema = create("CREATE TABLE t (a INT NOT NULL, b INT, UNIQUE KEY nullable_key (a, b), KEY k (a))");
        EXPECT_TRUE(schema.key_columns.empty());
    }

    /// A key whose values cannot identify the rows in ClickHouse (an `ENUM` or a `SET` with an empty string among
    /// its values) is passed over if the table has a key which can: any of them identifies the rows in MySQL.
    {
        const auto schema = create(
            "CREATE TABLE t (id INT NOT NULL, e ENUM('', 'x') NOT NULL, v INT, UNIQUE KEY bad (e), UNIQUE KEY good (id))");
        EXPECT_EQ(schema.key_name, "good");
        EXPECT_EQ(schema.key_columns, Strings{"id"});
        EXPECT_TRUE(schema.getReasonKeyCannotIdentifyRows(schema.key_columns).empty());
    }
    {
        const auto schema = create(
            "CREATE TABLE t (id INT NOT NULL, s SET('a', '') NOT NULL, v INT, w INT NOT NULL, PRIMARY KEY (s), "
            "UNIQUE KEY nullable_key (id, v), UNIQUE KEY good (w, id))");
        EXPECT_EQ(schema.key_name, "good");
        EXPECT_EQ(schema.key_columns, (Strings{"w", "id"}));
    }
    /// The values of an `ENUM` are without the spaces at their ends: a value of spaces is the empty string.
    {
        const auto schema = create("CREATE TABLE t (id INT NOT NULL UNIQUE, e ENUM('x', '  ') PRIMARY KEY)");
        EXPECT_EQ(schema.key_name, "id");
    }
    /// The same value twice among the values of an `ENUM` or a `SET` (MySQL accepts it when the mode is not strict).
    {
        const auto schema = create("CREATE TABLE t (id INT NOT NULL UNIQUE, e ENUM('a', 'a') PRIMARY KEY)");
        EXPECT_EQ(schema.key_name, "id");
    }
    {
        const auto schema = create("CREATE TABLE t (s SET('a', 'b', 'a') PRIMARY KEY, v INT)");
        EXPECT_FALSE(schema.getReasonKeyCannotIdentifyRows(schema.key_columns).empty());
    }
    /// A comma in a member of a `SET`: the set of `a,b` and the set of `a` and `b` are the same string.
    {
        const auto schema = create("CREATE TABLE t (id INT NOT NULL UNIQUE, s SET('a,b', 'a', 'b') PRIMARY KEY)");
        EXPECT_EQ(schema.key_name, "id");
    }
    {
        const auto schema = create("CREATE TABLE t (s SET('a,b', 'a', 'b') PRIMARY KEY, v INT)");
        EXPECT_FALSE(schema.getReasonKeyCannotIdentifyRows(schema.key_columns).empty());
    }
    /// If no key can, it is the first one, and the reason is told about it.
    {
        const auto schema = create("CREATE TABLE t (id INT, e ENUM('', 'x') NOT NULL, UNIQUE KEY bad (e), UNIQUE KEY nullable_key (id))");
        EXPECT_EQ(schema.key_name, "bad");
        EXPECT_FALSE(schema.getReasonKeyCannotIdentifyRows(schema.key_columns).empty());
    }

    /// The binary character set of the table or of the database makes the columns binary, as the one of a column does.
    {
        const auto schema = create("CREATE TABLE t (a CHAR(4), b VARCHAR(10), c TEXT, d CHAR(4) CHARACTER SET latin1, e ENUM('x'))", "binary");
        EXPECT_EQ(describe(schema), "a binary(4), b varbinary(10), c blob, d char(4) CHARSET latin1, e enum('x') CHARSET binary");
    }
    {
        auto schema = create("CREATE TABLE t (a CHAR(4)) DEFAULT CHARSET = binary");
        EXPECT_EQ(describe(schema), "a binary(4)");
        alter(schema, "ALTER TABLE t ADD COLUMN b CHAR(8), ADD COLUMN c VARCHAR(3) CHARACTER SET utf8mb4, MODIFY a CHAR(5)");
        EXPECT_EQ(describe(schema), "a binary(5), b binary(8), c varchar(3) CHARSET utf8mb4");
    }

    /// The names.
    {
        const auto statement = parseStatement("CREATE TABLE IF NOT EXISTS `my-db`.`1 table` (`select` INT PRIMARY KEY, `1col` INT, `a``b` INT)");
        EXPECT_EQ(statement.table.database, "my-db");
        EXPECT_EQ(statement.table.table, "1 table");
        EXPECT_TRUE(statement.if_not_exists);
        EXPECT_EQ(statement.columns.at(0).name, "select");
        EXPECT_EQ(statement.columns.at(1).name, "1col");
        EXPECT_EQ(statement.columns.at(2).name, "a`b");
    }
    {
        const auto statement = parseStatement(R"(CREATE TABLE "t" ("a" INT PRIMARY KEY, b VARCHAR(10) DEFAULT 'x\'y'))", sql_mode_ansi_quotes);
        EXPECT_EQ(statement.table.table, "t");
        EXPECT_EQ(statement.columns.at(0).name, "a");
    }

    EXPECT_TRUE(parseStatement("CREATE TEMPORARY TABLE t (a INT)").temporary);
    EXPECT_TRUE(parseStatement("CREATE OR REPLACE TABLE t (a INT)").or_replace);
    {
        /// MariaDB: the database is dropped with its tables and created again, see `MySQLReplicationHandler::dropAllTables`.
        const auto statement = parseStatement("CREATE OR REPLACE DATABASE db CHARACTER SET latin1");
        EXPECT_EQ(statement.kind, Kind::CreateDatabase);
        EXPECT_EQ(statement.database, "db");
        EXPECT_TRUE(statement.or_replace);
    }

    {
        const auto statement = parseStatement("create table test.order_bak like test.`order`");
        EXPECT_EQ(statement.kind, Kind::CreateTable);
        EXPECT_EQ(statement.table.table, "order_bak");
        ASSERT_TRUE(statement.like_table);
        EXPECT_EQ(statement.like_table->database, "test");
        EXPECT_EQ(statement.like_table->table, "order");
    }
    EXPECT_TRUE(parseStatement("CREATE TABLE t (LIKE other)").like_table.has_value());

    /// The structure is a result of a query.
    EXPECT_TRUE(parseStatement("CREATE TABLE t AS SELECT * FROM other").as_select);
    EXPECT_TRUE(parseStatement("CREATE TABLE t SELECT 1 AS a").as_select);
    EXPECT_TRUE(parseStatement("CREATE TABLE t (a INT PRIMARY KEY) ENGINE=InnoDB SELECT b FROM other").as_select);
    /// This is how MySQL writes `CREATE TABLE ... SELECT` to the binary log: the columns are all there.
    EXPECT_FALSE(parseStatement("CREATE TABLE `t` (`a` int NOT NULL, PRIMARY KEY (`a`)) START TRANSACTION").as_select);

    /// A statement about a table which is not understood tells which table it is about.
    {
        const auto statement = parseStatement("CREATE TABLE t (a SOME_NEW_TYPE(1))");
        EXPECT_EQ(statement.kind, Kind::CreateTable);
        EXPECT_EQ(statement.table.table, "t");
        EXPECT_FALSE(statement.parse_error.empty());
    }
}

TEST(MySQLDDLParser, AlterTable)
{
    TableSchema schema = create("CREATE TABLE t (id INT PRIMARY KEY, a INT, b VARCHAR(10), c DATETIME)");

    /// Several clauses, the options of the algorithm, the positions.
    {
        const auto result = alter(schema, "ALTER TABLE t ADD COLUMN x varchar(32), ADD y INT NOT NULL DEFAULT 5 FIRST, ADD COLUMN z INT AFTER a, ALGORITHM=INSTANT, LOCK=NONE");
        EXPECT_EQ(describe(schema), "y int NOT NULL, id int NOT NULL, a int, z int, b varchar(10) CHARSET utf8mb4, c datetime, x varchar(32) CHARSET utf8mb4");
        EXPECT_TRUE(result.resync_reason.empty());
    }

    /// The default values of the new columns.
    {
        const auto statement = parseStatement(
            "ALTER TABLE t ADD d1 INT DEFAULT -5, ADD d2 VARCHAR(5) DEFAULT 'it''s', ADD d3 DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, "
            "ADD d4 INT DEFAULT (1 + 1), ADD d5 INT, ADD d6 INT DEFAULT NULL, ADD d7 BIT(1) DEFAULT b'1', ADD d8 INT AS (a + 1) VIRTUAL, ADD d9 BOOL DEFAULT TRUE");
        ASSERT_EQ(statement.actions.size(), 9);
        EXPECT_EQ(statement.actions[0].column_default.kind, ColumnDefaultValue::Kind::Literal);
        EXPECT_EQ(statement.actions[0].column_default.value, "-5");
        EXPECT_EQ(statement.actions[1].column_default.value, "it's");
        EXPECT_EQ(statement.actions[2].column_default.kind, ColumnDefaultValue::Kind::CurrentTimestamp);
        EXPECT_EQ(statement.actions[3].column_default.kind, ColumnDefaultValue::Kind::Expression);
        EXPECT_EQ(statement.actions[4].column_default.kind, ColumnDefaultValue::Kind::None);
        EXPECT_EQ(statement.actions[5].column_default.kind, ColumnDefaultValue::Kind::Null);
        EXPECT_EQ(statement.actions[6].column_default.value, "1");
        EXPECT_EQ(statement.actions[7].column_default.kind, ColumnDefaultValue::Kind::Expression);
        EXPECT_EQ(statement.actions[8].column_default.value, "1");
    }

    /// `CHANGE` renames and redefines; the name after `AFTER` is the new name of a column:
    /// MySQL does not accept the old name of a column which the same statement renames.
    {
        TableSchema copy = schema;
        EXPECT_THROW(alter(copy, "ALTER TABLE t MODIFY COLUMN b varchar(20) AFTER c, RENAME COLUMN c TO created"), Exception);
    }
    {
        const auto result = alter(schema,
            "ALTER TABLE `t` CHANGE COLUMN b title varchar(1024) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci NULL DEFAULT NULL COMMENT 'a, b' AFTER created, "
            "CHANGE a aa BIGINT, MODIFY COLUMN z INT(17) AFTER aa, DROP COLUMN x, RENAME COLUMN c TO created");
        EXPECT_EQ(describe(schema), "y int NOT NULL, id int NOT NULL, aa bigint, z int, created datetime, title varchar(1024) CHARSET utf8mb3");
        ASSERT_EQ(result.renamed_columns.size(), 3);
        EXPECT_TRUE(result.resync_reason.empty());
    }

    /// The names of the columns are case insensitive.
    alter(schema, "ALTER TABLE t DROP COLUMN Y, MODIFY TITLE TEXT");
    EXPECT_EQ(describe(schema), "id int NOT NULL, aa bigint, z int, created datetime, TITLE text CHARSET utf8mb4");

    /// The character sets.
    alter(schema, "ALTER TABLE t CONVERT TO CHARACTER SET latin1 COLLATE latin1_swedish_ci");
    EXPECT_EQ(schema.columns.back().charset, "latin1");
    EXPECT_EQ(schema.default_charset, "latin1");
    alter(schema, "ALTER TABLE t DEFAULT CHARSET=gbk, ADD COLUMN g CHAR(3)");
    EXPECT_EQ(schema.columns.back().charset, "gbk");

    /// What does not change the columns.
    for (const char * query : {
        "ALTER TABLE t ADD INDEX i (aa), ADD KEY k (z) USING BTREE, ADD FULLTEXT INDEX f (TITLE), DROP FOREIGN KEY fk",
        "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (aa) REFERENCES other (id) ON DELETE SET NULL",
        "ALTER TABLE t ENGINE=InnoDB, AUTO_INCREMENT=100, COMMENT='x', ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8",
        "ALTER TABLE t ALTER COLUMN aa SET DEFAULT 5, ALTER INDEX i INVISIBLE, FORCE",
        "ALTER TABLE t ADD PARTITION (PARTITION p3 VALUES LESS THAN (100))",
        "ALTER TABLE t ORDER BY aa, z",
        "ALTER TABLE t ADD INDEX i2 (z), ORDER BY aa DESC, z ASC",
        "ALTER TABLE t ANALYZE PARTITION p0, p1",
        "ALTER TABLE t REBUILD PARTITION ALL",
        "ALTER TABLE t DROP INDEX i, DROP KEY k",
        "ALTER TABLE t ADD UNIQUE KEY u (aa)",
        "ALTER ONLINE IGNORE TABLE t REORGANIZE PARTITION p0 INTO (PARTITION p0 VALUES LESS THAN (5))"})
    {
        const String before = describe(schema);
        const auto result = alter(schema, query);
        EXPECT_EQ(describe(schema), before) << query;
        EXPECT_TRUE(result.resync_reason.empty()) << query;
    }

    /// What needs the table to be read again.
    for (const char * query : {
        "ALTER TABLE t DROP PRIMARY KEY",
        "ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (id, aa)",
        "ALTER TABLE t MODIFY id BIGINT NOT NULL",
        "ALTER TABLE t CHANGE id new_id INT NOT NULL",
        "ALTER TABLE t RENAME COLUMN id TO new_id",
        "ALTER TABLE t DROP COLUMN id",
        "ALTER TABLE t RENAME COLUMN aa TO z, RENAME COLUMN z TO aa",
        "ALTER TABLE t CHANGE aa Z INT, CHANGE z AA BIGINT",
        "ALTER TABLE t DROP COLUMN z, RENAME COLUMN aa TO z",
        "ALTER TABLE t DROP PARTITION p0, p1",
        "ALTER TABLE t TRUNCATE PARTITION p0",
        "ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE other WITHOUT VALIDATION",
        "ALTER TABLE t IMPORT TABLESPACE",
        "DROP INDEX `PRIMARY` ON t"})
    {
        TableSchema copy = schema;
        const auto result = alter(copy, query);
        EXPECT_FALSE(result.resync_reason.empty()) << query;
    }

    /// The other table of an exchange of a partition.
    {
        const auto statement = parseStatement("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE db2.other");
        ASSERT_EQ(statement.actions.size(), 1);
        EXPECT_EQ(statement.actions[0].new_table.database, "db2");
        EXPECT_EQ(statement.actions[0].new_table.table, "other");
    }

    /// A rename.
    {
        const auto result = alter(schema, "ALTER TABLE t RENAME TO `db2`.`t2`");
        ASSERT_TRUE(result.new_table);
        EXPECT_EQ(result.new_table->database, "db2");
        EXPECT_EQ(result.new_table->table, "t2");
    }

    /// A statement which does not correspond to the structure cannot be applied.
    {
        TableSchema copy = schema;
        const Statement statement = parseStatement("ALTER TABLE t DROP COLUMN no_such_column");
        EXPECT_THROW(applyAlterActions(copy, statement.actions), Exception);
        const Statement add_existing = parseStatement("ALTER TABLE t ADD COLUMN aa INT");
        EXPECT_THROW(applyAlterActions(copy, add_existing.actions), Exception);
        const Statement after_missing = parseStatement("ALTER TABLE t ADD COLUMN q INT AFTER no_such_column");
        EXPECT_THROW(applyAlterActions(copy, after_missing.actions), Exception);
    }

    /// A clause which is not known.
    {
        const auto statement = parseStatement("ALTER TABLE db.t FROBNICATE COLUMN a");
        EXPECT_EQ(statement.kind, Kind::AlterTable);
        EXPECT_EQ(statement.table.table, "t");
        EXPECT_FALSE(statement.parse_error.empty());
    }
}

TEST(MySQLDDLParser, DropRenameTruncate)
{
    {
        const auto statement = parseStatement("DROP TABLE `a`,`b` /* generated by server */");
        EXPECT_EQ(statement.kind, Kind::DropTable);
        ASSERT_EQ(statement.tables.size(), 2);
        EXPECT_EQ(statement.tables[0].table, "a");
        EXPECT_EQ(statement.tables[1].table, "b");
    }
    {
        const auto statement = parseStatement("DROP TABLE IF EXISTS db.t1, t2 CASCADE");
        ASSERT_EQ(statement.tables.size(), 2);
        EXPECT_EQ(statement.tables[0].database, "db");
        EXPECT_TRUE(statement.if_exists);
    }
    EXPECT_TRUE(parseStatement("DROP TEMPORARY TABLE IF EXISTS t").temporary);

    {
        const auto statement = parseStatement("RENAME TABLE t TO t_old, db.t_new TO t");
        EXPECT_EQ(statement.kind, Kind::RenameTable);
        ASSERT_EQ(statement.renames.size(), 2);
        EXPECT_EQ(statement.renames[0].first.table, "t");
        EXPECT_EQ(statement.renames[0].second.table, "t_old");
        EXPECT_EQ(statement.renames[1].first.database, "db");
        EXPECT_EQ(statement.renames[1].second.table, "t");
    }

    EXPECT_EQ(parseStatement("TRUNCATE tbl").table.table, "tbl");
    EXPECT_EQ(parseStatement("TRUNCATE TABLE db.tbl").kind, Kind::TruncateTable);
    EXPECT_EQ(parseStatement("TRUNCATE TABLE db.tbl").table.database, "db");

    {
        const auto statement = parseStatement("DROP DATABASE IF EXISTS `my-db`");
        EXPECT_EQ(statement.kind, Kind::DropDatabase);
        EXPECT_EQ(statement.database, "my-db");
    }
    {
        const auto statement = parseStatement("ALTER DATABASE db CHARACTER SET = latin1");
        EXPECT_EQ(statement.kind, Kind::AlterDatabase);
        EXPECT_EQ(statement.database, "db");
        EXPECT_EQ(statement.charset, "latin1");
    }
    {
        const auto statement = parseStatement("CREATE DATABASE IF NOT EXISTS `my-db` DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci");
        EXPECT_EQ(statement.kind, Kind::CreateDatabase);
        EXPECT_EQ(statement.database, "my-db");
        EXPECT_EQ(statement.charset, "latin1");
        EXPECT_TRUE(statement.if_not_exists);
    }
    {
        /// The character set is the one of the server.
        const auto statement = parseStatement("create schema db");
        EXPECT_EQ(statement.kind, Kind::CreateDatabase);
        EXPECT_EQ(statement.database, "db");
        EXPECT_EQ(statement.charset, "");
        EXPECT_FALSE(statement.if_not_exists);
    }
    EXPECT_EQ(parseStatement("CREATE DATABASE db COLLATE utf8mb4_0900_ai_ci").charset, "utf8mb4");
}

TEST(MySQLDDLParser, DataTypes)
{
    /// As MySQL shows the types and as the people write them.
    const std::pair<const char *, const char *> types[] = {
        {"tinyint(1)", "tinyint"},
        {"BOOLEAN", "tinyint"},
        {"int(11) unsigned", "int unsigned"},
        {"INTEGER UNSIGNED ZEROFILL", "int unsigned"},
        {"int(10) zerofill", "int unsigned"},
        {"mediumint", "mediumint"},
        {"bigint unsigned", "bigint unsigned"},
        {"SERIAL", "bigint unsigned"},
        {"float", "float"},
        {"float(10,3)", "float(10,3)"},
        {"double(12, 4) unsigned", "double(12,4) unsigned"},
        {"float(30)", "double"},
        {"double precision", "double"},
        {"REAL", "double"},
        {"decimal", "decimal(10,0)"},
        {"DECIMAL(20)", "decimal(20,0)"},
        {"numeric(65,30)", "decimal(65,30)"},
        {"decimal(10,2) unsigned", "decimal(10,2) unsigned"},
        {"date", "date"},
        {"datetime", "datetime"},
        {"datetime(6)", "datetime(6)"},
        {"timestamp(3)", "timestamp(3)"},
        {"time", "time"},
        {"time(6)", "time(6)"},
        {"year(4)", "year"},
        {"char", "char(1)"},
        {"char(36)", "char(36)"},
        {"varchar(255)", "varchar(255)"},
        {"national varchar(10)", "varchar(10)"},
        {"character varying(10)", "varchar(10)"},
        {"tinytext", "tinytext"},
        {"longtext", "longtext"},
        {"long varchar", "mediumtext"},
        {"binary(16)", "binary(16)"},
        {"char(4) byte", "binary(4)"},
        {"varbinary(100)", "varbinary(100)"},
        {"mediumblob", "mediumblob"},
        {"long varbinary", "mediumblob"},
        {"varchar(10) character set binary", "varbinary(10)"},
        {"bit", "bit(1)"},
        {"bit(64)", "bit(64)"},
        {"enum('a','b')", "enum('a','b')"},
        {"set('x','y','it''s')", "set('x','y','it''s')"},
        {"json", "json"},
        {"geometry", "geometry"},
        {"point", "geometry"},
        {"multipolygon", "geometry"},
        {"vector(3)", "vector(3)"},
    };

    for (const auto & [text, expected] : types)
    {
        const ColumnDataType type = parseColumnDataType(text);
        EXPECT_EQ(type.toString(), expected) << text;
        /// The canonical form is read back as the same type.
        EXPECT_EQ(parseColumnDataType(type.toString()), type) << text;
    }

    EXPECT_THROW(parseColumnDataType("no_such_type"), Exception);
    EXPECT_THROW(parseColumnDataType("decimal(100, 2)"), Exception);
    EXPECT_THROW(parseColumnDataType("bit(65)"), Exception);
}
