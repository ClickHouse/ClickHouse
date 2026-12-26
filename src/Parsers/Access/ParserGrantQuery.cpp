#include <Parsers/Access/ParserGrantQuery.h>

#include <Access/Common/AccessRightsElement.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/Access/ASTGrantQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ParserRolesOrUsersSet.h>
#include <Parsers/Access/parseAccessRightsElements.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
}

namespace
{
    bool parseCurrentGrants(IParser::Pos & pos, Expected & expected, AccessRightsElements & elements)
    {
        if (ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected))
        {
            if (!parseAccessRightsElementsWithoutOptions(pos, expected, elements))
                return false;

            if (!ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
                return false;
        }
        else
        {
            AccessRightsElement default_element(AccessType::ALL);

            if (!ParserKeyword{Keyword::ON}.ignore(pos, expected))
                return false;

            String database_name;
            String table_name;
            bool wildcard = false;
            bool default_database = false;
            if (!parseDatabaseAndTableNameOrAsterisks(pos, expected, database_name, table_name, wildcard, default_database))
                return false;

            default_element.database = database_name;
            default_element.table = table_name;
            default_element.wildcard = wildcard;
            default_element.default_database = default_database;
            elements.push_back(std::move(default_element));
        }

        return true;
    }


    bool parseRoles(IParser::Pos & pos, Expected & expected, bool is_revoke, bool id_mode, boost::intrusive_ptr<ASTRolesOrUsersSet> & roles)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            ParserRolesOrUsersSet roles_p;
            roles_p.allowRoles().useIDMode(id_mode).allowQueryParameters();
            if (is_revoke)
                roles_p.allowAll();

            ASTPtr ast;
            if (!roles_p.parse(pos, ast, expected))
                return false;

            roles = boost::static_pointer_cast<ASTRolesOrUsersSet>(ast);
            return true;
        });
    }


    bool parseToGrantees(IParser::Pos & pos, Expected & expected, bool is_revoke, boost::intrusive_ptr<ASTRolesOrUsersSet> & grantees)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserKeyword{is_revoke ? Keyword::FROM : Keyword::TO}.ignore(pos, expected))
                return false;

            ASTPtr ast;
            ParserRolesOrUsersSet roles_p;
            roles_p.allowRoles().allowUsers().allowCurrentUser().allowAll(is_revoke).allowQueryParameters();
            if (!roles_p.parse(pos, ast, expected))
                return false;

            grantees = boost::static_pointer_cast<ASTRolesOrUsersSet>(ast);
            return true;
        });
    }

    bool parseOnCluster(IParserBase::Pos & pos, Expected & expected, String & cluster)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            return ParserKeyword{Keyword::ON}.ignore(pos, expected) && ASTQueryWithOnCluster::parse(pos, cluster, expected);
        });
    }
}


bool ParserGrantQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (attach_mode && !ParserKeyword{Keyword::ATTACH}.ignore(pos, expected))
        return false;

    bool is_replace = false;
    bool is_revoke = false;
    if (ParserKeyword{Keyword::REVOKE}.ignore(pos, expected))
        is_revoke = true;
    else if (!ParserKeyword{Keyword::GRANT}.ignore(pos, expected))
        return false;

    String cluster;
    parseOnCluster(pos, expected, cluster);

    bool grant_option = false;
    bool admin_option = false;
    if (is_revoke)
    {
        if (ParserKeyword{Keyword::GRANT_OPTION_FOR}.ignore(pos, expected))
            grant_option = true;
        else if (ParserKeyword{Keyword::ADMIN_OPTION_FOR}.ignore(pos, expected))
            admin_option = true;
    }

    AccessRightsElements elements;
    Strings unknown_access_types;
    boost::intrusive_ptr<ASTRolesOrUsersSet> roles;

    bool current_grants = false;
    if (!is_revoke && ParserKeyword{Keyword::CURRENT_GRANTS}.ignore(pos, expected))
    {
        current_grants = true;
        if (!parseCurrentGrants(pos, expected, elements))
            return false;
    }
    else
    {
        bool parsed_elements = attach_mode ? parseStoredAccessRightsElements(pos, expected, is_revoke, elements, unknown_access_types)
                                           : parseAccessRightsElementsWithoutOptions(pos, expected, elements);
        if (!parsed_elements && !parseRoles(pos, expected, is_revoke, attach_mode, roles))
            return false;
    }

    if (cluster.empty())
        parseOnCluster(pos, expected, cluster);

    boost::intrusive_ptr<ASTRolesOrUsersSet> grantees;
    if (!parseToGrantees(pos, expected, is_revoke, grantees) && !allow_no_grantees)
        return false;

    if (cluster.empty())
        parseOnCluster(pos, expected, cluster);

    if (!is_revoke)
    {
        if (ParserKeyword{Keyword::WITH_GRANT_OPTION}.ignore(pos, expected))
            grant_option = true;
        else if (ParserKeyword{Keyword::WITH_ADMIN_OPTION}.ignore(pos, expected))
            admin_option = true;

        if (ParserKeyword{Keyword::WITH_REPLACE_OPTION}.ignore(pos, expected))
            is_replace = true;
    }

    if (cluster.empty())
        parseOnCluster(pos, expected, cluster);

    if (grant_option && roles)
        throw Exception(ErrorCodes::SYNTAX_ERROR, "GRANT OPTION should be specified for access types");
    if (admin_option && !elements.empty())
        throw Exception(ErrorCodes::SYNTAX_ERROR, "ADMIN OPTION should be specified for roles");

    if (grant_option)
    {
        for (auto & element : elements)
            element.grant_option = true;
    }


    bool replace_access = false;
    bool replace_role = false;
    if (is_replace)
    {
        if (roles)
            replace_role = true;
        else
            replace_access = true;
    }

    if (!is_revoke && !attach_mode)
        elements.throwIfNotGrantable();

    auto query = make_intrusive<ASTGrantQuery>();
    node = query;

    query->is_revoke = is_revoke;
    query->attach_mode = attach_mode;
    query->cluster = std::move(cluster);
    query->access_rights_elements = std::move(elements);
    query->roles = std::move(roles);
    if (query->roles && query->roles->hasQueryParameters())
        query->children.push_back(query->roles);
    query->grantees = std::move(grantees);
    if (query->grantees && query->grantees->hasQueryParameters())
        query->children.push_back(query->grantees);
    query->admin_option = admin_option;
    query->replace_access = replace_access;
    query->replace_granted_roles = replace_role;
    query->current_grants = current_grants;
    query->unknown_access_types = std::move(unknown_access_types);

    return true;
}

MapWithMemoryTracking<String, Documentation> ParserGrantQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["GRANT"] =
    {
        .description = R"DOCS_MD(
- Grants [privileges](#privileges) to ClickHouse user accounts or roles.
- Assigns roles to user accounts or to the other roles.

To revoke privileges, use the [REVOKE](/reference/statements/revoke) statement. Also you can list granted privileges with the [SHOW GRANTS](/reference/statements/show#show-grants) statement.

<Note>
ClickHouse Cloud does not support `GRANT ALL` or `GRANT TABLE ENGINE`. See [GRANT in ClickHouse Cloud](#grant-in-clickhouse-cloud) for other ways to grant broad access to a service or a database.
</Note>

## Granting Privilege Syntax {#granting-privilege-syntax}

```sql
GRANT [ON CLUSTER cluster_name] privilege[(column_name [,...])] [,...] ON {db.table[*]|db[*].*|*.*|table[*]|*} TO {user | role | CURRENT_USER} [,...] [WITH GRANT OPTION] [WITH REPLACE OPTION]
```

- `privilege` — Type of privilege.
- `role` — ClickHouse user role.
- `user` — ClickHouse user account.

The `WITH GRANT OPTION` clause grants `user` or `role` with permission to execute the `GRANT` query. Users can grant privileges of the same scope they have and less.
The `WITH REPLACE OPTION` clause replace old privileges by new privileges for the `user` or `role`, if is not specified it appends privileges.

## Assigning Role Syntax {#assigning-role-syntax}

```sql
GRANT [ON CLUSTER cluster_name] role [,...] TO {user | another_role | CURRENT_USER} [,...] [WITH ADMIN OPTION] [WITH REPLACE OPTION]
```

- `role` — ClickHouse user role.
- `user` — ClickHouse user account.

The `WITH ADMIN OPTION` clause grants [ADMIN OPTION](#admin-option) privilege to `user` or `role`.
The `WITH REPLACE OPTION` clause replace old roles by new role for the `user` or `role`, if is not specified it appends roles.

## Grant Current Grants Syntax {#grant-current-grants-syntax}
```sql
GRANT CURRENT GRANTS{(privilege[(column_name [,...])] [,...] ON {db.table|db.*|*.*|table|*}) | ON {db.table|db.*|*.*|table|*}} TO {user | role | CURRENT_USER} [,...] [WITH GRANT OPTION] [WITH REPLACE OPTION]
```

-   `privilege` — Type of privilege.
-   `role` — ClickHouse user role.
-   `user` — ClickHouse user account.

Using the `CURRENT GRANTS` statement allows you to give all specified privileges to the given user or role.
If none of the privileges were specified, then the given user or role will receive all available privileges for `CURRENT_USER`.

## Usage {#usage}

To use `GRANT`, your account must have the `GRANT OPTION` privilege. You can grant privileges only inside the scope of your account privileges.

For example, administrator has granted privileges to the `john` account by the query:

```sql
GRANT SELECT(x,y) ON db.table TO john WITH GRANT OPTION
```

It means that `john` has the permission to execute:

- `SELECT x,y FROM db.table`.
- `SELECT x FROM db.table`.
- `SELECT y FROM db.table`.

`john` can't execute `SELECT z FROM db.table`. The `SELECT * FROM db.table` also is not available. Processing this query, ClickHouse does not return any data, even `x` and `y`. The only exception is if a table contains only `x` and `y` columns. In this case ClickHouse returns all the data.

Also `john` has the `GRANT OPTION` privilege, so it can grant other users with privileges of the same or smaller scope.

Access to the `system` database is always allowed (since this database is used for processing queries).

<Note>
While there are many system tables which new users can access by default, they may not be able to access every system table by default without grants. Some system tables are restricted in ClickHouse Cloud; see [GRANT in ClickHouse Cloud](#grant-in-clickhouse-cloud).
</Note>

You can grant multiple privileges to multiple accounts in one query. The query `GRANT SELECT, INSERT ON *.* TO john, robin` allows accounts `john` and `robin` to execute the `INSERT` and `SELECT` queries over all the tables in all the databases on the server.

## GRANT in ClickHouse Cloud {#grant-in-clickhouse-cloud}

Everything else on this page applies to both ClickHouse Cloud and self-managed ClickHouse. The [differences in ClickHouse Cloud](/products/cloud/guides/cloud-compatibility) that affect `GRANT` are:

- The [`ALL`](#all) and [`TABLE ENGINE`](#table-engine) privileges are not supported. `GRANT ALL` and `GRANT TABLE ENGINE` fail for every user, including `default`.
- Access to certain system tables, such as `system.zookeeper`, is restricted for security reasons.

Instead of `GRANT ALL`:

- To give a user full administrative access to the service, grant `default_role`. See [Manage database users](/products/cloud/guides/security/cloud-access-management/manage-database-users#database-permissions).
- To give a role every privilege you can grant on one database, use `GRANT CURRENT GRANTS ON db.* TO role`. It copies your privileges at the time you run it. See [How to create a user and role with full access to a single database in ClickHouse Cloud](/resources/support-center/knowledge-base/security/cloud-user-and-role-with-full-access-to-one-database).
- For narrower access, create a role with [`CREATE ROLE`](/reference/statements/create/role) and grant it only the [privileges](#privileges) it needs. In the Cloud console, you can also manage database access with [custom roles](/products/cloud/guides/security/cloud-access-management/manage-custom-roles#manage-database-roles).

## Wildcard grants {#wildcard-grants}

Specifying privileges you can use asterisk (`*`) instead of a table or a database name. For example, the `GRANT SELECT ON db.* TO john` query allows `john` to execute the `SELECT` query over all the tables in `db` database.
Also, you can omit database name. In this case privileges are granted for current database.
For example, `GRANT SELECT ON * TO john` grants the privilege on all the tables in the current database, `GRANT SELECT ON mytable TO john` grants the privilege on the `mytable` table in the current database.

<Note>
The feature described below is available starting with the 24.10 ClickHouse version.
</Note>

You can also put asterisks at the end of a table or a database name. This feature allows you to grant privileges on an abstract prefix of the table's path.
Example: `GRANT SELECT ON db.my_tables* TO john`. This query allows `john` to execute the `SELECT` query over all the `db` database tables with the prefix `my_tables*`.

More examples:

`GRANT SELECT ON db.my_tables* TO john`
```sql
SELECT * FROM db.my_tables -- granted
SELECT * FROM db.my_tables_0 -- granted
SELECT * FROM db.my_tables_1 -- granted

SELECT * FROM db.other_table -- not_granted
SELECT * FROM db2.my_tables -- not_granted
```

`GRANT SELECT ON db*.* TO john`
```sql
SELECT * FROM db.my_tables -- granted
SELECT * FROM db.my_tables_0 -- granted
SELECT * FROM db.my_tables_1 -- granted
SELECT * FROM db.other_table -- granted
SELECT * FROM db2.my_tables -- granted
```

All newly created tables within granted paths will automatically inherit all grants from their parents.
For example, if you run the `GRANT SELECT ON db.* TO john` query and then create a new table `db.new_table`, the user `john` will be able to run the `SELECT * FROM db.new_table` query.

You can specify asterisk **only** for the prefixes:
```sql
GRANT SELECT ON db.* TO john -- correct
GRANT SELECT ON db*.* TO john -- correct

GRANT SELECT ON *.my_table TO john -- wrong
GRANT SELECT ON foo*bar TO john -- wrong
GRANT SELECT ON *suffix TO john -- wrong
GRANT SELECT(foo) ON db.table* TO john -- wrong
```

## Privileges {#privileges}

A Privilege is a permission given to a user to execute specific kinds of queries.

Privileges have a hierarchical structure and a set of permitted queries depends on the privilege scope.

The hierarchy of privileges in ClickHouse is shown below:

- [`ALL`](#all)
  - [`ACCESS MANAGEMENT`](#access-management)
    - `ALLOW SQL SECURITY NONE`
    - `ALTER QUOTA`
    - `ALTER ROLE`
    - `ALTER ROW POLICY`
    - `ALTER SETTINGS PROFILE`
    - `ALTER USER`
    - `CREATE QUOTA`
    - `CREATE ROLE`
    - `CREATE ROW POLICY`
    - `CREATE SETTINGS PROFILE`
    - `CREATE TOKEN`
    - `CREATE USER`
    - `DROP QUOTA`
    - `DROP ROLE`
    - `DROP ROW POLICY`
    - `DROP SETTINGS PROFILE`
    - `DROP USER`
    - `ROLE ADMIN`
    - `SHOW ACCESS`
      - `SHOW QUOTAS`
      - `SHOW ROLES`
      - `SHOW ROW POLICIES`
      - `SHOW SETTINGS PROFILES`
      - `SHOW USERS`
  - [`AI FUNCTIONS`](#ai-functions)
    - `aiClassify`
    - `aiEmbed`
    - `aiExtract`
    - `aiFilter`
    - `aiGenerate`
    - `aiRedact`
    - `aiSimilarity`
    - `aiTranslate`
  - [`ALTER`](#alter)
    - `ALTER DATABASE`
      - `ALTER DATABASE SETTINGS`
    - `ALTER TABLE`
      - `ALTER COLUMN`
        - `ALTER ADD COLUMN`
        - `ALTER CLEAR COLUMN`
        - `ALTER COMMENT COLUMN`
        - `ALTER DROP COLUMN`
        - `ALTER MATERIALIZE COLUMN`
        - `ALTER MODIFY COLUMN`
        - `ALTER RENAME COLUMN`
      - `ALTER CONSTRAINT`
        - `ALTER ADD CONSTRAINT`
        - `ALTER DROP CONSTRAINT`
        - `ALTER MODIFY CONSTRAINT`
      - `ALTER DELETE`
      - `ALTER FETCH PARTITION`
      - `ALTER FREEZE PARTITION`
      - `ALTER INDEX`
        - `ALTER ADD INDEX`
        - `ALTER CLEAR INDEX`
        - `ALTER DROP INDEX`
        - `ALTER MATERIALIZE INDEX`
        - `ALTER ORDER BY`
        - `ALTER SAMPLE BY`
      - `ALTER MATERIALIZE TTL`
      - `ALTER MODIFY COMMENT`
      - `ALTER MOVE PARTITION`
      - `ALTER PROJECTION`
      - `ALTER SETTINGS`
      - `ALTER STATISTICS`
        - `ALTER ADD STATISTICS`
        - `ALTER DROP STATISTICS`
        - `ALTER MATERIALIZE STATISTICS`
        - `ALTER MODIFY STATISTICS`
      - `ALTER TTL`
      - `ALTER UPDATE`
      - `ALTER TABLE EXECUTE`
    - `ALTER VIEW`
      - `ALTER VIEW MODIFY QUERY`
      - `ALTER VIEW MODIFY REFRESH`
      - `ALTER VIEW MODIFY SQL SECURITY`
  - [`BACKUP`](#backup)
  - [`CLUSTER`](#cluster)
  - [`CREATE`](#create)
    - `CREATE ARBITRARY TEMPORARY TABLE`
      - `CREATE TEMPORARY TABLE`
    - `CREATE DATABASE`
    - `CREATE DICTIONARY`
    - `CREATE FUNCTION`
    - `CREATE TABLE`
    - `CREATE VIEW`
  - `CREATE RESOURCE`
  - `CREATE WORKLOAD`
  - [`dictGet`](#dictget)
  - [`displaySecretsInShowAndSelect`](#displaysecretsinshowandselect)
  - [`DROP`](#drop)
    - `DROP DATABASE`
    - `DROP DICTIONARY`
    - `DROP FUNCTION`
    - `DROP TABLE`
    - `DROP VIEW`
  - `DROP RESOURCE`
  - `DROP WORKLOAD`
  - `HANDLER ADMIN`
    - `ALTER HANDLER`
    - `CREATE HANDLER`
    - `DROP HANDLER`
    - `SHOW HANDLERS`
  - `ICEBERG WAREHOUSE ADMIN`
    - `ALTER ICEBERG WAREHOUSE`
    - `CREATE ICEBERG WAREHOUSE`
    - `DROP ICEBERG WAREHOUSE`
    - `SHOW ICEBERG WAREHOUSES`
  - [`IMPERSONATE`](#impersonate)
  - [`INHERIT TABLE SECRETS`](#inherit-table-secrets)
  - [`INSERT`](#insert)
  - [`INTROSPECTION`](#introspection)
    - `addressToLine`
    - `addressToLineWithInlines`
    - `addressToSymbol`
    - `demangle`
  - `KILL QUERY`
  - `KILL TRANSACTION`
  - `MOVE PARTITION BETWEEN SHARDS`
  - [`NAMED COLLECTION ADMIN`](#named-collection-admin)
    - `ALTER NAMED COLLECTION`
    - `CREATE NAMED COLLECTION`
    - `DROP NAMED COLLECTION`
    - `NAMED COLLECTION`
    - `SHOW NAMED COLLECTIONS`
    - `SHOW NAMED COLLECTIONS SECRETS`
  - [`OPTIMIZE`](#optimize)
  - [`SELECT`](#select)
  - [`SET DEFINER`](/reference/statements/create/view#sql_security)
  - [`SHOW`](#show)
    - `SHOW COLUMNS`
    - `SHOW DATABASES`
    - `SHOW DICTIONARIES`
    - `SHOW TABLES`
  - `SHOW FILESYSTEM CACHES`
  - [`SOURCES`](#sources)
    - `AZURE`
    - `BIGQUERY`
    - `DISK`
    - `FILE`
    - `HDFS`
    - `HIVE`
    - `JDBC`
    - `KAFKA`
    - `MONGO`
    - `MSSQL`
    - `MYSQL`
    - `NATS`
    - `ODBC`
    - `ORACLE`
    - `POSTGRES`
    - `RABBITMQ`
    - `REDIS`
    - `REMOTE`
    - `S3`
    - `SFTP`
    - `SQLITE`
    - `URL`
  - [`SYSTEM`](#system)
    - `SYSTEM BACKGROUND`
      - `SYSTEM STREAMING ENGINES`
      - `SYSTEM VIEWS`
    - `SYSTEM CLEANUP`
    - `SYSTEM DROP CACHE`
      - `SYSTEM DROP COMPILED EXPRESSION CACHE`
      - `SYSTEM DROP CONNECTIONS CACHE`
      - `SYSTEM DROP DISTRIBUTED CACHE`
      - `SYSTEM DROP DNS CACHE`
      - `SYSTEM DROP FILESYSTEM CACHE`
      - `SYSTEM DROP FORMAT SCHEMA CACHE`
      - `SYSTEM DROP MARK CACHE`
      - `SYSTEM DROP MMAP CACHE`
      - `SYSTEM DROP PAGE CACHE`
      - `SYSTEM DROP PRIMARY INDEX CACHE`
      - `SYSTEM DROP QUERY CACHE`
      - `SYSTEM DROP S3 CLIENT CACHE`
      - `SYSTEM DROP SCHEMA CACHE`
      - `SYSTEM DROP TIME SERIES CACHES`
      - `SYSTEM DROP UNCOMPRESSED CACHE`
    - `SYSTEM DROP REPLICA`
    - `SYSTEM FAILPOINT`
    - `SYSTEM FETCHES`
    - `SYSTEM FLUSH`
      - `SYSTEM FLUSH ASYNC INSERT QUEUE`
      - `SYSTEM FLUSH LOGS`
    - `SYSTEM JEMALLOC`
    - `SYSTEM LISTEN`
    - `SYSTEM LOAD PRIMARY KEY`
    - `SYSTEM MERGES`
    - `SYSTEM MOVES`
    - `SYSTEM PULLING REPLICATION LOG`
    - `SYSTEM REDUCE BLOCKING PARTS`
    - `SYSTEM REPLICATION QUEUES`
    - `SYSTEM REPLICA READINESS`
    - `SYSTEM RESET DDL WORKER`
    - `SYSTEM RESET FILELOG`
    - `SYSTEM RESTART DISK`
    - `SYSTEM RESTART REPLICA`
    - `SYSTEM RESTORE REPLICA`
    - `SYSTEM RELOAD`
      - `SYSTEM RELOAD ASYNCHRONOUS METRICS`
      - `SYSTEM RELOAD CONFIG`
        - `SYSTEM RELOAD DICTIONARY`
        - `SYSTEM RELOAD EMBEDDED DICTIONARIES`
        - `SYSTEM RELOAD FUNCTION`
        - `SYSTEM RELOAD USERS`
    - `SYSTEM SENDS`
      - `SYSTEM DISTRIBUTED SENDS`
      - `SYSTEM REPLICATED SENDS`
    - `SYSTEM SHUTDOWN`
    - `SYSTEM SYNC DATABASE REPLICA`
    - `SYSTEM SYNC FILE CACHE`
    - `SYSTEM SYNC FILESYSTEM CACHE`
    - `SYSTEM SYNC REPLICA`
    - `SYSTEM SYNC TRANSACTION LOG`
    - `SYSTEM THREAD FUZZER`
    - `SYSTEM TTL MERGES`
    - `SYSTEM UNFREEZE`
    - `SYSTEM UNLOAD PRIMARY KEY`
    - `SYSTEM VIRTUAL PARTS UPDATE`
    - `SYSTEM WAIT LOADING PARTS`
  - [`TABLE ENGINE`](#table-engine)
  - [`FUNCTION`](#function)
  - [`TRUNCATE`](#truncate)
  - `UNDROP TABLE`
- [`NONE`](#none)

Examples of how this hierarchy is treated:

- The `ALTER` privilege includes all other `ALTER*` privileges.
- `ALTER CONSTRAINT` includes `ALTER ADD CONSTRAINT`, `ALTER DROP CONSTRAINT` and `ALTER MODIFY CONSTRAINT` privileges.

Privileges are applied at different levels. Knowing of a level suggests syntax available for privilege.

Levels (from lower to higher):

- `COLUMN` — Privilege can be granted for column, table, database, or globally.
- `TABLE` — Privilege can be granted for table, database, or globally.
- `VIEW` — Privilege can be granted for view, database, or globally.
- `DICTIONARY` — Privilege can be granted for dictionary, database, or globally.
- `DATABASE` — Privilege can be granted for database or globally.
- `GLOBAL` — Privilege can be granted only globally.
- `GROUP` — Groups privileges of different levels. When `GROUP`-level privilege is granted, only that privileges from the group are granted which correspond to the used syntax.

Examples of allowed syntax:

- `GRANT SELECT(x) ON db.table TO user`
- `GRANT SELECT ON db.* TO user`

Examples of disallowed syntax:

- `GRANT CREATE USER(x) ON db.table TO user`
- `GRANT CREATE USER ON db.* TO user`

The special privilege [ALL](#all) grants all the privileges to a user account or a role.

By default, a user account or a role has no privileges.

If a user or a role has no privileges, it is displayed as [NONE](#none) privilege.

Some queries by their implementation require a set of privileges. For example, to execute the [RENAME](/reference/statements/rename) query you need the following privileges: `SELECT`, `CREATE TABLE`, `INSERT` and `DROP TABLE`. Renaming or exchanging a dictionary also requires `DROP DICTIONARY` on its old name and `CREATE DICTIONARY` on its new name.

### SELECT {#select}

Allows executing [SELECT](/reference/statements/select/index) queries.

Privilege level: `COLUMN`.

**Description**

User granted with this privilege can execute `SELECT` queries over a specified list of columns in the specified table and database. If user includes other columns then specified a query returns no data.

Consider the following privilege:

```sql
GRANT SELECT(x,y) ON db.table TO john
```

This privilege allows `john` to execute any `SELECT` query that involves data from the `x` and/or `y` columns in `db.table`, for example, `SELECT x FROM db.table`. `john` can't execute `SELECT z FROM db.table`. The `SELECT * FROM db.table` also is not available. Processing this query, ClickHouse does not return any data, even `x` and `y`. The only exception is if a table contains only `x` and `y` columns, in this case ClickHouse returns all the data.

### INSERT {#insert}

Allows executing [INSERT](/reference/statements/insert-into) queries.

Privilege level: `COLUMN`.

**Description**

User granted with this privilege can execute `INSERT` queries over a specified list of columns in the specified table and database. If user includes other columns then specified a query does not insert any data.

**Example**

```sql
GRANT INSERT(x,y) ON db.table TO john
```

The granted privilege allows `john` to insert data to the `x` and/or `y` columns in `db.table`.

### ALTER {#alter}

Allows executing [ALTER](/reference/statements/alter/index) queries according to the following hierarchy of privileges:

- `ALTER`. Level: `COLUMN`.
  - `ALTER TABLE`. Level: `GROUP`
  - `ALTER UPDATE`. Level: `COLUMN`. Aliases: `UPDATE`
  - `ALTER DELETE`. Level: `COLUMN`. Aliases: `DELETE`
  - `ALTER COLUMN`. Level: `GROUP`
  - `ALTER ADD COLUMN`. Level: `COLUMN`. Aliases: `ADD COLUMN`
  - `ALTER DROP COLUMN`. Level: `COLUMN`. Aliases: `DROP COLUMN`
  - `ALTER MODIFY COLUMN`. Level: `COLUMN`. Aliases: `MODIFY COLUMN`
  - `ALTER COMMENT COLUMN`. Level: `COLUMN`. Aliases: `COMMENT COLUMN`
  - `ALTER CLEAR COLUMN`. Level: `COLUMN`. Aliases: `CLEAR COLUMN`
  - `ALTER RENAME COLUMN`. Level: `COLUMN`. Aliases: `RENAME COLUMN`
  - `ALTER INDEX`. Level: `GROUP`. Aliases: `INDEX`
  - `ALTER ORDER BY`. Level: `TABLE`. Aliases: `ALTER MODIFY ORDER BY`, `MODIFY ORDER BY`
  - `ALTER SAMPLE BY`. Level: `TABLE`. Aliases: `ALTER MODIFY SAMPLE BY`, `MODIFY SAMPLE BY`
  - `ALTER ADD INDEX`. Level: `TABLE`. Aliases: `ADD INDEX`
  - `ALTER DROP INDEX`. Level: `TABLE`. Aliases: `DROP INDEX`
  - `ALTER MATERIALIZE INDEX`. Level: `TABLE`. Aliases: `MATERIALIZE INDEX`
  - `ALTER CLEAR INDEX`. Level: `TABLE`. Aliases: `CLEAR INDEX`
  - `ALTER CONSTRAINT`. Level: `GROUP`. Aliases: `CONSTRAINT`
  - `ALTER ADD CONSTRAINT`. Level: `TABLE`. Aliases: `ADD CONSTRAINT`
  - `ALTER DROP CONSTRAINT`. Level: `TABLE`. Aliases: `DROP CONSTRAINT`
  - `ALTER MODIFY CONSTRAINT`. Level: `TABLE`. Aliases: `MODIFY CONSTRAINT`
  - `ALTER TTL`. Level: `TABLE`. Aliases: `ALTER MODIFY TTL`, `MODIFY TTL`
  - `ALTER MATERIALIZE TTL`. Level: `TABLE`. Aliases: `MATERIALIZE TTL`
  - `ALTER SETTINGS`. Level: `TABLE`. Aliases: `ALTER SETTING`, `ALTER MODIFY SETTING`, `MODIFY SETTING`
  - `ALTER MOVE PARTITION`. Level: `TABLE`. Aliases: `ALTER MOVE PART`, `MOVE PARTITION`, `MOVE PART`
  - `ALTER FETCH PARTITION`. Level: `TABLE`. Aliases: `ALTER FETCH PART`, `FETCH PARTITION`, `FETCH PART`
  - `ALTER FREEZE PARTITION`. Level: `TABLE`. Aliases: `FREEZE PARTITION`
  - `ALTER EXECUTE`. Level: `TABLE`. Aliases: `ALTER TABLE EXECUTE`
  - `ALTER VIEW`. Level: `GROUP`
  - `ALTER VIEW MODIFY REFRESH`. Level: `VIEW`. Aliases: `ALTER TABLE MODIFY REFRESH` (since version 27.1)
  - `ALTER VIEW MODIFY QUERY`. Level: `VIEW`. Aliases: `ALTER TABLE MODIFY QUERY`
  - `ALTER VIEW MODIFY SQL SECURITY`. Level: `VIEW`. Aliases: `ALTER TABLE MODIFY SQL SECURITY`

Examples of how this hierarchy is treated:

- The `ALTER` privilege includes all other `ALTER*` privileges.
- `ALTER CONSTRAINT` includes `ALTER ADD CONSTRAINT`, `ALTER DROP CONSTRAINT` and `ALTER MODIFY CONSTRAINT` privileges.

**Notes**

- The `MODIFY SETTING` privilege allows modifying table engine settings. It does not affect settings or server configuration parameters.
- The `ATTACH` operation needs the [CREATE](#create) privilege.
- The `DETACH` operation needs the [DROP](#drop) privilege.
- To stop mutation by the [KILL MUTATION](/reference/statements/kill#kill-mutation) query, you need to have a privilege to start this mutation. For example, if you want to stop the `ALTER UPDATE` query, you need the `ALTER UPDATE`, `ALTER TABLE`, or `ALTER` privilege.
- Since version 27.1, the `ALTER TABLE ... MODIFY SAMPLE BY` query also needs the `SELECT` privilege on the columns that the new sampling expression reads. With `ON CLUSTER`, it needs `SELECT` on the whole table. It is not supported through an `Alias` table: run it on the target table.

### BACKUP {#backup}

Allows execution of [`BACKUP`] in queries. For more information on backups see ["Backup and Restore"](/concepts/features/backup-restore/overview).

### CREATE {#create}

Allows executing [CREATE](/reference/statements/create/index) and [ATTACH](/reference/statements/attach) DDL-queries according to the following hierarchy of privileges:

- `CREATE`. Level: `GROUP`
  - `CREATE DATABASE`. Level: `DATABASE`
  - `CREATE TABLE`. Level: `TABLE`
    - `CREATE ARBITRARY TEMPORARY TABLE`. Level: `GLOBAL`
      - `CREATE TEMPORARY TABLE`. Level: `GLOBAL`
  - `CREATE VIEW`. Level: `VIEW`
  - `CREATE DICTIONARY`. Level: `DICTIONARY`

**Notes**

- To delete the created table, a user needs [DROP](#drop).

### CLUSTER {#cluster}

Allows executing `ON CLUSTER` queries.

```sql title="Syntax"
GRANT CLUSTER ON *.* TO <username>
```

By default, queries with `ON CLUSTER` require the user to have the `CLUSTER` grant.
You will get the following error if you to try to use `ON CLUSTER` in a query without first granting the `CLUSTER` privilege:

```text
Not enough privileges. To execute this query, it's necessary to have the grant CLUSTER ON *.*.
```

The default behavior can be changed by setting the `on_cluster_queries_require_cluster_grant` setting,
located in the `access_control_improvements` section of `config.xml` (see below), to `false`.

```yaml title="config.xml"
<access_control_improvements>
    <on_cluster_queries_require_cluster_grant>true</on_cluster_queries_require_cluster_grant>
</access_control_improvements>
```

### DROP {#drop}

Allows executing [DROP](/reference/statements/drop) and [DETACH](/reference/statements/detach) queries according to the following hierarchy of privileges:

- `DROP`. Level: `GROUP`
  - `DROP DATABASE`. Level: `DATABASE`
  - `DROP TABLE`. Level: `TABLE`
  - `DROP VIEW`. Level: `VIEW`
  - `DROP DICTIONARY`. Level: `DICTIONARY`

### TRUNCATE {#truncate}

Allows executing [TRUNCATE](/reference/statements/truncate) queries.

Privilege level: `TABLE`.

### OPTIMIZE {#optimize}

Allows executing [OPTIMIZE TABLE](/reference/statements/optimize) queries.

Privilege level: `TABLE`.

### SHOW {#show}

Allows executing `SHOW`, `DESCRIBE`, `USE`, and `EXISTS` queries according to the following hierarchy of privileges:

- `SHOW`. Level: `GROUP`
  - `SHOW DATABASES`. Level: `DATABASE`. Allows to execute `SHOW DATABASES`, `SHOW CREATE DATABASE`, `USE <database>` queries.
  - `SHOW TABLES`. Level: `TABLE`. Allows to execute `SHOW TABLES`, `EXISTS <table>`, `CHECK <table>` queries.
  - `SHOW COLUMNS`. Level: `COLUMN`. Allows to execute `SHOW CREATE TABLE`, `DESCRIBE` queries.
  - `SHOW DICTIONARIES`. Level: `DICTIONARY`. Allows to execute `SHOW DICTIONARIES`, `SHOW CREATE DICTIONARY`, `EXISTS <dictionary>` queries.

**Notes**

A user has the `SHOW` privilege if it has any other privilege concerning the specified table, dictionary or database.

### KILL QUERY {#kill-query}

Allows executing [KILL](/reference/statements/kill#kill-query) queries according to the following hierarchy of privileges:

Privilege level: `GLOBAL`.

**Notes**

`KILL QUERY` privilege allows one user to kill queries of other users.

### ACCESS MANAGEMENT {#access-management}

Allows a user to execute queries that manage users, roles and row policies.

- `ACCESS MANAGEMENT`. Level: `GROUP`
  - `CREATE USER`. Level: `GLOBAL`
  - `ALTER USER`. Level: `GLOBAL`
  - `DROP USER`. Level: `GLOBAL`
  - `CREATE TOKEN`. Level: `GLOBAL`
  - `CREATE ROLE`. Level: `GLOBAL`
  - `ALTER ROLE`. Level: `GLOBAL`
  - `DROP ROLE`. Level: `GLOBAL`
  - `ROLE ADMIN`. Level: `GLOBAL`
  - `CREATE ROW POLICY`. Level: `GLOBAL`. Aliases: `CREATE POLICY`
  - `ALTER ROW POLICY`. Level: `GLOBAL`. Aliases: `ALTER POLICY`
  - `DROP ROW POLICY`. Level: `GLOBAL`. Aliases: `DROP POLICY`
  - `CREATE QUOTA`. Level: `GLOBAL`
  - `ALTER QUOTA`. Level: `GLOBAL`
  - `DROP QUOTA`. Level: `GLOBAL`
  - `CREATE SETTINGS PROFILE`. Level: `GLOBAL`. Aliases: `CREATE PROFILE`
  - `ALTER SETTINGS PROFILE`. Level: `GLOBAL`. Aliases: `ALTER PROFILE`
  - `DROP SETTINGS PROFILE`. Level: `GLOBAL`. Aliases: `DROP PROFILE`
  - `SHOW ACCESS`. Level: `GROUP`
    - `SHOW_USERS`. Level: `GLOBAL`. Aliases: `SHOW CREATE USER`
    - `SHOW_ROLES`. Level: `GLOBAL`. Aliases: `SHOW CREATE ROLE`
    - `SHOW_ROW_POLICIES`. Level: `GLOBAL`. Aliases: `SHOW POLICIES`, `SHOW CREATE ROW POLICY`, `SHOW CREATE POLICY`
    - `SHOW_QUOTAS`. Level: `GLOBAL`. Aliases: `SHOW CREATE QUOTA`
    - `SHOW_SETTINGS_PROFILES`. Level: `GLOBAL`. Aliases: `SHOW PROFILES`, `SHOW CREATE SETTINGS PROFILE`, `SHOW CREATE PROFILE`
  - `ALLOW SQL SECURITY NONE`. Level: `GLOBAL`. Aliases: `CREATE SQL SECURITY NONE`, `SQL SECURITY NONE`, `SECURITY NONE`

The `ROLE ADMIN` privilege allows a user to assign and revoke any roles including those which are not assigned to the user with the admin option.

The `CREATE TOKEN` privilege allows a user to add an authentication method to its own account, with [`CREATE TOKEN`](/reference/statements/create/token) or with the equivalent `ALTER USER <current user> ADD IDENTIFIED ...` statement, without being able to administer accounts otherwise. It is separate from `ALTER USER` because it lets a user lower the security level of its own account, for example by adding a long-lived password to an account which is otherwise reachable only with a certificate.

### SYSTEM {#system}

Allows a user to execute [SYSTEM](/reference/statements/system) queries according to the following hierarchy of privileges.

- `SYSTEM`. Level: `GROUP`
  - `SYSTEM SHUTDOWN`. Level: `GLOBAL`. Aliases: `SYSTEM KILL`, `SHUTDOWN`
  - `SYSTEM DROP CACHE`. Aliases: `DROP CACHE`
    - `SYSTEM DROP DNS CACHE`. Level: `GLOBAL`. Aliases: `SYSTEM CLEAR DNS CACHE`, `SYSTEM DROP DNS`, `DROP DNS CACHE`, `DROP DNS`
    - `SYSTEM DROP MARK CACHE`. Level: `GLOBAL`. Aliases: `SYSTEM CLEAR MARK CACHE`, `SYSTEM DROP MARK`, `DROP MARK CACHE`, `DROP MARKS`
    - `SYSTEM DROP UNCOMPRESSED CACHE`. Level: `GLOBAL`. Aliases: `SYSTEM CLEAR UNCOMPRESSED CACHE`, `SYSTEM DROP UNCOMPRESSED`, `DROP UNCOMPRESSED CACHE`, `DROP UNCOMPRESSED`
  - `SYSTEM RELOAD`. Level: `GROUP`
    - `SYSTEM RELOAD CONFIG`. Level: `GLOBAL`. Aliases: `RELOAD CONFIG`
    - `SYSTEM RELOAD DICTIONARY`. Level: `GLOBAL`. Aliases: `SYSTEM RELOAD DICTIONARIES`, `RELOAD DICTIONARY`, `RELOAD DICTIONARIES`, `SYSTEM UNLOAD DICTIONARY`, `SYSTEM UNLOAD DICTIONARIES`, `UNLOAD DICTIONARY`, `UNLOAD DICTIONARIES`
      - `SYSTEM RELOAD EMBEDDED DICTIONARIES`. Level: `GLOBAL`. Aliases: `RELOAD EMBEDDED DICTIONARIES`
  - `SYSTEM MERGES`. Level: `TABLE`. Aliases: `SYSTEM STOP MERGES`, `SYSTEM START MERGES`, `STOP MERGES`, `START MERGES`
  - `SYSTEM TTL MERGES`. Level: `TABLE`. Aliases: `SYSTEM STOP TTL MERGES`, `SYSTEM START TTL MERGES`, `STOP TTL MERGES`, `START TTL MERGES`
  - `SYSTEM FETCHES`. Level: `TABLE`. Aliases: `SYSTEM STOP FETCHES`, `SYSTEM START FETCHES`, `STOP FETCHES`, `START FETCHES`
  - `SYSTEM MOVES`. Level: `TABLE`. Aliases: `SYSTEM STOP MOVES`, `SYSTEM START MOVES`, `STOP MOVES`, `START MOVES`
  - `SYSTEM SENDS`. Level: `GROUP`. Aliases: `SYSTEM STOP SENDS`, `SYSTEM START SENDS`, `STOP SENDS`, `START SENDS`
    - `SYSTEM DISTRIBUTED SENDS`. Level: `TABLE`. Aliases: `SYSTEM STOP DISTRIBUTED SENDS`, `SYSTEM START DISTRIBUTED SENDS`, `STOP DISTRIBUTED SENDS`, `START DISTRIBUTED SENDS`
    - `SYSTEM REPLICATED SENDS`. Level: `TABLE`. Aliases: `SYSTEM STOP REPLICATED SENDS`, `SYSTEM START REPLICATED SENDS`, `STOP REPLICATED SENDS`, `START REPLICATED SENDS`
  - `SYSTEM REPLICATION QUEUES`. Level: `TABLE`. Aliases: `SYSTEM STOP REPLICATION QUEUES`, `SYSTEM START REPLICATION QUEUES`, `STOP REPLICATION QUEUES`, `START REPLICATION QUEUES`
  - `SYSTEM SYNC REPLICA`. Level: `TABLE`. Aliases: `SYNC REPLICA`
  - `SYSTEM RESTART REPLICA`. Level: `TABLE`. Aliases: `RESTART REPLICA`
  - `SYSTEM BACKGROUND`. Level: `GROUP`
    - `SYSTEM STREAMING ENGINES`. Level: `TABLE`
    - `SYSTEM VIEWS`. Level: `VIEW`. Aliases: `SYSTEM REFRESH VIEW`, `SYSTEM START VIEWS`, `SYSTEM STOP VIEWS`, `SYSTEM START VIEW`, `SYSTEM STOP VIEW`, `SYSTEM PAUSE VIEWS`, `SYSTEM PAUSE VIEW`, `SYSTEM CANCEL VIEW`, `SYSTEM WAIT VIEW`, `SYSTEM START REPLICATED VIEW`, `SYSTEM STOP REPLICATED VIEW`, `SYSTEM TEST VIEW`, `REFRESH VIEW`, `START VIEWS`, `STOP VIEWS`, `START VIEW`, `STOP VIEW`, `PAUSE VIEWS`, `PAUSE VIEW`, `CANCEL VIEW`, `WAIT VIEW`, `START REPLICATED VIEW`, `STOP REPLICATED VIEW`, `TEST VIEW`
  - `SYSTEM FLUSH`. Level: `GROUP`
    - `SYSTEM FLUSH DISTRIBUTED`. Level: `TABLE`. Aliases: `FLUSH DISTRIBUTED`
    - `SYSTEM FLUSH LOGS`. Level: `GLOBAL`. Aliases: `FLUSH LOGS`

The `SYSTEM UNLOAD DICTIONARY` and `SYSTEM UNLOAD DICTIONARIES` commands reuse the `SYSTEM RELOAD DICTIONARY` privilege, so a user with `SYSTEM RELOAD DICTIONARY` can also unload dictionaries.

The `SYSTEM RELOAD EMBEDDED DICTIONARIES` privilege implicitly granted by the `SYSTEM RELOAD DICTIONARY ON *.*` privilege.

### INTROSPECTION {#introspection}

Allows using [introspection](/concepts/features/performance/troubleshoot/sampling-query-profiler) functions.

- `INTROSPECTION`. Level: `GROUP`. Aliases: `INTROSPECTION FUNCTIONS`
  - `addressToLine`. Level: `GLOBAL`
  - `addressToLineWithInlines`. Level: `GLOBAL`
  - `addressToSymbol`. Level: `GLOBAL`
  - `demangle`. Level: `GLOBAL`

### AI FUNCTIONS {#ai-functions}

Allows using [AI functions](/reference/functions/regular-functions/ai-functions). Calling an AI function also requires the `NAMED COLLECTION` privilege on the selected credentials.

- `AI FUNCTIONS`. Level: `GROUP`
  - `aiClassify`. Level: `GLOBAL`
  - `aiEmbed`. Level: `GLOBAL`
  - `aiExtract`. Level: `GLOBAL`
  - `aiFilter`. Level: `GLOBAL`
  - `aiGenerate`. Level: `GLOBAL`
  - `aiRedact`. Level: `GLOBAL`
  - `aiSimilarity`. Level: `GLOBAL`
  - `aiTranslate`. Level: `GLOBAL`

Examples:

- `GRANT AI FUNCTIONS ON *.* TO john`
- `GRANT aiGenerate, aiClassify ON *.* TO john`

### SOURCES {#sources}

Allows using external data sources. Applies to source-backed [database engines](/reference/engines/database-engines/index), [table engines](/reference/engines/table-engines/index), and [table functions](/reference/functions/table-functions/index).
Also required for backup locations: `BACKUP`/`RESTORE` and `ENGINE = Backup` authorize their location against these grants.

- `READ`. Level: `GLOBAL_WITH_PARAMETER`
- `WRITE`. Level: `GLOBAL_WITH_PARAMETER`

Possible parameters:
- `AZURE`
- `BIGQUERY`
- `DISK`
- `ELASTICSEARCH`
- `FILE`
- `HDFS`
- `HIVE`
- `JDBC`
- `KAFKA`
- `MONGO`
- `MSSQL`
- `MYSQL`
- `NATS`
- `ODBC`
- `ORACLE`
- `POSTGRES`
- `RABBITMQ`
- `REDIS`
- `REMOTE`
- `S3`
- `SFTP`
- `SQLITE`
- `URL`

<Note>
The separation on READ/WRITE grants for sources is available starting with version 25.7 and only with server setting
`access_control_improvements.enable_read_write_grants`

Otherwise, you should use the syntax `GRANT AZURE ON *.* TO user` which is equivalent to the new `GRANT READ, WRITE ON AZURE TO user`
</Note>

Examples:

- To create a table with the [MySQL table engine](/reference/engines/table-engines/integrations/mysql), you need `CREATE TABLE (ON db.table_name)` and `MYSQL` privileges.
- To use the [mysql table function](/reference/functions/table-functions/mysql), you need `CREATE TEMPORARY TABLE` and `MYSQL` privileges.

### Source Filter Grants {#source-filter-grants}

<Note>
This feature is available starting with version 25.8 and only with server setting
`access_control_improvements.enable_read_write_grants`
</Note>

You can grant access to specific source URIs by using regular expression filters. This allows fine-grained control over which external data sources users can access.

**Syntax:**

```sql
GRANT READ ON S3('regexp_pattern') TO user
```

This grant will allow the user to read only from S3 URIs that match the specified regular expression pattern.

**Examples:**

Grant access to specific S3 bucket paths:
```sql
-- Allow user to read only from s3://foo/ paths
GRANT READ ON S3('s3://foo/.*') TO john

-- Allow user to read from specific file patterns
GRANT READ ON S3('s3://mybucket/data/2024/.*\.parquet') TO analyst

-- Multiple filters can be granted to the same user
GRANT READ ON S3('s3://foo/.*') TO john
GRANT READ ON S3('s3://bar/.*') TO john
```

For `AZURE`, the filter is matched against the URL of the blob, without the query.
It is the storage account URL (for a connection string, its blob endpoint) with its scheme and host in lower case, then the container and the blob path.
A port is part of the URL, and a `$`, as in the `$logs` container, has to be escaped in the filter.
Since version 27.1, a filter written for the blob path alone has to be rewritten.
If it starts with the path, like `data/.*`, it matches no blob.
If it starts with a wildcard, like `.*reports.*`, it can match the storage account URL or the container instead, and then allows every blob of a container named `reports`.

```sql
GRANT READ ON AZURE('https://myaccount\.blob\.core\.windows\.net/mycontainer/data/.*') TO john
GRANT READ ON AZURE('http://localhost:10000/devstoreaccount1/mycontainer/.*') TO john
GRANT READ ON AZURE('https://myaccount\.blob\.core\.windows\.net/[$]logs/.*') TO john
```

An `abfss://` URL is matched as the URL of the blob endpoint of its account.
For example, `url('abfss://sales@<account>.dfs.core.windows.net/data/a.csv')` is matched as `https://<account>.blob.core.windows.net/sales/data/a.csv`.

A storage account URL or a container with a character other than an ASCII letter, a digit, `-`, `.`, `_`, `:`, `/` or `$`, or with a dot or empty segment, needs the grant on the whole source.
So does a blob path that starts with `/` or has a `\`, a dot segment or an empty segment.
So does a data lake function over an Azure `disk`, because the disk adds a key prefix that the URL does not name.
So does a OneLake connection string whose `DfsEndpoint`, where writes go, is not the DFS host of its `BlobEndpoint`.

<Warning>
Source filter takes **regexp** as a parameter, so a grant
`GRANT READ ON URL('http://www.google.com') TO john;`

will allow queries
```sql
SELECT * FROM url('https://www.google.com');
SELECT * FROM url('https://www-google.com');
```

because `.` is treated as an `Any Single Character` in the regexps.
This may lead to potential vulnerability. The correct grant should be
```sql
GRANT READ ON URL('https://www\.google\.com') TO john;
```
</Warning>

**Re-granting with GRANT OPTION:**

If the original grant has `WITH GRANT OPTION`, it can be re-granted using `GRANT CURRENT GRANTS`:
```sql
-- Original grant with GRANT OPTION
GRANT READ ON S3('s3://foo/.*') TO john WITH GRANT OPTION

-- John can now regrant this access to others
GRANT CURRENT GRANTS(READ ON S3) TO alice
```

**Revoking:**

```sql
-- Revokes only this filter, other filters on S3 are kept
REVOKE READ ON S3('s3://foo/.*') FROM john

-- Revokes READ on S3, including all filters
REVOKE READ ON S3 FROM john
```

**Important limitations:**

- **Filters are compared as strings:** `REVOKE` removes only the filter that is exactly the same as the granted one. Revoking `S3('s3://foo/bar/.*')` throws an exception instead of narrowing a grant on `S3('s3://foo/.*')`.
- **Partial revokes are not allowed:** You cannot revoke a subset of a granted filter pattern. You must revoke the entire grant and re-grant with new patterns if needed.
- **Wildcard grants are not allowed:** You cannot use `GRANT READ ON *('regexp')` or similar wildcard-only patterns. Specific source must be provided.
- **A filter on `SFTP` matches only the server:** The filter of an `SFTP` grant is matched against `sftp://[user@]host[:port]`, without the path, so it can restrict the servers and the users, but not the files. For example, `GRANT READ ON SFTP('sftp://reader@example\.com(:22)?')` allows to read any file that the user `reader` can read on the server `example.com`, and a filter with a path never matches.

### dictGet {#dictget}

- `dictGet`. Aliases: `dictHas`, `dictGetHierarchy`, `dictGetRoot`, `dictGetChildren`, `dictGetDescendants`, `dictIsIn`

Allows a user to execute [dictGet](/reference/functions/regular-functions/ext-dict-functions#dictGet), [dictHas](/reference/functions/regular-functions/ext-dict-functions#dictHas), [dictGetHierarchy](/reference/functions/regular-functions/ext-dict-functions#dictGetHierarchy), [dictGetRoot](/reference/functions/regular-functions/ext-dict-functions#dictGetRoot), [dictGetChildren](/reference/functions/regular-functions/ext-dict-functions#dictGetChildren), [dictGetDescendants](/reference/functions/regular-functions/ext-dict-functions#dictGetDescendants), [dictIsIn](/reference/functions/regular-functions/ext-dict-functions#dictIsIn) functions.

Privilege level: `DICTIONARY`.

**Examples**

- `GRANT dictGet ON mydb.mydictionary TO john`
- `GRANT dictGet ON mydictionary TO john`

### displaySecretsInShowAndSelect {#displaysecretsinshowandselect}

Allows a user to view secrets in `SHOW` and `SELECT` queries if both
[`display_secrets_in_show_and_select` server setting](/reference/settings/server-settings/settings/other#display_secrets_in_show_and_select)
and
[`format_display_secrets_in_show_and_select` format setting](/reference/settings/formats/format#format_display_secrets_in_show_and_select)
are turned on.

### IMPERSONATE {#impersonate}

Allows a user to execute queries on behalf of another user with [`EXECUTE AS`](/reference/statements/execute_as).
A user who acts as another user gets everything that user has, including the access to its data.
So the privilege is not a part of [`ACCESS MANAGEMENT`](#access-management), and it has to be granted on its own.
A user of the configuration file (`users.xml`) has it if `access_management` is set for the user, or if it is granted in the `grants` of the user.
`EXECUTE AS` is not allowed in the `readonly` mode.

- `IMPERSONATE`. Level: `USER_NAME`. Aliases: `EXECUTE AS`

**Examples**

- `GRANT IMPERSONATE ON user1 TO john`
- `GRANT IMPERSONATE ON * TO john`

### INHERIT TABLE SECRETS {#inherit-table-secrets}

Allows a user to execute `CREATE TABLE ... AS source_table` when the definition of `source_table` has secrets,
for example a password in the arguments or in the settings of its engine, or a key in an expression.
`SHOW CREATE TABLE` shows such secrets as `[HIDDEN]`. The new table uses them, though the user cannot see them.
The new table reads and writes everything these secrets give access to,
whatever privileges and row policies the user has on `source_table`.

The privilege is granted on the source table. A user who can see the secrets does not need it:
such a user has the [`displaySecretsInShowAndSelect`](#displaysecretsinshowandselect) privilege, and both the
[`display_secrets_in_show_and_select` server setting](/reference/settings/server-settings/settings/other#display_secrets_in_show_and_select)
and the
[`format_display_secrets_in_show_and_select` format setting](/reference/settings/formats/format#format_display_secrets_in_show_and_select)
are turned on for the query.

The privilege is checked only if the
[`inherit_table_secrets_requires_grant`](/reference/settings/server-settings/settings/access-control#access_control_improvements)
server setting is turned on. Otherwise such a query requires `SELECT` on the source table and no row policies on it.

- `GRANT INHERIT TABLE SECRETS ON db.source_table TO john`

### NAMED COLLECTION ADMIN {#named-collection-admin}

Allows a certain operation on a specified named collection. Before version 23.7 it was called NAMED COLLECTION CONTROL, and after 23.7 NAMED COLLECTION ADMIN was added and NAMED COLLECTION CONTROL is preserved as an alias.

- `NAMED COLLECTION ADMIN`. Level: `NAMED_COLLECTION`. Aliases: `NAMED COLLECTION CONTROL`
  - `CREATE NAMED COLLECTION`. Level: `NAMED_COLLECTION`
  - `DROP NAMED COLLECTION`. Level: `NAMED_COLLECTION`
  - `ALTER NAMED COLLECTION`. Level: `NAMED_COLLECTION`
  - `SHOW NAMED COLLECTIONS`. Level: `NAMED_COLLECTION`. Aliases: `SHOW NAMED COLLECTIONS`
  - `SHOW NAMED COLLECTIONS SECRETS`. Level: `NAMED_COLLECTION`. Aliases: `SHOW NAMED COLLECTIONS SECRETS`
  - `NAMED COLLECTION`. Level: `NAMED_COLLECTION`. Aliases: `NAMED COLLECTION USAGE, USE NAMED COLLECTION`

Unlike all other grants (CREATE, DROP, ALTER, SHOW) grant NAMED COLLECTION was added only in 23.7, while all others were added earlier - in 22.12.

**Examples**

Assuming a named collection is called abc, we grant privilege CREATE NAMED COLLECTION to user john.
- `GRANT CREATE NAMED COLLECTION ON abc TO john`

### TABLE ENGINE {#table-engine}

<CloudNotSupportedBadge/>

`GRANT TABLE ENGINE` is not supported in ClickHouse Cloud. See [GRANT in ClickHouse Cloud](#grant-in-clickhouse-cloud) for other Cloud differences.

Allows using a specified table engine when creating a table. Applies to [table engines](/reference/engines/table-engines/index).

**Examples**

- `GRANT TABLE ENGINE ON * TO john`
- `GRANT TABLE ENGINE ON TinyLog TO john`

<Note>
By default, for backward compatibility reasons, creating a table with a specific table engine ignores grants,
however you can change this behaviour by setting [`table_engines_require_grant` to true](https://github.com/ClickHouse/ClickHouse/blob/df970ed64eaf472de1e7af44c21ec95956607ebb/programs/server/config.xml#L853-L855)
in config.xml.
</Note>

Some table engines with external sources may require `READ`/`WRITE` permissions on the corresponding source. See [Sources](#sources).

For example, for the AzureBlobStorage table engine, following grant may be required.

- `GRANT READ, WRITE ON AZURE TO john`

### FUNCTION {#function}

Allows executing a specified SQL function. Applies to ordinary functions and user-defined functions
(SQL, executable, and WebAssembly) listed in the
`functions_requiring_grant` list of the
[`access_control_improvements`](/reference/settings/server-settings/settings/access-control#access_control_improvements)
server setting. By default the list is empty and any user can call any function.

Aggregate functions, window functions and table functions are out of scope: they are resolved through
other factories that this privilege does not cover. Listing an aggregate name is rejected when the
configuration is loaded, so it never looks protected while it is not.

The grant is checked when a listed function is built for a query, whatever part of the server builds it, so
it is required for the function which is executed. A SQL user-defined function that calls a listed function
requires the grant for that inner function. When a setting makes a call execute another function, the grant
is required for that one: under `use_legacy_to_time` a call of `toTime` executes `toTimeWithFixedDate`. To
restrict some functionality, list every function that provides it.

Ordinary views created while this list is enabled retain the names of the SQL UDFs they expand, including
nested calls. Reads check the current grant for those names under the view's SQL security user, even if
the UDF has since changed or been dropped. To apply this to older views, recreate them from their original
SQL with the list enabled. Their saved `SELECT` contains only the expanded expressions. Clearing the list
disables these checks and keeps existing view definitions readable on this version. Before downgrading
to a version without `DEPENDS ON FUNCTION`, recreate views that contain this clause with the list empty.

This includes the functions which the server adds to a query itself, for example `if` around the expressions
of `INSERT ... VALUES` and of `ALTER TABLE ... UPDATE`. So do not list basic functions such as `if`, `in`,
`tuple` or `equals`: ordinary queries would require their grants.

`system.functions` and `SHOW FUNCTIONS` show the listed functions to users without the grant, and a lambda
alias that shadows a listed name (`WITH x -> x + 1 AS hex SELECT arrayMap(hex, [1])`) is unaffected.

As with the other privileges, revoking the grant does not remove the results which the user already has in the
[query cache](/concepts/features/performance/caches/query-cache): they are returned until they expire.

An `ON CLUSTER` query is analyzed by the hosts that execute it, so the grant is checked there, like the other
privileges checked during the analysis of an expression. With the
[`distributed_ddl_use_initial_user_and_roles`](/reference/settings/server-settings/settings/distributed-ddl#distributed_ddl_use_initial_user_and_roles)
server setting disabled, which is the default, the hosts execute such queries with their own rights; enable it to
check the grant of the user who submitted the query.

Names are matched after resolving aliases, so listing `hex` covers `HEX`, and listing either
`isValidASCII` or its `isASCII` alias covers both spellings. The name in `GRANT FUNCTION ON <name>`
is resolved the same way and stored as the registered name: `GRANT FUNCTION ON HEX` grants `hex`,
`GRANT FUNCTION ON isASCII` grants `isValidASCII`, and `SHOW GRANTS` shows the registered name.
The same applies to the `GRANTS` clause of an authentication method in `CREATE USER` and `CREATE TOKEN`.
A wildcard, `GRANT FUNCTION ON he*`, is a prefix of the registered names and is kept as written.

The setting is read when the server starts. Like the other `access_control_improvements` settings,
it is not re-read by `SYSTEM RELOAD CONFIG`, so changing the list requires a restart.

While the list is empty, `GRANT` and `REVOKE` of `FUNCTION`, and the `GRANTS` clause with it, are rejected:
servers which do not support this privilege cannot read users and roles which have it. So in a cluster, list
the functions after every server is upgraded. This also applies to grants loaded from `users.xml`, access
storage, or a backup. Before clearing the list, remove explicit `FUNCTION` grants and revokes from users,
roles, and authentication methods. `GRANT ALL` is not affected.

Aliases: `EXECUTE FUNCTION`, `USE FUNCTION`.

**Examples**

- `GRANT FUNCTION ON decrypt TO john`
- `GRANT FUNCTION ON * TO john`
- `REVOKE FUNCTION ON decrypt FROM john`

<Note>
By default, for backward compatibility, calling a function does not require a grant.
To restrict selected functions, list their names (as in `system.functions`) in
`access_control_improvements.functions_requiring_grant` in config.xml:

```xml
<functions_requiring_grant>
    <function>decrypt</function>
    <function>tryDecrypt</function>
    <function>aes_decrypt_mysql</function>
</functions_requiring_grant>
```

After that, `decrypt` requires `GRANT FUNCTION ON decrypt`. Users with `GRANT ALL` keep access because `ALL` includes `FUNCTION ON *`.
Functions not listed in the setting stay unrestricted.
</Note>

### ALL {#all}

<CloudNotSupportedBadge/>

Grants all the privileges on regulated entity to a user account or a role.

<Note>
`GRANT ALL` is not supported in ClickHouse Cloud. For alternatives, see [GRANT in ClickHouse Cloud](#grant-in-clickhouse-cloud).
</Note>

### NONE {#none}

Doesn't grant any privileges.

### ADMIN OPTION {#admin-option}

The `ADMIN OPTION` privilege allows a user to grant their role to another user.
)DOCS_MD",
        .syntax = R"(
GRANT [ON CLUSTER cluster_name] privilege[(column_name [,...])] [,...] ON {db.table[*]|db[*].*|*.*|table[*]|*} TO {user | role | CURRENT_USER} [,...] [WITH GRANT OPTION] [WITH REPLACE OPTION]
GRANT [ON CLUSTER cluster_name] role [,...] TO {user | another_role | CURRENT_USER} [,...] [WITH ADMIN OPTION] [WITH REPLACE OPTION]
)",
        .related = {"REVOKE", "CHECK GRANT", "CREATE USER", "CREATE ROLE", "SET ROLE", "SHOW"},
    };

    documentation["REVOKE"] =
    {
        .description = R"DOCS_MD(
Revokes privileges from users or roles.

## Syntax {#syntax}

**Revoking privileges**

```sql
REVOKE [ON CLUSTER cluster_name] privilege[(column_name [,...])] [,...] ON {db.table|db.*|*.*|table|*} FROM {user | role | CURRENT_USER} [,...] | ALL | ALL EXCEPT {user | role | CURRENT_USER} [,...]
```

**Revoking roles**

```sql
REVOKE [ON CLUSTER cluster_name] [ADMIN OPTION FOR] role [,...] FROM {user | role | CURRENT_USER} [,...] | ALL | ALL EXCEPT {user_name | role_name | CURRENT_USER} [,...]
```

## Description {#description}

To revoke some privilege you can use a privilege of a wider scope than you plan to revoke. For example, if a user has the `SELECT (x,y)` privilege, administrator can execute `REVOKE SELECT(x,y) ...`, or `REVOKE SELECT * ...`, or even `REVOKE ALL PRIVILEGES ...` query to revoke this privilege.

### Partial Revokes {#partial-revokes}

You can revoke a part of a privilege. For example, if a user has the `SELECT *.*` privilege you can revoke from it a privilege to read data from some table or a database.

## Examples {#examples}

Grant the `john` user account with a privilege to select from all the databases, excepting the `accounts` one:

```sql
GRANT SELECT ON *.* TO john;
REVOKE SELECT ON accounts.* FROM john;
```

Grant the `mira` user account with a privilege to select from all the columns of the `accounts.staff` table, excepting the `wage` one.

```sql
GRANT SELECT ON accounts.staff TO mira;
REVOKE SELECT(wage) ON accounts.staff FROM mira;
```

[Original article](/reference/settings/session-settings)
)DOCS_MD",
        .syntax = R"(
REVOKE [ON CLUSTER cluster_name] privilege[(column_name [,...])] [,...] ON {db.table|db.*|*.*|table|*} FROM {user | role | CURRENT_USER} [,...] | ALL | ALL EXCEPT {user | role | CURRENT_USER} [,...]
REVOKE [ON CLUSTER cluster_name] [ADMIN OPTION FOR] role [,...] FROM {user | role | CURRENT_USER} [,...] | ALL | ALL EXCEPT {user_name | role_name | CURRENT_USER} [,...]
)",
        .related = {"GRANT", "CHECK GRANT", "SHOW"},
    };

    return documentation;
}

}
