#include <Parsers/Access/ParserCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ParserRolesOrUsersSet.h>
#include <Parsers/Access/parseAccessStorageName.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Parsers/parseIdentifierOrStringLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/CommonParsers.h>
#include <Common/MapWithMemoryTracking.h>

#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
}

namespace
{
    bool parseRenameTo(IParserBase::Pos & pos, Expected & expected, String & new_name)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserKeyword{Keyword::RENAME_TO}.ignore(pos, expected))
                return false;

            return parseIdentifierOrStringLiteral(pos, expected, new_name);
        });
    }

    bool parseUpdateAssignments(IParserBase::Pos & pos, Expected & expected, ASTPtr & assignments)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserKeyword{Keyword::UPDATE}.ignore(pos, expected))
                return false;

            ParserList parser_assignment_list(
                std::make_unique<ParserAssignment>(),
                std::make_unique<ParserToken>(TokenType::Comma),
                /* allow_empty = */ false);

            if (!parser_assignment_list.parse(pos, assignments, expected))
                return false;

            return true;
        });
    }

    bool parseWhereCondition(IParserBase::Pos & pos, Expected & expected, bool attach_mode, ASTPtr & condition)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserKeyword{Keyword::WHERE}.ignore(pos, expected))
                return false;

            ParserExpression parser;
            if (!parser.parse(pos, condition, expected))
                return false;

            /// Only a top-level alias is a problem: a nested one stays inside its parentheses when formatted.
            /// A stored policy (`ATTACH`) is not checked, so that it loads as it is.
            if (!attach_mode && condition->hasAlias())
                throw Exception(ErrorCodes::SYNTAX_ERROR, "Top-level aliases are not allowed in masking policy WHERE conditions.");

            return true;
        });
    }

    bool parsePriority(IParserBase::Pos & pos, Expected & expected, Int64 & priority)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserKeyword{Keyword::PRIORITY}.ignore(pos, expected))
                return false;

            ASTPtr ast;
            ParserNumber parser;
            if (!parser.parse(pos, ast, expected))
                return false;

            const auto * literal = ast->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::UInt64)
                return false;

            /// The priority is stored as `Int64`, larger values would wrap to negative ones.
            UInt64 value = literal->value.safeGet<UInt64>();
            if (value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                return false;

            priority = static_cast<Int64>(value);
            return true;
        });
    }

    bool parseToRoles(IParserBase::Pos & pos, Expected & expected, bool id_mode, boost::intrusive_ptr<ASTRolesOrUsersSet> & roles)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            ASTPtr ast;
            if (!ParserKeyword{Keyword::TO}.ignore(pos, expected))
                return false;

            ParserRolesOrUsersSet roles_p;
            roles_p.allowAll().allowRoles().allowUsers().allowCurrentUser().useIDMode(id_mode);
            if (!roles_p.parse(pos, ast, expected))
                return false;

            roles = boost::static_pointer_cast<ASTRolesOrUsersSet>(IAST::mutate(std::move(ast)));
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


bool ParserCreateMaskingPolicy::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    bool alter = false;

    /// `ATTACH` is the form in which the policies are stored, only the loader of the access entities parses it.
    if (attach_mode)
    {
        if (!ParserKeyword{Keyword::ATTACH_MASKING_POLICY}.ignore(pos, expected))
            return false;
    }
    else if (ParserKeyword{Keyword::ALTER_MASKING_POLICY}.ignore(pos, expected))
        alter = true;
    else if (!ParserKeyword{Keyword::CREATE_MASKING_POLICY}.ignore(pos, expected))
        return false;

    bool if_exists = false;
    bool if_not_exists = false;
    bool or_replace = false;
    if (alter)
    {
        if (ParserKeyword{Keyword::IF_EXISTS}.ignore(pos, expected))
            if_exists = true;
    }
    else
    {
        if (ParserKeyword{Keyword::IF_NOT_EXISTS}.ignore(pos, expected))
            if_not_exists = true;
        else if (ParserKeyword{Keyword::OR_REPLACE}.ignore(pos, expected))
            or_replace = true;
    }

    String name;
    if (!parseIdentifierOrStringLiteral(pos, expected, name))
        return false;

    if (!ParserKeyword{Keyword::ON}.ignore(pos, expected))
        return false;

    String database;
    String table_name;
    if (!parseDatabaseAndTableName(pos, expected, database, table_name))
        return false;

    String cluster;

    String new_name;
    ASTPtr update_assignments;
    ASTPtr where_condition;
    boost::intrusive_ptr<ASTRolesOrUsersSet> roles;
    std::optional<Int64> priority;
    String storage_name;

    while (true)
    {
        if (alter && new_name.empty() && parseRenameTo(pos, expected, new_name))
            continue;

        if (!update_assignments && parseUpdateAssignments(pos, expected, update_assignments))
            continue;

        if (!where_condition && parseWhereCondition(pos, expected, attach_mode, where_condition))
            continue;

        if (!roles && parseToRoles(pos, expected, attach_mode, roles))
            continue;

        if (!priority)
        {
            Int64 new_priority = 0;
            if (parsePriority(pos, expected, new_priority))
            {
                priority = new_priority;
                continue;
            }
        }

        if (cluster.empty() && parseOnCluster(pos, expected, cluster))
            continue;

        if (storage_name.empty() && ParserKeyword{Keyword::IN}.ignore(pos, expected) && parseAccessStorageName(pos, expected, storage_name))
            continue;

        break;
    }

    if (cluster.empty())
        parseOnCluster(pos, expected, cluster);

    if (!roles && !alter)
    {
        roles = make_intrusive<ASTRolesOrUsersSet>();
        roles->all = true;
    }

    if (!update_assignments && !alter && !attach_mode)
        return false;

    auto query = make_intrusive<ASTCreateMaskingPolicyQuery>();
    node = query;

    query->alter = alter;
    query->attach = attach_mode;
    query->if_exists = if_exists;
    query->if_not_exists = if_not_exists;
    query->or_replace = or_replace;
    query->cluster = std::move(cluster);
    query->name = std::move(name);
    query->database = std::move(database);
    query->table_name = std::move(table_name);
    query->new_name = std::move(new_name);
    query->set(query->update_assignments, std::move(update_assignments));
    query->set(query->where_condition, std::move(where_condition));
    query->roles = std::move(roles);
    query->priority = priority;
    query->storage_name = std::move(storage_name);

    return true;
}

MapWithMemoryTracking<String, Documentation> ParserCreateMaskingPolicy::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["CREATE MASKING POLICY"] =
    {
        .description = R"DOCS_MD(
<CloudOnlyBadge/>

Creates a masking policy, which allows dynamically transforming or masking column values for specific users or roles when they query a table.

<Tip>
Masking policies provide column-level data security by transforming sensitive data at query time without modifying the stored data.
</Tip>

Syntax:

```sql
CREATE MASKING POLICY [IF NOT EXISTS | OR REPLACE] policy_name ON [database.]table
    UPDATE column1 = expression1 [, column2 = expression2 ...]
    [WHERE condition]
    TO {role1 [, role2 ...] | ALL | ALL EXCEPT role1 [, role2 ...]}
    [PRIORITY priority_number]
```

## UPDATE Clause {#update-clause}

The `UPDATE` clause specifies which columns to mask and how to transform them. You can mask multiple columns in a single policy.

Examples:
- Simple masking: `UPDATE email = '***masked***'`
- Partial masking: `UPDATE email = concat(substring(email, 1, 3), '***@***.***')`
- Hash-based masking: `UPDATE email = concat('masked_', substring(hex(cityHash64(email)), 1, 8))`
- Multiple columns: `UPDATE email = '***@***.***', phone = '***-***-****'`

## WHERE Clause {#where-clause}

The optional `WHERE` clause allows conditional masking based on row values. Only rows matching the condition will have the masking applied.

Example:
```sql
CREATE MASKING POLICY mask_high_salaries ON employees
UPDATE salary = 0
WHERE salary > 100000
TO analyst;
```

## TO Clause {#to-clause}

In the `TO` section, specify which users and roles the policy should apply to.

- `TO user1, user2`: Apply to specific users/roles
- `TO ALL`: Apply to all users
- `TO ALL EXCEPT user1, user2`: Apply to all users except specified ones

<Note>
Unlike row policies, masking policies do not affect users who don't have the policy applied. If no masking policy applies to a user, they see the original data.
</Note>

## PRIORITY Clause {#priority-clause}

When multiple masking policies target the same column for a user, the `PRIORITY` clause determines the application order. Policies are applied in order from highest to lowest priority.

Default priority is 0. Policies with the same priority are applied in an undefined order.

Example:
```sql
-- Applied second (lower priority)
CREATE MASKING POLICY mask1 ON users
UPDATE email = 'low@priority.com'
TO analyst
PRIORITY 1;

-- Applied first (higher priority)
CREATE MASKING POLICY mask2 ON users
UPDATE email = 'high@priority.com'
TO analyst
PRIORITY 10;

-- analyst sees 'low@priority.com' because it's applied last
```

<Info>
**Performance Considerations**

- Masking policies may impact query performance depending on expression complexity
- Some optimizations may be disabled for tables with active masking policies
</Info>
)DOCS_MD",
        .syntax = R"(
CREATE MASKING POLICY [IF NOT EXISTS | OR REPLACE] policy_name ON [database.]table
    UPDATE column1 = expression1 [, column2 = expression2 ...]
    [WHERE condition]
    TO {role1 [, role2 ...] | ALL | ALL EXCEPT role1 [, role2 ...]}
    [PRIORITY priority_number]
)",
        .parent = "CREATE",
        .related = {"ALTER MASKING POLICY", "CREATE ROW POLICY", "DROP", "SHOW"},
    };

    documentation["ALTER MASKING POLICY"] =
    {
        .description = R"DOCS_MD(
<CloudOnlyBadge/>

Modifies an existing masking policy.

Syntax:

```sql
ALTER MASKING POLICY [IF EXISTS] policy_name ON [database.]table
    [UPDATE column1 = expression1 [, column2 = expression2 ...]]
    [WHERE condition]
    [TO {role1 [, role2 ...] | ALL | ALL EXCEPT role1 [, role2 ...]}]
    [PRIORITY priority_number]
```

All clauses are optional. Only the specified clauses will be updated.
)DOCS_MD",
        .syntax = R"(
ALTER MASKING POLICY [IF EXISTS] policy_name ON [database.]table
    [UPDATE column1 = expression1 [, column2 = expression2 ...]]
    [WHERE condition]
    [TO {role1 [, role2 ...] | ALL | ALL EXCEPT role1 [, role2 ...]}]
    [PRIORITY priority_number]
)",
        .parent = "ALTER",
        .related = {"CREATE MASKING POLICY", "ALTER", "SHOW"},
    };

    return documentation;
}

}
