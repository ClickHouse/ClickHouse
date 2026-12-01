#include <Parsers/ASTIdentifier.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ParserAlterNamedCollectionQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ASTAlterNamedCollectionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

bool ParserAlterNamedCollectionQuery::parseImpl(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_alter(Keyword::ALTER);
    ParserKeyword s_collection(Keyword::NAMED_COLLECTION);
    ParserKeyword s_if_exists(Keyword::IF_EXISTS);
    ParserKeyword s_on(Keyword::ON);
    ParserKeyword s_delete(Keyword::DELETE);

    ParserIdentifier name_p;
    ParserKeyword s_set(Keyword::SET);
    ParserKeyword s_overridable(Keyword::OVERRIDABLE);
    ParserKeyword s_not_overridable(Keyword::NOT_OVERRIDABLE);
    ParserToken s_comma(TokenType::Comma);

    String cluster_str;
    bool if_exists = false;

    ASTPtr collection_name;

    VectorWithMemoryTracking<std::string> delete_keys;

    if (!s_alter.ignore(pos, expected))
        return false;

    if (!s_collection.ignore(pos, expected))
        return false;

    if (s_if_exists.ignore(pos, expected))
        if_exists = true;

    if (!name_p.parse(pos, collection_name, expected))
        return false;

    if (s_on.ignore(pos, expected))
    {
        if (!ASTQueryWithOnCluster::parse(pos, cluster_str, expected))
            return false;
    }

    SettingsChanges changes;
    std::unordered_map<String, bool> overridability; /// STYLE_CHECK_ALLOW_STD_CONTAINERS -- passed to `NamedCollectionConfiguration::createConfiguration`
    if (s_set.ignore(pos, expected))
    {
        while (true)
        {
            if (!changes.empty() && !s_comma.ignore(pos))
                break;

            changes.push_back(SettingChange{});

            if (!ParserSetQuery::parseNameValuePair(changes.back(), pos, expected))
                return false;
            if (s_not_overridable.ignore(pos, expected))
                overridability.emplace(changes.back().name, false);
            else if (s_overridable.ignore(pos, expected))
                overridability.emplace(changes.back().name, true);
        }
    }

    if (s_delete.ignore(pos, expected))
    {
        while (true)
        {
            if (!delete_keys.empty() && !s_comma.ignore(pos))
                break;

            ASTPtr key;
            if (!name_p.parse(pos, key, expected))
                return false;

            delete_keys.push_back(getIdentifierName(key));
        }
    }

    auto query = make_intrusive<ASTAlterNamedCollectionQuery>();

    query->collection_name = getIdentifierName(collection_name);
    query->if_exists = if_exists;
    query->cluster = std::move(cluster_str);
    query->changes = changes;
    query->overridability = std::move(overridability);
    query->delete_keys = delete_keys;

    node = query;
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserAlterNamedCollectionQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["ALTER NAMED COLLECTION"] =
    {
        .description = R"DOCS_MD(
This query intends to modify already existing named collections.

<Note>
DDL-created named collections can be enabled on select ClickHouse Cloud services. Contact Support to confirm availability.
</Note>

**Syntax**

```sql
ALTER NAMED COLLECTION [IF EXISTS] name [ON CLUSTER cluster]
[ SET
key_name1 = 'some value' [[NOT] OVERRIDABLE],
key_name2 = 'some value' [[NOT] OVERRIDABLE],
key_name3 = 'some value' [[NOT] OVERRIDABLE],
... ] |
[ DELETE key_name4, key_name5, ... ]
```

**Example**

```sql
CREATE NAMED COLLECTION foobar AS a = '1' NOT OVERRIDABLE, b = '2';

ALTER NAMED COLLECTION foobar SET a = '2' OVERRIDABLE, c = '3';

ALTER NAMED COLLECTION foobar DELETE b;
```
)DOCS_MD",
        .syntax = R"(
ALTER NAMED COLLECTION [IF EXISTS] name [ON CLUSTER cluster]
[ SET key_name1 = 'some value' [[NOT] OVERRIDABLE], key_name2 = 'some value' [[NOT] OVERRIDABLE], ... ] |
[ DELETE key_name3, key_name4, ... ]
)",
        .parent = "ALTER",
        .related = {"CREATE NAMED COLLECTION", "ALTER", "DROP"},
    };

    return documentation;
}

}
