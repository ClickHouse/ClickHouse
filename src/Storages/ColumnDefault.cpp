#include <Storages/ColumnDefault.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/IAST.h>

namespace
{

struct AliasNames
{
    static constexpr const char * DEFAULT = "DEFAULT";
    static constexpr const char * MATERIALIZED = "MATERIALIZED";
    static constexpr const char * ALIAS = "ALIAS";
    static constexpr const char * EPHEMERAL = "EPHEMERAL";
};

}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


ColumnDefaultKind columnDefaultKindFromString(const std::string & str)
{
    static const std::unordered_map<std::string, ColumnDefaultKind> map{
        { AliasNames::DEFAULT, ColumnDefaultKind::Default },
        { AliasNames::MATERIALIZED, ColumnDefaultKind::Materialized },
        { AliasNames::ALIAS, ColumnDefaultKind::Alias },
        { AliasNames::EPHEMERAL, ColumnDefaultKind::Ephemeral }
    };

    const auto it = map.find(str);
    if (it != std::end(map))
        return it->second;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown column default specifier: {}", str);
}


std::string toString(const ColumnDefaultKind kind)
{
    static const std::unordered_map<ColumnDefaultKind, std::string> map{
        { ColumnDefaultKind::Default, AliasNames::DEFAULT },
        { ColumnDefaultKind::Materialized, AliasNames::MATERIALIZED },
        { ColumnDefaultKind::Alias, AliasNames::ALIAS },
        { ColumnDefaultKind::Ephemeral, AliasNames::EPHEMERAL }
    };

    const auto it = map.find(kind);
    if (it != std::end(map))
        return it->second;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid ColumnDefaultKind");
}

static bool columnIsPhysical(ColumnDefaultKind kind)
{
    return kind == ColumnDefaultKind::Default || kind == ColumnDefaultKind::Materialized;
}

bool columnDefaultKindHasSameType(ColumnDefaultKind lhs, ColumnDefaultKind rhs)
{
    return lhs == rhs || columnIsPhysical(lhs) == columnIsPhysical(rhs);
}

ColumnDefaultSpecifier toColumnDefaultSpecifier(ColumnDefaultKind kind)
{
    switch (kind)
    {
        case ColumnDefaultKind::Default: return ColumnDefaultSpecifier::Default;
        case ColumnDefaultKind::Materialized: return ColumnDefaultSpecifier::Materialized;
        case ColumnDefaultKind::Alias: return ColumnDefaultSpecifier::Alias;
        case ColumnDefaultKind::Ephemeral: return ColumnDefaultSpecifier::Ephemeral;
    }
}

ColumnDefaultKind toColumnDefaultKind(ColumnDefaultSpecifier specifier)
{
    switch (specifier)
    {
        case ColumnDefaultSpecifier::Empty:
        case ColumnDefaultSpecifier::Default:
        case ColumnDefaultSpecifier::AutoIncrement:
            return ColumnDefaultKind::Default;
        case ColumnDefaultSpecifier::Materialized: return ColumnDefaultKind::Materialized;
        case ColumnDefaultSpecifier::Alias: return ColumnDefaultKind::Alias;
        case ColumnDefaultSpecifier::Ephemeral: return ColumnDefaultKind::Ephemeral;
    }
}

ColumnDefault & ColumnDefault::operator=(const ColumnDefault & other)
{
    if (this == &other)
        return *this;

    kind = other.kind;
    expression = other.expression ? other.expression->clone() : nullptr;
    ephemeral_default = other.ephemeral_default;

    return *this;
}

ColumnDefault & ColumnDefault::operator=(ColumnDefault && other) noexcept
{
    if (this == &other)
        return *this;

    kind = std::exchange(other.kind, ColumnDefaultKind{});
    expression = std::exchange(other.expression, nullptr);
    ephemeral_default = std::exchange(other.ephemeral_default, false);

    return *this;
}

bool operator==(const ColumnDefault & lhs, const ColumnDefault & rhs)
{
    /// The expressions are compared as ASTs (they may come from stored metadata whose
    /// formatting differs across server versions, e.g. `DEFAULT (a + 1)` vs `DEFAULT a + 1`).
    return lhs.kind == rhs.kind && sameAST(lhs.expression, rhs.expression);
}

}
