#include <Access/EnabledRowPolicies.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <ranges>
#include <algorithm>

#include <algorithm>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

bool isAlwaysTrueExpression(const ASTPtr & expression)
{
    bool value = false;
    return !expression || (tryGetLiteralBool(expression.get(), value) && value);
}

ASTPtr makeConjunction(const ASTPtr & lhs, const ASTPtr & rhs)
{
    if (isAlwaysTrueExpression(lhs))
        return rhs;
    if (isAlwaysTrueExpression(rhs))
        return lhs;
    return makeASTForLogicalAnd({lhs, rhs});
}

}

bool RowPolicyFilter::isAlwaysTrue() const
{
    return isAlwaysTrueExpression(expression);
}

bool RowPolicyFilter::isAlwaysFalse() const
{
    bool value = false;
    return expression && (tryGetLiteralBool(expression.get(), value) && !value);
}

std::vector<std::pair<String, ASTPtr>> RowPolicyFilter::getExpressionsByDatabase() const
{
    if (!expressions_by_database.empty())
        return expressions_by_database;

    if (!database_and_table_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Row policy filter has no database");

    return {{database_and_table_name->first, expression}};
}

size_t EnabledRowPolicies::Hash::operator()(const MixedFiltersKey & key) const
{
    /// The lengths separate the names, so that e.g. ("ab", "c") and ("a", "bc") are hashed differently.
    SipHash hash;
    hash.update(key.database.size());
    hash.update(key.database);
    hash.update(key.table_name.size());
    hash.update(key.table_name);
    hash.update(std::to_underlying(key.filter_type));
    return hash.get64();
}

EnabledRowPolicies::EnabledRowPolicies() : params()
{
}

EnabledRowPolicies::EnabledRowPolicies(const Params & params_) : params(params_)
{
}

EnabledRowPolicies::~EnabledRowPolicies() = default;


RowPolicyFilterPtr EnabledRowPolicies::getFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type) const
{
    /// We don't lock `mutex` here.
    auto loaded = mixed_filters.load();
    auto it = loaded->find({database, table_name, filter_type});
    if (it == loaded->end())
    {   /// Look for a policy for database if a table policy not found
        it = loaded->find({database, RowPolicyName::ANY_TABLE_MARK, filter_type});
        if (it == loaded->end())
        {
            return {};
        }
    }

    return it->second;
}

RowPolicyFilterPtr EnabledRowPolicies::getFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type, RowPolicyFilterPtr combine_with_filter) const
{
    return combineRowPolicyFilters(getFilter(database, table_name, filter_type), std::move(combine_with_filter));
}

bool EnabledRowPolicies::hasRestrictingFilter(RowPolicyFilterType filter_type) const
{
    /// We don't lock `mutex` here.
    auto loaded = mixed_filters.load();
    for (const auto & [key, filter] : *loaded)
        if (key.filter_type == filter_type && filter && !filter->isAlwaysTrue())
            return true;
    return false;
}

RowPolicyFilterPtr combineRowPolicyFilters(RowPolicyFilterPtr filter, RowPolicyFilterPtr combine_with_filter)
{
    if (filter && combine_with_filter)
    {
        auto new_filter = std::make_shared<RowPolicyFilter>(*filter);
        new_filter->expression = makeConjunction(filter->expression, combine_with_filter->expression);

        auto parts = filter->getExpressionsByDatabase();
        for (const auto & [database, expression] : combine_with_filter->getExpressionsByDatabase())
        {
            auto it = std::ranges::find(parts, database, &std::pair<String, ASTPtr>::first);
            if (it == parts.end())
                parts.emplace_back(database, expression);
            else
                it->second = makeConjunction(it->second, expression);
        }
        std::erase_if(parts, [](const auto & part) { return isAlwaysTrueExpression(part.second); });
        /// Stored even with one part left: it may belong to the database of `combine_with_filter`.
        new_filter->expressions_by_database = std::move(parts);

        std::copy(combine_with_filter->policies.begin(), combine_with_filter->policies.end(), std::back_inserter(new_filter->policies));
        filter = new_filter;
    }
    else if (!filter)
    {
        filter = combine_with_filter;
    }

    return filter;
}

}
