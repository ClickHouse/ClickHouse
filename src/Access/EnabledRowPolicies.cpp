#include <Access/EnabledRowPolicies.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Common/SipHash.h>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/algorithm/copy.hpp>

#include <algorithm>
#include <utility>


namespace DB
{

bool RowPolicyFilter::isAlwaysTrue() const
{
    bool value = false;
    return !expression || (tryGetLiteralBool(expression.get(), value) && value);
}

bool RowPolicyFilter::isAlwaysFalse() const
{
    bool value = false;
    return expression && (tryGetLiteralBool(expression.get(), value) && !value);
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

bool EnabledRowPolicies::hasFilterHidingRows(RowPolicyFilterType filter_type, bool unmatched_policies_hide_rows) const
{
    auto loaded = mixed_filters.load();
    if (!loaded)
        return false;

    return std::ranges::any_of(*loaded, [&](const auto & key_and_filter)
    {
        const auto & [key, filter] = key_and_filter;
        return key.filter_type == filter_type && filter
            && (!filter->isAlwaysTrue() || (unmatched_policies_hide_rows && filter->policies.empty()));
    });
}

RowPolicyFilterPtr combineRowPolicyFilters(RowPolicyFilterPtr filter, RowPolicyFilterPtr combine_with_filter)
{
    if (filter && combine_with_filter)
    {
        auto new_filter = std::make_shared<RowPolicyFilter>(*filter);

        if (filter->isAlwaysTrue())
        {
            new_filter->expression = combine_with_filter->expression;
        }
        else if (combine_with_filter->isAlwaysTrue())
        {
            new_filter->expression = filter->expression;
        }
        else
        {
            new_filter->expression = makeASTForLogicalAnd({filter->expression, combine_with_filter->expression});
        }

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
