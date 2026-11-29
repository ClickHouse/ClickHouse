#include <Analyzer/QueryFoldedConstantsCache.h>

#include <Columns/ColumnConst.h>
#include <Common/SipHash.h>
#include <Parsers/IAST.h>

#include <optional>

namespace DB
{

namespace
{

/// A constant of a DAG often has no rows, but its data column always holds the value.
std::optional<UInt128> tryHashValue(const IColumn & value)
{
    const IColumn * data = &value;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(data))
        data = &column_const->getDataColumn();
    if (data->empty() || !data->valuesHaveFixedSize())
        return {};

    SipHash hash;
    hash.update(data->getName());
    data->updateHashWithValue(0, hash);
    return hash.get128();
}

}

ColumnConstPtr QueryFoldedConstantsCache::shareValue(const IQueryTreeNode::Hash & call, ColumnConstPtr value)
{
    if (!value->getDataColumn().valuesHaveFixedSize())
        return value;
    std::lock_guard lock(mutex);
    return values.try_emplace(call, std::move(value)).first->second;
}

void QueryFoldedConstantsCache::recordSource(const IColumn & value, const IAST & source)
{
    const auto value_hash = tryHashValue(value);
    if (!value_hash)
        return;
    SipHash source_hash;
    source.updateTreeHash(source_hash, /*ignore_aliases=*/true);
    std::lock_guard lock(mutex);
    sources.emplace(*value_hash, source_hash.get64());
}

UInt64 QueryFoldedConstantsCache::tryGetSource(const IColumn & value) const
{
    const auto value_hash = tryHashValue(value);
    if (!value_hash)
        return 0;
    std::lock_guard lock(mutex);
    auto it = sources.find(*value_hash);
    return it == sources.end() ? 0 : it->second;
}

}
