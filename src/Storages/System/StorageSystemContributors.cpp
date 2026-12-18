#include <Storages/System/StorageSystemContributors.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/IColumn.h>
#include <Common/thread_local_rng.h>
#include <DataTypes/DataTypeString.h>

#include <algorithm>


/// One zero-terminated string per contributor.
extern const char auto_contributors[];
extern const size_t auto_contributors_size;

namespace DB
{
ColumnsDescription StorageSystemContributors::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", std::make_shared<DataTypeString>(), "Contributor (author) name from git log."},
    };
}

void StorageSystemContributors::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    std::vector<std::string_view> contributors;
    for (const char * it = auto_contributors; it < auto_contributors + auto_contributors_size; it += contributors.back().size() + 1)
        contributors.emplace_back(it);

    std::shuffle(contributors.begin(), contributors.end(), thread_local_rng);

    for (const auto & contributor : contributors)
        res_columns[0]->insert(String(contributor));
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemContributors) }
