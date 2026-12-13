#include <Storages/System/StorageSystemChangelog.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>

#include <charconv>


namespace DB
{

ColumnsDescription StorageSystemChangelog::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"version",
         make_intrusive<DataTypeTuple>(
             DataTypes{make_intrusive<DataTypeUInt16>(), make_intrusive<DataTypeUInt8>(), make_intrusive<DataTypeUInt16>()},
             Names{"major", "minor", "patch"}),
         "Version of the release the entry belongs to, as a comparable tuple. The curated changelog describes feature releases, so `patch` is 0."},
        {"release_date", make_intrusive<DataTypeDate>(), "Date of the release."},
        {"is_lts", make_intrusive<DataTypeUInt8>(), "1 if the release is a long-term support release."},
        {"category", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
         "Changelog section the entry belongs to, e.g. 'New Feature', 'Performance Improvement', 'Bug Fix'."},
        {"description", make_intrusive<DataTypeString>(), "Text of the changelog entry."},
        {"pull_requests", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt32>()),
         "Numbers of the pull requests the entry references."},
        {"authors", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Authors of the referenced pull requests."},
        {"merged_by", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
         "For the referenced pull requests written by AI agents, the people who merged them: "
         "the members of the ClickHouse organization who approved the pull request, "
         "or the person who merged it if nobody approved it. Empty for other entries."},
    };
}

namespace
{

/// The names of a tab-separated list.
Array splitNames(std::string_view list)
{
    Array names;
    while (!list.empty())
    {
        size_t tab = list.find('\t');
        names.push_back(String(list.substr(0, tab)));
        list = (tab == std::string_view::npos) ? std::string_view{} : list.substr(tab + 1);
    }
    return names;
}

}

void StorageSystemChangelog::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    for (size_t i = 0; i < auto_changelog_size; ++i)
    {
        const auto & entry = auto_changelog[i];

        res_columns[0]->insert(Tuple{entry.version_major, entry.version_minor, entry.version_patch});
        res_columns[1]->insert(entry.release_date_day_num);
        res_columns[2]->insert(entry.is_lts);
        res_columns[3]->insert(String(entry.category));
        res_columns[4]->insert(String(entry.description));

        Array pull_requests;
        {
            std::string_view list(entry.pull_requests);
            while (!list.empty())
            {
                size_t comma = list.find(',');
                std::string_view token = list.substr(0, comma);
                UInt32 number = 0;
                std::from_chars(token.data(), token.data() + token.size(), number);
                pull_requests.push_back(number);
                list = (comma == std::string_view::npos) ? std::string_view{} : list.substr(comma + 1);
            }
        }
        res_columns[5]->insert(pull_requests);

        res_columns[6]->insert(splitNames(entry.authors));
        res_columns[7]->insert(splitNames(entry.merged_by));
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemChangelog) }
