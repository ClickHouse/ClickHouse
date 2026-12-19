#include <Storages/System/StorageSystemDataSkippingIndexTypes.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Storages/MergeTree/MergeTreeIndices.h>

namespace DB
{

ColumnsDescription StorageSystemDataSkippingIndexTypes::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of the data skipping index type, as specified in the TYPE of an INDEX declaration."},
        {"description", make_intrusive<DataTypeString>(), "A high-level description of what the data skipping index type does."},
        {"syntax", make_intrusive<DataTypeString>(), "How the index is declared in an INDEX clause of a CREATE TABLE query."},
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the index type was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related data skipping index types."},
    };
}

void StorageSystemDataSkippingIndexTypes::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & factory = MergeTreeIndexFactory::instance();
    for (const auto & name : factory.getAllRegisteredNames())
    {
        const auto documentation = factory.getDocumentation(name);

        size_t i = 0;
        res_columns[i]->insert(name);
        ++i;
        res_columns[i]->insert(documentation.description);
        ++i;
        res_columns[i]->insert(documentation.syntaxAsString());
        ++i;
        res_columns[i]->insert(documentation.examplesAsString());
        ++i;
        res_columns[i]->insert(documentation.introducedInAsString());
        ++i;

        Array related;
        for (const auto & related_name : documentation.related)
            related.push_back(related_name);
        res_columns[i]->insert(related);
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDataSkippingIndexTypes) }
