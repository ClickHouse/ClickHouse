#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/System/StorageSystemAggregateFunctionCombinators.h>

namespace DB
{

ColumnsDescription StorageSystemAggregateFunctionCombinators::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of the combinator."},
        {"is_internal", make_intrusive<DataTypeUInt8>(), "Whether this combinator is for internal usage only."},
        {"description", make_intrusive<DataTypeString>(), "A high-level description of what the combinator does."},
        {"syntax", make_intrusive<DataTypeString>(), "How the combinator is applied to an aggregate function name."},
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the combinator was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related combinators."},
    };
}

void StorageSystemAggregateFunctionCombinators::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & combinators = AggregateFunctionCombinatorFactory::instance().getAllAggregateFunctionCombinators();
    for (const auto & pair : combinators)
    {
        const auto & documentation = pair.documentation;

        size_t i = 0;
        res_columns[i]->insert(pair.name);
        ++i;
        res_columns[i]->insert(pair.combinator_ptr->isForInternalUsageOnly());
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
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemAggregateFunctionCombinators) }
