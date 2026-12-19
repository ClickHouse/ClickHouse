#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/System/StorageSystemDataTypeFamilies.h>

namespace DB
{

ColumnsDescription StorageSystemDataTypeFamilies::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "Data type name."},
        {"case_insensitive", make_intrusive<DataTypeUInt8>(), "Property that shows whether you can use a data type name in a query in case insensitive manner or not. For example, `Date` and `date` are both valid."},
        {"alias_to", make_intrusive<DataTypeString>(), "Data type name for which `name` is an alias."},
        {"description", make_intrusive<DataTypeString>(), "A high-level description of what the data type is."},
        {"syntax", make_intrusive<DataTypeString>(), "How the data type is spelled in a query."},
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the data type was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related data types."},
    };
}

void StorageSystemDataTypeFamilies::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & factory = DataTypeFactory::instance();
    auto names = factory.getAllRegisteredNames();
    for (const auto & dtf_name : names)
    {
        const auto documentation = factory.getDocumentation(dtf_name);

        size_t i = 0;
        res_columns[i]->insert(dtf_name);
        ++i;
        res_columns[i]->insert(factory.isCaseInsensitive(dtf_name));
        ++i;

        if (factory.isAlias(dtf_name))
        {
            res_columns[i]->insert(factory.aliasTo(dtf_name));
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
        }

        res_columns[i]->insert(documentation.description);
        ++i;
        res_columns[i]->insert(documentation.syntaxAsString());
        ++i;
        res_columns[i]->insert(documentation.examplesAsString());
        ++i;
        res_columns[i]->insert(documentation.introducedInAsString());
        ++i;

        Array related;
        for (const auto & name : documentation.related)
            related.push_back(name);
        res_columns[i]->insert(related);
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDataTypeFamilies) }
