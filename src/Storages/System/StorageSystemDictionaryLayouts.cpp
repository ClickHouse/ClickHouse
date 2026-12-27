#include <Storages/System/StorageSystemDictionaryLayouts.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Dictionaries/DictionaryFactory.h>

namespace DB
{

ColumnsDescription StorageSystemDictionaryLayouts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of the dictionary layout, as specified in the LAYOUT clause."},
        {"is_complex", make_intrusive<DataTypeUInt8>(), "Whether the layout requires a complex key (a key consisting of several attributes or of a non-integer type)."},
        {"description", make_intrusive<DataTypeString>(),
            "A description of what the dictionary layout does. "
            "For layouts that have a dedicated documentation page, this contains the full Markdown body of that page; "
            "for the remaining layouts it is a concise summary."},
        {"syntax", make_intrusive<DataTypeString>(), "How the layout is specified in the LAYOUT clause of a CREATE DICTIONARY query."},
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the layout was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related dictionary layouts."},
    };
}

void StorageSystemDictionaryLayouts::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & factory = DictionaryFactory::instance();
    for (const auto & name : factory.getAllRegisteredNames())
    {
        const auto documentation = factory.getDocumentation(name);

        size_t i = 0;
        res_columns[i]->insert(name);
        ++i;
        res_columns[i]->insert(factory.isComplex(name));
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
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDictionaryLayouts) }
