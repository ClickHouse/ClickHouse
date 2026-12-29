#include <Storages/System/StorageSystemDictionarySources.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Dictionaries/DictionarySourceFactory.h>

namespace DB
{

ColumnsDescription StorageSystemDictionarySources::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of the dictionary source, as specified in the SOURCE clause."},
        {"description", make_intrusive<DataTypeString>(),
            "A description of what the dictionary source does. "
            "For sources that have a dedicated documentation page, this contains the full Markdown body of that page; "
            "for the remaining sources it is a concise summary."},
        {"syntax", make_intrusive<DataTypeString>(), "The structure of the SOURCE clause used to specify the source. Note that some sources are subject to access control when a dictionary is created from a DDL query (as opposed to a server configuration file); see the `description` of the individual source for details."},
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the source was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related dictionary sources."},
    };
}

void StorageSystemDictionarySources::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & factory = DictionarySourceFactory::instance();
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
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDictionarySources) }
