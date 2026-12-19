#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Databases/DatabaseFactory.h>
#include <Storages/System/StorageSystemDatabaseEngines.h>

namespace DB
{

ColumnsDescription StorageSystemDatabaseEngines::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of database engine."},
        {"description", make_intrusive<DataTypeString>(), "A high-level description of what the database engine does."},
        {"syntax", make_intrusive<DataTypeString>(), "How the database engine is specified in the ENGINE clause of a CREATE DATABASE query."},
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the database engine was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related database engines."},
    };
}

void StorageSystemDatabaseEngines::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    for (const auto & [engine, creator] : DatabaseFactory::instance().getDatabaseEngines())
    {
        const auto & documentation = creator.documentation;

        int i = 0;
        res_columns[i]->insert(engine);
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
        for (const auto & name : documentation.related)
            related.push_back(name);
        res_columns[i]->insert(related);
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDatabaseEngines) }
