#include <Storages/System/StorageSystemStatements.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Parsers/ParserRegistry.h>

#include <boost/algorithm/string/trim.hpp>

namespace DB
{

ColumnsDescription StorageSystemStatements::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of the SQL statement."},
        {"syntax", make_intrusive<DataTypeString>(), "The syntax of the statement."},
        {"description", make_intrusive<DataTypeString>(), "A description of what the statement does, with usage examples."},
        {"parent_name", make_intrusive<DataTypeString>(), "The name of the enclosing statement, e.g. SELECT for the WHERE clause. Empty for a top-level statement."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related statements."},
    };
}

void StorageSystemStatements::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// SQL statement documentation is stored in the parsers which parse them
    for (const auto & creator : ParserRegistry::instance().getCreators())
    {
        for (const auto & [statement_name, documentation] : creator()->getDocumentation())
        {
            size_t i = 0;
            res_columns[i]->insert(statement_name);
            ++i;
            res_columns[i]->insert(documentation.syntaxAsString());
            ++i;
            res_columns[i]->insert(boost::algorithm::trim_copy(documentation.description));
            ++i;
            res_columns[i]->insert(documentation.parent);
            ++i;

            Array related;
            for (const auto & related_name : documentation.related)
                related.push_back(related_name);
            res_columns[i]->insert(related);
            ++i;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemStatements) }
