#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/StorageFactory.h>
#include <Storages/System/StorageSystemTableEngines.h>

namespace DB
{

ColumnsDescription StorageSystemTableEngines::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", make_intrusive<DataTypeString>(), "The name of table engine."},
        {"supports_settings", make_intrusive<DataTypeUInt8>(), "Flag that indicates if table engine supports SETTINGS clause."},
        {"supports_skipping_indices", make_intrusive<DataTypeUInt8>(), "Flag that indicates if table engine supports skipping indices."},
        {"supports_projections", make_intrusive<DataTypeUInt8>(), "Flag that indicated if table engine supports projections."},
        {"supports_sort_order", make_intrusive<DataTypeUInt8>(),
            "Flag that indicates if table engine supports clauses PARTITION_BY, PRIMARY_KEY, ORDER_BY and SAMPLE_BY."
        },
        {"supports_ttl", make_intrusive<DataTypeUInt8>(), "Flag that indicates if table engine supports TTL."},
        {"supports_replication", make_intrusive<DataTypeUInt8>(), "Flag that indicates if table engine supports data replication."},
        {"supports_deduplication", make_intrusive<DataTypeUInt8>(), "Flag that indicates if table engine supports data deduplication."},
        {"supports_deferred_load", make_intrusive<DataTypeUInt8>(),
            "Flag that indicates if a table of this engine can be loaded on first access in a database with `lazy_load_tables`."},
        {"supports_parallel_insert", make_intrusive<DataTypeUInt8>(),
            "Flag that indicates if table engine supports parallel insert (see max_insert_threads setting)."
        },
        {"description", make_intrusive<DataTypeString>(),
            "A description of what the table engine does. "
            "For engines that have a dedicated documentation page, this contains the full Markdown body of that page; "
            "for the remaining engines it is a concise summary."
        },
        {"syntax", make_intrusive<DataTypeString>(),
            "How the table engine is used when creating a table. "
            "For most engines this is the ENGINE clause of a CREATE TABLE query, "
            "but some engines (such as the various kinds of views or the Loop engine) are used through other forms, "
            "such as CREATE VIEW or a SELECT from a table function."
        },
        {"examples", make_intrusive<DataTypeString>(), "Usage examples."},
        {"introduced_in", make_intrusive<DataTypeString>(), "The ClickHouse version in which the table engine was first introduced, in the form major.minor."},
        {"related", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of related table engines."},
    };
}

void StorageSystemTableEngines::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    for (const auto & pair : StorageFactory::instance().getAllStorages())
    {
        const auto & documentation = pair.second.documentation;

        int i = 0;
        res_columns[i]->insert(pair.first);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_settings);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_skipping_indices);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_projections);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_sort_order);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_ttl);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_replication);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_deduplication);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_deferred_load);
        ++i;
        res_columns[i]->insert(pair.second.features.supports_parallel_insert);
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
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemTableEngines) }
