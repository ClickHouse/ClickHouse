#include <Storages/System/StorageSystemAsynchronousInserts.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/Context.h>
#include <Core/DecimalFunctions.h>
#include <Parsers/ASTInsertQuery.h>
#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>

namespace DB
{

static constexpr auto TIME_SCALE = 6;

ColumnsDescription StorageSystemAsynchronousInserts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"query", make_intrusive<DataTypeString>(), "Query text."},
        {"database", make_intrusive<DataTypeString>(), "Database name."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"format", make_intrusive<DataTypeString>(), "Format name."},
        {"first_update", make_intrusive<DataTypeDateTime64>(TIME_SCALE), "First insert time with microseconds resolution."},
        {"total_bytes", make_intrusive<DataTypeUInt64>(), "Total number of bytes waiting in the queue."},
        {"entries.query_id", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Array of query ids of the inserts waiting in the queue."},
        {"entries.bytes", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Array of bytes of each insert query waiting in the queue."},
    };
}

void StorageSystemAsynchronousInserts::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    using namespace std::chrono;

    auto * insert_queue = context->tryGetAsynchronousInsertQueue();
    if (!insert_queue)
        return;

    const auto current_user_id = context->getUserID();
    const bool show_all = context->getAccess()->isGranted(AccessType::SHOW_USERS);

    for (size_t shard_num = 0; shard_num < insert_queue->getPoolSize(); ++shard_num)
    {
        auto [queue, queue_lock] = insert_queue->getQueueLocked(shard_num);

        for (const auto & [first_update, elem] : queue)
        {
            const auto & [key, data] = elem;

            if (!show_all && key.user_id != current_user_id)
                continue;

            auto time_in_microseconds = [](const time_point<steady_clock> & timestamp)
            {
                auto time_diff = duration_cast<microseconds>(steady_clock::now() - timestamp);
                auto time_us = (system_clock::now() - time_diff).time_since_epoch().count();

                DecimalUtils::DecimalComponents<DateTime64> components{time_us / 1'000'000, time_us % 1'000'000};
                return DecimalField<DateTime64>(DecimalUtils::decimalFromComponents<DateTime64>(components, TIME_SCALE), TIME_SCALE);
            };

            const auto & insert_query = key.query->as<const ASTInsertQuery &>();
            size_t i = 0;

            res_columns[i]->insert(insert_query.formatForLogging());
            ++i;

            /// If query is "INSERT INTO FUNCTION" then table_id is empty.
            if (insert_query.table_id)
            {
                res_columns[i]->insert(insert_query.table_id.getDatabaseName());
                ++i;
                res_columns[i]->insert(insert_query.table_id.getTableName());
                ++i;
            }
            else
            {
                res_columns[i]->insertDefault();
                ++i;
                res_columns[i]->insertDefault();
                ++i;
            }

            res_columns[i]->insert(insert_query.format);
            ++i;
            res_columns[i]->insert(time_in_microseconds(first_update));
            ++i;
            res_columns[i]->insert(data->size_in_bytes);
            ++i;

            Array arr_query_id;
            Array arr_bytes;

            for (const auto & entry : data->entries)
            {
                arr_query_id.push_back(entry->query_id);
                arr_bytes.push_back(entry->chunk.byteSize());
            }

            res_columns[i]->insert(arr_query_id);
            ++i;
            res_columns[i]->insert(arr_bytes);
            ++i;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemAsynchronousInserts) }
