#include <Storages/System/StorageSystemUserDefinedTypes.h>

#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <Common/BitHelpers.h>
#include <Common/assert_cast.h>
#include <Core/Defines.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/UserDefinedTypeCatalog.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTCreateTypeQuery.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/extractTablesFilter.h>

namespace DB
{

ColumnsDescription StorageSystemUserDefinedTypes::getColumnsDescription()
{
    return {
        {"name", make_intrusive<DataTypeString>(), "Server-wide name of the column type."},
        {"base_type", make_intrusive<DataTypeString>(), "ClickHouse data type used for new columns."},
        {"create_query", make_intrusive<DataTypeString>(), "SQL that recreates the current type definition, including its checks."},
    };
}

Block StorageSystemUserDefinedTypes::getFilterSampleBlock() const
{
    return {{{}, make_intrusive<DataTypeString>(), "name"}};
}

void StorageSystemUserDefinedTypes::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8> columns_mask) const
{
    context->checkAccess(AccessType::SHOW_TYPES);
    const auto filter = extractTablesFilter(predicate, "name", context);
    auto append = [&](const ASTCreateTypeQuery & type, size_t sql_bytes)
    {
        size_t index = 0;
        if (columns_mask[0])
            res_columns[index++]->insertData(type.name.data(), type.name.size());
        if (columns_mask[1])
            res_columns[index++]->insertData(type.base_type.data(), type.base_type.size());
        if (columns_mask[2])
        {
            auto & column = assert_cast<ColumnString &>(*res_columns[index]);
            auto & chars = column.getChars();
            const auto sql = format({context, type});
            const size_t next_size = chars.size() + sql.size();
            /// Quoting and masking can change the length. Only use the estimate to
            /// cap a large allocation that the next row would trigger anyway.
            /// Compare the actual padded allocation sizes used by `ColumnString`.
            constexpr size_t padding = ColumnString::Chars::pad_left + ColumnString::Chars::pad_right;
            if (next_size >= DBMS_DEFAULT_BUFFER_SIZE && next_size > chars.capacity() && next_size <= sql_bytes
                && sql_bytes + padding < roundUpToPowerOfTwoOrZero(next_size + padding))
                chars.reserve_exact(sql_bytes);
            column.insertData(sql.data(), sql.size());
        }
    };
    context->getUserDefinedTypeCatalog().forEachDefinition(filter.names.get(), context, append);
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemUserDefinedTypes) }
