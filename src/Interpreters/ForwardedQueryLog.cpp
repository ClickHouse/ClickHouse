#include <Interpreters/ForwardedQueryLog.h>

#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeEnum.h>
#include <Interpreters/castColumn.h>
#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

/// The internal cast keeps an enum value the target type does not have, for example a new type of row of a newer
/// worker. Writing it would put an invalid value into the table, so the conversion throws instead.
template <typename T>
void checkEnumValues(const ColumnWithTypeAndName & converted)
{
    const auto * enum_type = typeid_cast<const DataTypeEnum<T> *>(converted.type.get());
    if (!enum_type)
        return;
    for (const T value : assert_cast<const ColumnVector<T> &>(*converted.column).getData())
    {
        if (!enum_type->hasValue(value))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The column {} of a forwarded row of system.query_log has the value {}, which is not in {}",
                converted.name, static_cast<Int64>(value), enum_type->getName());
    }
}

Block makeQueryLogSampleBlock()
{
    Block block;
    for (const auto & name_and_type : QueryLogElement::getColumnsDescription().getAll())
        block.insert({name_and_type.type->createColumn(), name_and_type.type, name_and_type.name});
    return block;
}

}

ConstBlockPtr renderForwardedQueryLogRows(const VectorWithMemoryTracking<QueryLogElement> & rows)
{
    if (rows.empty())
        return nullptr;

    ServerOwnedMemoryScope server_owned;
    Block result = makeQueryLogSampleBlock();
    MutableColumns columns = result.mutateColumns();
    for (const auto & row : rows)
        row.appendToBlock(columns);
    result.setColumns(std::move(columns));
    return makeServerOwned<const Block>(std::move(result));
}

Block convertForwardedQueryLogRows(const Block & worker_rows, const String & task_query_id, const String & initial_query_id)
{
    const size_t num_rows = worker_rows.rows();

    const auto & query_ids = *worker_rows.getByName("query_id").column;
    const auto & initial_query_ids = *worker_rows.getByName("initial_query_id").column;
    for (size_t row = 0; row < num_rows; ++row)
    {
        if (query_ids.getDataAt(row) != task_query_id || initial_query_ids.getDataAt(row) != initial_query_id)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "A row of system.query_log with query_id '{}' and initial_query_id '{}' does not belong to the task '{}' of the query '{}'",
                query_ids.getDataAt(row), initial_query_ids.getDataAt(row), task_query_id, initial_query_id);
    }

    static const Block sample = makeQueryLogSampleBlock();

    Block result = sample.cloneEmpty();
    for (size_t i = 0; i < result.columns(); ++i)
    {
        auto & target = result.getByPosition(i);
        if (const auto * source = worker_rows.findByName(target.name))
        {
            if (source->type->equals(*target.type))
                target.column = source->column;
            else
                target.column = castColumn(*source, target.type);
            /// A column of the same enum type can hold any value of its underlying integer type too.
            checkEnumValues<Int8>(target);
            checkEnumValues<Int16>(target);
        }
        else
            target.column = target.type->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst();
    }
    return result;
}

}
