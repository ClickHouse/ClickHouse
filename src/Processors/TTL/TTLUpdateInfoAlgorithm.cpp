#include <Processors/TTL/TTLUpdateInfoAlgorithm.h>

namespace DB
{

TTLUpdateInfoAlgorithm::TTLUpdateInfoAlgorithm(
    const TTLExpressions & ttl_expressions_,
    const TTLDescription & description_,
    TTLUpdateField ttl_update_field_,
    String ttl_update_key_,
    const TTLInfo & old_ttl_info_,
    time_t current_time_,
    bool force_)
    : ITTLAlgorithm(ttl_expressions_, description_, old_ttl_info_, current_time_, force_)
    , ttl_update_field(ttl_update_field_)
    , ttl_update_key(ttl_update_key_)
{
}

void TTLUpdateInfoAlgorithm::execute(Block & block)
{
    if (block.empty())
        return;

    auto ttl_column = executeExpressionAndGetColumn(ttl_expressions.expression, block, description.result_column);

    /// A ROWS WHERE rule only deletes rows matching its predicate, so rows it can never touch must
    /// not widen the recorded min/max and leave the part looking due for a TTL merge that would
    /// find nothing to drop. The other fields apply to the whole part and take every row.
    ColumnPtr where_column;
    if (ttl_update_field == TTLUpdateField::ROWS_WHERE_TTL)
        where_column = executeExpressionAndGetColumn(ttl_expressions.where_expression, block, description.where_result_column);

    /// A zero TTL never expires, but `update` skips it, so a bound over the other rows alone would let
    /// a TTL merge drop the whole part or reset the whole column. Such a row pushes `max` to the last DateTime.
    const bool zero_keeps_max_open = ttl_update_field == TTLUpdateField::TABLE_TTL || ttl_update_field == TTLUpdateField::COLUMNS_TTL;

    const size_t rows = block.rows();
    PaddedPODArray<Int64> timestamps;
    extractTimestamps(ttl_column.get(), timestamps);

    for (size_t i = 0; i < rows; ++i)
    {
        if (where_column && !where_column->getBool(i))
            continue;
        if (ttl_update_field == TTLUpdateField::TABLE_TTL || ttl_update_field == TTLUpdateField::COLUMNS_TTL)
            new_ttl_info.updateZeroAsNever(timestamps[i]);
        else
            new_ttl_info.update(timestamps[i]);
    }
}

void TTLUpdateInfoAlgorithm::finalize(const MutableDataPartPtr & data_part) const
{
    if (ttl_update_field == TTLUpdateField::RECOMPRESSION_TTL)
    {
        data_part->ttl_infos.recompression_ttl[ttl_update_key] = new_ttl_info;
    }
    else if (ttl_update_field == TTLUpdateField::MOVES_TTL)
    {
        data_part->ttl_infos.moves_ttl[ttl_update_key] = new_ttl_info;
    }
    else if (ttl_update_field == TTLUpdateField::GROUP_BY_TTL)
    {
        data_part->ttl_infos.group_by_ttl[ttl_update_key] = new_ttl_info;
        data_part->ttl_infos.updatePartMinMaxTTL(new_ttl_info);
    }
    else if (ttl_update_field == TTLUpdateField::ROWS_WHERE_TTL)
    {
        /// Rules sharing a time expression share this slot (mirrors TTLDeleteAlgorithm); the
        /// callers wipe ttl_infos before finalize, so the first update lands on an empty slot.
        data_part->ttl_infos.rows_where_ttl[ttl_update_key].update(new_ttl_info);
        data_part->ttl_infos.updatePartMinMaxTTL(new_ttl_info);
    }
    else if (ttl_update_field == TTLUpdateField::TABLE_TTL)
    {
        data_part->ttl_infos.table_ttl = new_ttl_info;
        data_part->ttl_infos.updatePartMinMaxTTL(new_ttl_info);
    }
    else if (ttl_update_field == TTLUpdateField::COLUMNS_TTL)
    {
        data_part->ttl_infos.columns_ttl[ttl_update_key] = new_ttl_info;
        data_part->ttl_infos.updatePartMinMaxColumnTTL(new_ttl_info);
    }

}

}
