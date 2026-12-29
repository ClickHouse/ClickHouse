#include <Storages/TimeSeries/PrometheusQueryToSQL/groupSamplesBySeries.h>

#include <Parsers/ASTIdentifier.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

void groupSamplesBySeries(SelectQueryBuilder & builder, SQLQueryPiece & range_vector)
{
    /// A range vector made from a scalar has no `group` column. The result is still a vector grid with one series without
    /// tags, because the aggregate function returns NULL for a window without enough samples and only VECTOR_GRID can hold NULL.
    const bool from_scalar = (range_vector.store_method == StoreMethod::CONST_SCALAR)
        || (range_vector.store_method == StoreMethod::SINGLE_SCALAR) || (range_vector.store_method == StoreMethod::SCALAR_GRID);

    if (from_scalar)
    {
        builder.select_list.push_back(timeSeriesNoTagsGroupToAST());
        builder.select_list.back()->setAlias(ColumnNames::Group);
    }
    else if (range_vector.group_from_id)
    {
        builder.select_list.push_back(std::move(range_vector.group_from_id));
        builder.select_list.back()->setAlias(ColumnNames::Group);
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::ID));
    }
    else
    {
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    }
}

}
