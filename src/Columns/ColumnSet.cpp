#include <Columns/ColumnSet.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Common/typeid_cast.h>


namespace DB
{

bool isSetMutableDuringQuery(const IColumn & column)
{
    const IColumn * data = &column;
    if (const auto * column_const = typeid_cast<const ColumnConst *>(data))
        data = &column_const->getDataColumn();

    if (const auto * column_set = typeid_cast<const ColumnSet *>(data))
        return !column_set->getData() || column_set->getData()->isMutableDuringQuery();

    if (const auto * column_function = typeid_cast<const ColumnFunction *>(data))
        for (const auto & captured : column_function->getCapturedColumns())
            if (captured.column && isSetMutableDuringQuery(*captured.column))
                return true;

    return false;
}

}
