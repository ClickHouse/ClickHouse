#pragma once

#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Core/Types.h>

#include <vector>

namespace DB
{

struct MinMaxCountColumn
{
    NameAndTypePair column;
    bool need_min = false;
    bool need_max = false;
};

using MinMaxCountColumns = std::vector<MinMaxCountColumn>;

struct ColumnMinMaxCount
{
    Field min;
    Field max;
    UInt64 non_null_rows = 0;
};

struct MinMaxCountStatistics
{
    UInt64 total_rows = 0;
    std::vector<ColumnMinMaxCount> columns;
};

}
