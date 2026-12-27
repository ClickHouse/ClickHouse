#include <Processors/QueryPlan/HeaderLayout.h>

#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void checkHeaderLayout(const Block & actual, const Block & expected, std::string_view description)
{
    bool equal = actual.columns() == expected.columns();
    for (size_t position = 0; equal && position < expected.columns(); ++position)
    {
        const auto & actual_column = actual.getByPosition(position);
        const auto & expected_column = expected.getByPosition(position);
        equal = actual_column.name == expected_column.name && actual_column.type->equals(*expected_column.type);
    }

    if (!equal)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The header [{}] of {} does not have the layout [{}]", actual.dumpStructure(), description, expected.dumpStructure());
}

}
