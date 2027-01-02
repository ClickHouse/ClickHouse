#include <Storages/MergeTree/BM25Params.h>

#include <Columns/ColumnConst.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <DataTypes/IDataType.h>

#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

BM25Params parseBM25FunctionArguments(const ColumnsWithTypeAndName & arguments)
{
    if (arguments.size() > 2)
    {
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Function bm25 accepts at most two arguments (k1, b), got {}", arguments.size());
    }

    auto get_constant = [&](size_t i, const char * parameter_name)
    {
        const auto & argument = arguments[i];
        if (!isNumber(argument.type))
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument {} ({}) of function bm25 must be a number, got {}", i + 1, parameter_name, argument.type->getName());
        }

        if (!argument.column || !isColumnConst(*argument.column))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Argument {} ({}) of function bm25 must be a constant", i + 1, parameter_name);
        }

        Float64 value = applyVisitor(FieldVisitorConvertToNumber<Float64>(), (*argument.column)[0]);
        if (!std::isfinite(value))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} ({}) of function bm25 must be finite", i + 1, parameter_name);

        return value;
    };

    BM25Params params;

    if (!arguments.empty())
    {
        params.k1 = get_constant(0, "k1");
        if (params.k1 < 0.0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter k1 of function bm25 must be non-negative, got {}", params.k1);
    }

    if (arguments.size() > 1)
    {
        params.b = get_constant(1, "b");
        if (params.b < 0.0 || params.b > 1.0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter b of function bm25 must be in [0, 1], got {}", params.b);
    }

    return params;
}

}
