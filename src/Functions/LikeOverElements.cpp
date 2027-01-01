#include <Functions/LikeOverElements.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/IFunctionAdaptors.h>


namespace DB
{

namespace
{

using Matches = PaddedPODArray<UInt8>;

class LikeOverElements
{
public:
    LikeOverElements(FunctionPtr function, bool negate_)
        : resolver(std::make_shared<FunctionToOverloadResolverAdaptor>(std::move(function)))
        , negate(negate_)
    {
    }

    /// Sets `matches[i]` if the value in row `i` matches the pattern in this row of `arguments`.
    void addMatches(const ColumnPtr & values, const DataTypePtr & type, ColumnsWithTypeAndName arguments, Matches & matches) const
    {
        arguments[0] = {values, type, ""};
        const auto function = resolver->build(arguments);
        const auto & result_type = function->getResultType();

        /// There are no values except NULL.
        if (isNothing(removeNullable(result_type)))
            return;

        const auto result = function->execute(arguments, result_type, matches.size(), /*dry_run=*/ false)
                                ->convertToFullIfWrapped()
                                ->convertToFullColumnIfLowCardinality();
        const auto * nullable = checkAndGetColumn<ColumnNullable>(result.get());
        const auto & data = assert_cast<const ColumnUInt8 &>(nullable ? nullable->getNestedColumn() : *result).getData();

        for (size_t i = 0; i < matches.size(); ++i)
            matches[i] |= (data[i] != static_cast<UInt8>(negate)) && !(nullable && nullable->isNullAt(i));
    }

    /// The same for the elements of arrays.
    void addMatchesInArrays(
        const ColumnPtr & elements,
        const DataTypePtr & type,
        IColumn::OffsetsView offsets,
        ColumnsWithTypeAndName arguments,
        Matches & matches) const
    {
        for (size_t i = 1; i < arguments.size(); ++i)
            arguments[i].column = arguments[i].column->replicate(offsets);

        Matches element_matches(elements->size(), 0);
        addMatches(elements, type, std::move(arguments), element_matches);

        size_t element = 0;
        for (size_t row = 0; row < offsets.size(); ++row)
        {
            UInt8 has_match = 0;
            for (; element < offsets[row]; ++element)
                has_match |= element_matches[element];
            matches[row] |= has_match;
        }
    }

private:
    FunctionOverloadResolverPtr resolver;
    bool negate;
};

}

ColumnPtr executeLikeOverElements(FunctionPtr function, bool negate, ColumnsWithTypeAndName arguments, size_t input_rows_count)
{
    /// The depth of nested `JSON` values comes from the data.
    checkStackSize();

    const LikeOverElements like(std::move(function), negate);
    const ColumnPtr column = arguments[0].column->convertToFullColumnIfConst();
    const DataTypePtr type = arguments[0].type;

    auto result = ColumnUInt8::create(input_rows_count, UInt8(0));
    auto & matches = result->getData();

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
    {
        const auto & array = assert_cast<const ColumnArray &>(*column);
        like.addMatchesInArrays(array.getDataPtr(), array_type->getNestedType(), array.getOffsets(), arguments, matches);
    }
    else if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        const auto & tuple = assert_cast<const ColumnTuple &>(*column);
        for (size_t i = 0; i < tuple.tupleSize(); ++i)
            like.addMatches(tuple.getColumnPtr(i), tuple_type->getElement(i), arguments, matches);
    }
    else if (const auto * map_type = typeid_cast<const DataTypeMap *>(type.get()))
    {
        like.addMatches(assert_cast<const ColumnMap &>(*column).getNestedColumnPtr(), map_type->getNestedType(), arguments, matches);
    }
    else
    {
        const auto & object = assert_cast<const ColumnObject &>(*column);
        const auto & object_type = assert_cast<const DataTypeObject &>(*type);
        const DataTypePtr dynamic_type = object_type.getDynamicType();

        for (const auto & [path, path_type] : object_type.getTypedPaths())
            like.addMatches(object.getTypedPaths().at(path), path_type, arguments, matches);

        for (const auto & [path, values] : object.getDynamicPaths())
            like.addMatches(values, dynamic_type, arguments, matches);

        const auto * serialized_values = object.getSharedDataPathsAndValues().second;
        auto shared_values = dynamic_type->createColumn();
        shared_values->reserve(serialized_values->size());
        for (size_t i = 0; i < serialized_values->size(); ++i)
            ColumnObject::deserializeValueFromSharedData(serialized_values, i, *shared_values);
        like.addMatchesInArrays(std::move(shared_values), dynamic_type, object.getSharedDataOffsets(), arguments, matches);
    }

    if (negate)
    {
        for (auto & match : matches)
            match = !match;
    }

    return result;
}

}
