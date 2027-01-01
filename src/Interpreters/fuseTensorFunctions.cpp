#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/TensorGraph.h>
#include <Functions/TensorLayout.h>
#include <Functions/TensorLoop.h>
#include <Functions/TensorOperators.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/fuseTensorFunctions.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <base/arithmeticOverflow.h>
#include <Common/typeid_cast.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <array>
#include <memory>
#include <mutex>
#include <vector>
#include <cmath>
#include <functional>
#include <limits>
#include <optional>
#include <ranges>
#include <stack>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

using Node = ActionsDAG::Node;
using NodeRawConstPtrs = ActionsDAG::NodeRawConstPtrs;

/// The type of elements if the value is a tensor, and the type itself otherwise.
TypeIndex getElementType(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->element_type : type->getTypeId();
}

/// Integers that a graph takes as they are. Functions that only move elements leave them so, and others convert them.
bool isConvertedElementType(TypeIndex type)
{
    return TensorLayout::isConvertedElementType(type);
}

/// The type of elements for constant arrays, which are converted to the type of the graph.
constexpr TypeIndex any_element_type = TypeIndex::Nothing;

/// An `Array`, also a multidimensional one, of numbers of any type.
bool isArrayOfNumbers(const DataTypePtr & type)
{
    const IDataType * element_type = type.get();
    while (true)
    {
        if (const auto * array = typeid_cast<const DataTypeArray *>(element_type))
            element_type = array->getNestedType().get();
        else if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element_type))
            element_type = fixed_array->getNestedType().get();
        else
            break;
    }
    return typeid_cast<const DataTypeArray *>(type.get()) && isNativeNumber(element_type->getPtr());
}

/// The number of dimensions, and the type of the elements.
std::pair<size_t, const IDataType *> getRankAndElement(const DataTypePtr & type)
{
    size_t rank = 0;
    const IDataType * element_type = type.get();
    while (true)
    {
        if (const auto * array = typeid_cast<const DataTypeArray *>(element_type))
            element_type = array->getNestedType().get();
        else if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element_type))
            element_type = fixed_array->getNestedType().get();
        else
            return {rank, element_type};
        ++rank;
    }
}

/// 0 also for an array of something else than numbers.
size_t getRank(const DataTypePtr & type)
{
    const auto [rank, element_type] = getRankAndElement(type);
    return isNativeNumber(element_type->getPtr()) ? rank : 0;
}

/// The arrays of the results of conditions, and of positions and counts.
bool isArrayOfUInt(const DataTypePtr & type)
{
    const auto [rank, element_type] = getRankAndElement(type);
    return rank != 0 && WhichDataType(*element_type).isNativeUInt();
}

/// An `Array`, whose size the type does not tell, of the elements that the tensors of a graph can have.
bool isArrayOfElements(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape && shape->hasUnknownSizes();
}

bool hasUnknownSizes(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->hasUnknownSizes() : isArrayOfNumbers(type);
}

using Sizes = VectorWithMemoryTracking<UInt64>;

/// The sizes of the dimensions, and none for a number.
Sizes getSizes(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->sizes : Sizes{};
}

/// The sizes of the result of an operation that broadcasts. A size that is not known can be known from the other operand.
Sizes broadcastSizes(const Sizes & lhs, const Sizes & rhs)
{
    const auto & longer = lhs.size() >= rhs.size() ? lhs : rhs;
    const auto & shorter = lhs.size() >= rhs.size() ? rhs : lhs;
    Sizes result = longer;
    for (size_t i = 0; i < shorter.size(); ++i)
    {
        auto & size = result[longer.size() - shorter.size() + i];
        if (size == 1 || (size == TensorShape::UNKNOWN_SIZE && shorter[i] != 1))
            size = shorter[i];
    }
    return result;
}

/// The shape of a constant `Array`, which its type does not tell. Null if the arrays in it have different sizes, or if one is empty.
std::optional<Sizes> tryGetSizesOfConstant(const IColumn & column)
{
    Sizes sizes;
    const auto * column_const = typeid_cast<const ColumnConst *>(&column);
    const IColumn * data = column_const ? &column_const->getDataColumn() : &column;
    size_t num_values = 1;
    while (true)
    {
        if (data->size() < num_values)
            return {};
        if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(data))
        {
            sizes.push_back(fixed_array->getArraySize());
            data = &fixed_array->getData();
        }
        else if (const auto * array = typeid_cast<const ColumnArray *>(data))
        {
            const auto & offsets = array->getOffsets();
            const size_t size = offsets[0];
            for (size_t i = 1; i < num_values; ++i)
                if (offsets[i] != (i + 1) * size)
                    return {};
            sizes.push_back(size);
            data = &array->getData();
        }
        else
            return sizes;
        if (sizes.back() == 0)
            return {};
        num_values *= sizes.back();
    }
}

/// The shape of the value of a node, and the type of its elements in a graph. A number has no dimensions. Null if it is not known.
using GetShape = std::function<std::optional<TensorShape>(const Node *)>;

/// `arrayFold` that has become a loop.
struct TensorLoopFunction
{
    TensorOperations operations;
    TensorLoop loop;
    /// The captured values, the arrays, and the initial accumulator.
    NodeRawConstPtrs operands;
    size_t num_arrays = 0;
};

/// The number of the element, from 0, that `tupleElement` or `getSubcolumn` returns.
std::optional<size_t> tryGetTupleElement(const Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column || node.children.size() != 2
        || (node.function_base->getName() != "tupleElement" && node.function_base->getName() != "getSubcolumn"))
        return {};
    const auto * tuple = typeid_cast<const DataTypeTuple *>(node.children.at(0)->result_type.get());
    const auto * index = node.children.at(1)->getWithoutAlias();
    if (!tuple || !index->column)
        return {};
    /// A constant without rows, as in a header, still has its value.
    const auto * column_const = typeid_cast<const ColumnConst *>(index->column.get());
    const IColumn & column = column_const ? column_const->getDataColumn() : *index->column;
    if (column.empty())
        return {};
    if (isString(index->result_type))
        return tuple->tryGetPositionByName(column.getDataAt(0));
    if (!isUInt8(index->result_type) && !isUInt16(index->result_type) && !isUInt32(index->result_type) && !isUInt64(index->result_type))
        return {};
    const UInt64 number = column.getUInt(0);
    if (number == 0 || number > tuple->getElements().size())
        return {};
    return number - 1;
}

/// The norms and distances of `Array` are faster than a graph for shorter vectors, because Tensor Engine calls each operation for every row.
constexpr size_t min_size_of_vectors_for_graph = 256;

/// Lists of more combinations are left to the functions.
constexpr size_t max_positions = 1 << 16;

/// Longer loops are left to `arrayFold`.
constexpr size_t max_operations_of_fold = 1000;

/** Translates `arrayMap` and `arrayFold` of tensors.
  *
  * `arrayFold` of constant arrays is a loop with a known number of steps, so the expression of the lambda function is repeated for each of
  * them. The accumulator is a tensor, and the elements of the arrays are constant numbers or tensors, for example, the weights of a layer.
  *
  * If the accumulator is a tuple, `arrayFold` becomes a loop of Tensor Engine, see `tryTranslateLoop`. Only then a tensor can also have
  * dimensions that are an `Array`, whose sizes are not known.
  *
  * For `arrayMap`, the expression of the lambda function is computed for whole tensors instead of single elements.
  * A lambda argument becomes a tensor with one more dimension at the front. Broadcasting aligns the last dimensions,
  * so an operation must not combine it with a value that has more dimensions than the argument, for example, a number with a vector.
  */
class LambdaTranslator
{
public:
    static std::optional<TensorFunction> tryTranslateFold(const Node & node, const GetShape & get_shape)
    {
        if (!isTensorType(node.result_type))
            return {};
        const auto lambda = tryGetLambda(node.children.at(0), nullptr);
        if (!lambda)
            return {};

        LambdaTranslator translator(getElementType(node.result_type), &get_shape);
        auto & function = translator.function;
        translator.addCapturedOperands(*lambda);
        const Value accumulator{.number = function.operands.size(), .is_mapped = false, .sizes = getSizes(node.result_type)};
        function.operands.push_back(node.children.back());
        translator.convertOperands();
        const auto result = translator.translateFold(node, *lambda, accumulator, nullptr);
        if (!result || function.operations.empty() || result->number + 1 != function.operands.size() + function.operations.size())
            return {};
        function.is_loop = true;
        function.shape = *tryGetTensorShape(node.result_type);
        return function;
    }

    /// The functions that compute something of an array, or of the results of a lambda function.
    static bool isReduction(std::string_view name)
    {
        static const UnorderedSetWithMemoryTracking<std::string_view> functions{
            "arrayAll", "arrayAvg", "arrayCount", "arrayCumSum", "arrayDifference",
            "arrayExists", "arrayMax", "arrayMin", "arrayProduct", "arraySum"};
        return functions.contains(name);
    }

    /// The functions that select or sort elements of the first array by the results of a lambda function.
    static bool isSelectionByLambda(const Node & node)
    {
        static const UnorderedSetWithMemoryTracking<std::string_view> functions{
            "arrayFill", "arrayFirst", "arrayFirstIndex", "arrayLast", "arrayLastIndex", "arrayPartialReverseSort", "arrayPartialSort",
            "arrayReverseFill", "arrayReverseSort", "arraySort"};
        return functions.contains(node.function_base->getName()) && WhichDataType(node.children.at(0)->result_type).isFunction();
    }

    /// The first of the arrays among the arguments of a function with a lambda function.
    static size_t getNumberOfFirstArray(const Node & node)
    {
        const String & name = node.function_base->getName();
        return name == "arrayPartialSort" || name == "arrayPartialReverseSort" ? 2 : 1;
    }

    /// The size of the result of `arrayFilter` differs between the rows, so it is not a tensor. But a function that reduces it to a number
    /// can be computed for all elements with a mask. Null if `node` is not such a function of `arrayFilter`.
    static const Node * tryGetFilter(const Node & node)
    {
        static const UnorderedSetWithMemoryTracking<std::string_view> functions{
            "arrayAvg", "arrayMax", "arrayMin", "arrayProduct", "arraySum", "empty", "length", "notEmpty"};
        if (node.children.size() != 1 || !functions.contains(node.function_base->getName()))
            return nullptr;
        const auto * filter = node.children[0]->getWithoutAlias();
        return !filter->column && isFunction(filter, "arrayFilter") ? filter : nullptr;
    }

    /// `arrayMap`, or a function that uses the results of a lambda function. If `filter` is set, it is the argument of `node`.
    static std::optional<TensorFunction> tryTranslateMap(const Node & node, const GetShape & get_shape, const Node * filter = nullptr)
    {
        /// Without the conversion, there is less to move.
        auto function = tryTranslateMap(node, get_shape, filter, /*moves_integers=*/ true);
        return function ? function : tryTranslateMap(node, get_shape, filter, /*moves_integers=*/ false);
    }

    /// With `moves_integers`, a function that only moves elements which are integers.
    static std::optional<TensorFunction> tryTranslateMap(const Node & node, const GetShape & get_shape, const Node * filter, bool moves_integers)
    {
        const String & name = node.function_base->getName();
        const Node & map = filter ? *filter : node;
        const size_t first_array = getNumberOfFirstArray(map);
        std::optional<TensorShape> first;
        VectorWithMemoryTracking<Sizes> arrays_sizes;
        for (size_t i = first_array; i < map.children.size(); ++i)
        {
            const auto shape = get_shape(map.children[i]);
            /// Different sizes are an error, which the function reports.
            if (!shape || shape->sizes.empty() || (first && first->sizes[0] != shape->sizes[0]))
                return {};
            if (!first)
                first = shape;
            else if (!mergeElementType(first->element_type, shape->element_type))
                return {};
            arrays_sizes.push_back(shape->sizes);
        }
        if (!first || first->element_type == any_element_type || !chooseElementType(first->element_type, node, moves_integers))
            return {};
        /// A `FixedArray` has the type of the elements in the graph.
        if (isTensorType(node.result_type) && getElementType(node.result_type) != first->element_type)
            return {};
        const auto lambda = tryGetLambda(map.children.at(0), nullptr);
        if (!lambda)
            return {};

        LambdaTranslator translator(first->element_type, &get_shape);
        if (!translator.isIntermediateType(node.result_type))
            return {};
        translator.addCapturedOperands(*lambda);
        Values arrays;
        for (size_t i = first_array; i < map.children.size(); ++i)
        {
            arrays.push_back({.number = translator.function.operands.size(), .is_mapped = true, .sizes = arrays_sizes[i - first_array]});
            translator.function.operands.push_back(map.children[i]);
        }
        translator.convertOperands();
        for (auto & array : arrays)
            array = translator.getConverted(array);
        auto result = translator.translateLambda(*lambda, arrays, /*is_map=*/ true);
        if (result && name != "arrayMap")
        {
            /// There is no outer function.
            result->is_mapped = false;
            arrays[0].is_mapped = false;
            result = translator.addFunctionOfLambda(name, arrays[0], *result, filter != nullptr);
        }

        /// Without operations, the function returns its argument. The result of the last operation is the result of the function.
        auto & function = translator.function;
        if (!result || function.operations.empty() || result->number + 1 != function.operands.size() + function.operations.size())
            return {};
        if (moves_integers && !onlyMovesElements(function, get_shape))
            return {};
        function.shape = {.element_type = first->element_type, .sizes = result->sizes};
        return function;
    }

    /// Constant arrays have any type, and integers are converted. False if the types are different.
    static bool mergeElementType(TypeIndex & type, TypeIndex other)
    {
        if (type == any_element_type || (isConvertedElementType(type) && TensorLayout::isSupportedElementType(other)))
            type = other;
        return other == any_element_type || type == other || (isConvertedElementType(other) && TensorLayout::isSupportedElementType(type));
    }

    /// If all arrays have integers, `type` becomes the type of the result, which the graph computes `node` with. False if the result is also
    /// not floating point: integers are faster without a graph. With `moves_integers`, the type stays, and must be the one of the result.
    static bool chooseElementType(TypeIndex & type, const Node & node, bool moves_integers)
    {
        if (!isConvertedElementType(type))
            return !moves_integers;
        const auto [rank, element] = getRankAndElement(node.result_type);
        if (moves_integers)
            return rank != 0 && element->getTypeId() == type && !isBool(element->getPtr());
        type = element->getTypeId();
        return TensorLayout::isSupportedElementType(type);
    }

    /// Then a graph can do it before the conversion of the elements.
    static bool onlyMovesElements(const TensorFunction & function, const GetShape & get_shape)
    {
        static constexpr std::string_view names[] = {"concat", "gather", "reshape", "slice", "transpose"};
        /// Some operations can be unused, for example, a constant that is only a position.
        const size_t num_operands = function.operands.size();
        VectorWithMemoryTracking<bool> is_used(function.operations.size(), false);
        is_used.back() = true;
        for (size_t i = function.operations.size(); i > 0; --i)
            if (is_used[i - 1])
                for (size_t operand : function.operations[i - 1].operands)
                    if (operand >= num_operands)
                        is_used[operand - num_operands] = true;
        return std::ranges::all_of(function.operations, [&](const TensorOperation & operation)
        {
            if (!is_used[&operation - function.operations.data()])
                return true;
            /// A number has the type that the graph computes with.
            if (std::ranges::any_of(operation.operands, [&](size_t operand)
                    { return operand < function.operands.size() && get_shape(function.operands[operand])->sizes.empty(); }))
                return false;
            if (operation.einsum)
                return getEinsumSpec(operation).inputs.size() == 1 && getEinsumSpec(operation).contracted.empty();
            if (!operation.indices.empty())
                return true;
            if (operation.expression.empty())
                return false;
            for (size_t begin = operation.expression.find('('); begin != String::npos; begin = operation.expression.find('(', begin + 1))
            {
                const std::string_view expression = std::string_view(operation.expression).substr(begin + 1);
                if (!std::ranges::contains(names, expression.substr(0, expression.find(' '))))
                    return false;
            }
            return true;
        });
    }

    static TensorOperation makeConversion(size_t operand, TypeIndex element_type_)
    {
        TensorOperation operation;
        operation.expression = fmt::format("(convert $0 {})", element_type_ == TypeIndex::Float32 ? "Float32" : "Float64");
        operation.operands.push_back(operand);
        return operation;
    }

    static bool isDistance(std::string_view name)
    {
        return name == "L2Norm" || name == "L2SquaredNorm" || name == "L2Normalize" || name == "L2Distance" || name == "L2SquaredDistance"
            || name == "cosineDistance" || name == "dotProduct" || name == "arrayDotProduct" || name == "L1Norm" || name == "L1Normalize"
            || name == "L1Distance" || name == "LinfNorm" || name == "LinfNormalize" || name == "LinfDistance";
    }

    enum class ArgumentKind : uint8_t
    {
        /// A tensor or a number in the graph.
        Value,
        /// Only the shape of the array is used.
        Shape,
        /// A number that has to be constant, for example, a position, because the shape of the result depends on it.
        Constant,
    };

    /// The kinds of the arguments of the functions that `addCall` translates. Empty for other functions.
    static VectorWithMemoryTracking<ArgumentKind> getArgumentKinds(const Node & node)
    {
        using enum ArgumentKind;
        using Kinds = VectorWithMemoryTracking<ArgumentKind>;
        const String & name = node.function_base->getName();
        const size_t num_arguments = node.children.size();
        if (isDistance(name) || name == "arrayConcat")
            return Kinds(num_arguments, Value);

        static const UnorderedMapWithMemoryTracking<std::string_view, Kinds> functions
        {
            {"arrayAll", {Value}},
            {"arrayAvg", {Value}},
            {"arrayBlocks", {Value, Constant}},
            {"arrayBottomK", {Constant, Value}},
            {"arrayCombinations", {Value, Constant}},
            {"arrayCount", {Value}},
            {"arrayCumSum", {Value}},
            {"arrayDifference", {Value}},
            {"arrayElement", {Value, Constant}},
            {"arrayEnumerate", {Shape}},
            {"arrayExists", {Value}},
            {"arrayFlatten", {Value}},
            {"arrayFlattenedLength", {Shape}},
            {"arrayMax", {Value}},
            {"arrayMaxIndex", {Value}},
            {"arrayMin", {Value}},
            {"arrayMinIndex", {Value}},
            {"arrayPartialPermutations", {Value, Constant}},
            {"arrayPartialReverseSort", {Constant, Value}},
            {"arrayPartialSort", {Constant, Value}},
            {"arrayPermutations", {Value}},
            {"arrayPopBack", {Value}},
            {"arrayPopFront", {Value}},
            {"arrayProduct", {Value}},
            {"arrayPushBack", {Value, Value}},
            {"arrayPushFront", {Value, Value}},
            {"arrayReduce", {Constant, Value}},
            {"arrayReduceInRanges", {Constant, Constant, Value}},
            {"arrayRemoveAt", {Value, Constant}},
            {"arrayResize", {Value, Constant, Value}},
            {"arrayReverse", {Value}},
            {"arrayReverseSort", {Value}},
            {"arrayRotateLeft", {Value, Constant}},
            {"arrayRotateRight", {Value, Constant}},
            {"arrayShiftLeft", {Value, Constant, Value}},
            {"arrayShiftRight", {Value, Constant, Value}},
            {"arrayShingles", {Value, Constant}},
            {"arraySlice", {Value, Constant, Constant}},
            {"arraySlidingWindows", {Value, Constant, Constant}},
            {"arraySort", {Value}},
            {"arrayTopK", {Constant, Value}},
            {"arrayTranspose", {Value}},
            {"arrayWithConstant", {Constant, Value}},
            {"countEqual", {Value, Value}},
            {"empty", {Shape}},
            {"has", {Value, Value}},
            {"hasAll", {Value, Value}},
            {"hasAny", {Value, Value}},
            {"indexOf", {Value, Value}},
            {"length", {Shape}},
            {"notEmpty", {Shape}},
            {"replicate", {Value, Shape}},
        };
        static const UnorderedSetWithMemoryTracking<std::string_view> functions_with_optional_argument{
            "arrayResize", "arrayShiftLeft", "arrayShiftRight", "arraySlice", "arraySlidingWindows"};

        const auto it = functions.find(name);
        if (it == functions.end())
            return {};
        auto kinds = it->second;
        if (kinds.size() == num_arguments + 1 && functions_with_optional_argument.contains(name))
            kinds.pop_back();
        /// For example, a lambda function, which these functions can also have.
        return kinds.size() == num_arguments ? kinds : Kinds{};
    }

    static bool isTranslatedCall(const Node & node) { return !getArgumentKinds(node).empty(); }

    static std::optional<TensorFunction> tryTranslateCall(const Node & node, const GetShape & get_shape)
    {
        /// Without the conversion, there is less to move.
        auto function = tryTranslateCall(node, get_shape, /*moves_integers=*/ true);
        return function ? function : tryTranslateCall(node, get_shape, /*moves_integers=*/ false);
    }

    static std::optional<TensorFunction> tryTranslateCall(const Node & node, const GetShape & get_shape, bool moves_integers)
    {
        /// The number would be the only result of the graph, or an operand that is faster to compute without it.
        const String & name = node.function_base->getName();
        if (name == "length" || name == "arrayFlattenedLength" || name == "empty" || name == "notEmpty")
            return {};

        const auto kinds = getArgumentKinds(node);
        TypeIndex element_type = any_element_type;
        TensorFunction function;
        Values arguments;
        VectorWithMemoryTracking<std::pair<size_t, TypeIndex>> types_of_numbers;
        for (size_t i = 0; i < kinds.size(); ++i)
        {
            auto & argument = arguments.emplace_back();
            if (kinds[i] == ArgumentKind::Constant)
                continue;
            auto shape = get_shape(node.children[i]);
            if (!shape || (!shape->sizes.empty() && !mergeElementType(element_type, shape->element_type)))
                return {};
            argument.sizes = std::move(shape->sizes);
            if (kinds[i] == ArgumentKind::Value)
            {
                argument.number = function.operands.size();
                if (argument.sizes.empty())
                    types_of_numbers.emplace_back(argument.number, shape->element_type);
                function.operands.push_back(node.children[i]);
            }
        }
        /// For example, `arrayWithConstant`.
        if (element_type == any_element_type)
            element_type = getElementType(node.result_type);
        else if (!chooseElementType(element_type, node, moves_integers))
            return {};
        if (!TensorLayout::isSupportedElementType(element_type) && !moves_integers)
            return {};

        LambdaTranslator translator(element_type, &get_shape);
        translator.function = std::move(function);
        for (const auto & [number, type] : types_of_numbers)
            if (!translator.isExactType(type))
                translator.inexact_operands.insert(number);
        translator.convertOperands();
        for (size_t i = 0; i < kinds.size(); ++i)
            if (kinds[i] == ArgumentKind::Value)
                arguments[i] = translator.getConverted(arguments[i]);
        const auto result = translator.addCall(node, arguments, {});
        auto & translated = translator.function;
        if (!result || translated.operations.empty() || result->number + 1 != translated.operands.size() + translated.operations.size())
            return {};
        if (moves_integers && !onlyMovesElements(translated, get_shape))
            return {};
        translated.shape = {.element_type = element_type, .sizes = result->sizes};
        return translated;
    }

    /** `arrayFold` with a tuple as the accumulator. Its elements are the states: `UInt32`, tensors, and arrays that only grow: every step
      * appends the same number of elements to them. The elements of the arrays that are folded can be used if they are `UInt32`.
      *
      * `if(condition, accumulator, next)`, where the condition depends only on the accumulator, ends the loop: once the condition is true,
      * the accumulator does not change any more.
      *
      * If `result_state` is set, only this element of the result is needed.
      */
    static std::optional<TensorLoopFunction> tryTranslateLoop(const Node & node, std::optional<size_t> result_state)
    {
        const auto * tuple = typeid_cast<const DataTypeTuple *>(node.result_type.get());
        const auto lambda = tuple ? tryGetLambda(node.children.at(0), nullptr) : std::nullopt;
        if (!lambda)
            return {};

        TensorLoop loop;
        loop.result_state = result_state;
        std::optional<TypeIndex> element_type;
        for (const auto & type : tuple->getElements())
        {
            using Kind = TensorLoop::State::Kind;
            auto & state = loop.states.emplace_back();
            state.type = type;
            const auto shape = tryGetTensorShape(type);
            const auto * array = typeid_cast<const DataTypeArray *>(type.get());
            if (WhichDataType(type).isUInt32())
                state.kind = Kind::Number;
            else if (array && WhichDataType(array->getNestedType()).isUInt32())
                state.kind = Kind::Array;
            else if (shape && (isTensorType(type) || (array && std::ranges::count(shape->sizes, TensorShape::UNKNOWN_SIZE) == 1)))
            {
                state.kind = array ? Kind::Array : Kind::Tensor;
                if (element_type && *element_type != shape->element_type)
                    return {};
                element_type = shape->element_type;
            }
            else
                return {};
        }
        if (!element_type)
            return {};
        loop.element_type = *element_type;

        /// A number in the graph is less than the one of the query by an offset, because positions are from 0 there. The offset is known
        /// after the translation of the step, and has to be the same before it. In the query, a state is usually a position from 0 or from 1.
        for (UInt32 offset : {0, 1})
        {
            for (auto & state : loop.states)
                state.offset = offset;
            if (auto result = tryTranslateLoop(node, *lambda, loop))
                return result;
            /// With the offsets that the first step has found.
            if (auto result = tryTranslateLoop(node, *lambda, loop))
                return result;
        }
        return {};
    }

private:
    struct Lambda;

    /// With the assumed offsets of the states. It fails if they are other ones, which are then in `loop`.
    static std::optional<TensorLoopFunction> tryTranslateLoop(const Node & node, const Lambda & lambda, TensorLoop & loop)
    {
        LambdaTranslator translator(loop.element_type);
        translator.loop = &loop;
        loop.until.reset();
        loop.used_arrays.clear();
        translator.addCapturedOperands(lambda);
        TensorLoopFunction result;
        result.num_arrays = node.children.size() - 2;
        auto & operands = translator.function.operands;
        operands.insert(operands.end(), node.children.begin() + 1, node.children.end());

        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            TensorOperation operation;
            operation.state = i;
            loop.states[i].current = translator.addOperation(std::move(operation), false).number;
        }
        const auto next = translator.translateStep(lambda);
        if (!next)
            return {};

        bool is_changed = false;
        bool are_offsets_equal = true;
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            auto & state = loop.states[i];
            const auto & value = next->at(i);
            state.next = value.number;
            if (!state.isChanged())
            {
                /// For example, a counter. The graph cannot add numbers of `UInt32`.
                if (state.offset != value.offset)
                    return {};
                continue;
            }
            is_changed |= !loop.result_state || *loop.result_state == i;
            if (state.kind == TensorLoop::State::Kind::Array)
            {
                if (value.grown_state != i)
                    return {};
                state.appended = value.appended;
            }
            else if (value.grown_state)
                return {};
            if (state.kind == TensorLoop::State::Kind::Number)
                are_offsets_equal &= state.offset == value.offset;
            state.offset = value.offset;
        }
        if (!is_changed || !are_offsets_equal)
            return {};

        result.operands = std::move(operands);
        result.operations = std::move(translator.function.operations);
        result.loop = loop;
        return result;
    }

    struct Value
    {
        size_t number = 0;
        /// Whether it depends on the arguments of the lambda function, so it has the additional dimensions.
        bool is_mapped = false;
        /// If it is set, the value is this state of the loop with the value `appended` after it.
        std::optional<size_t> grown_state = std::nullopt;
        size_t appended = 0;
        /// For numbers of `UInt32`: what has to be added to the value of the graph, modulo 2^32.
        UInt32 offset = 0;
        /// The dimensions in the graph, with the additional ones. None for a number.
        Sizes sizes = {};
        /// Whether all elements are 0 or 1.
        bool is_mask = false;
        /// If the query computes with integers, the largest possible one.
        std::optional<UInt64> max_integer = std::nullopt;
    };
    using Values = VectorWithMemoryTracking<Value>;

    struct Constant
    {
        ColumnPtr column;
        DataTypePtr type;
    };

    struct Scope;

    struct Lambda
    {
        const LambdaCapture & capture;
        const ActionsDAG & body;
        /// Either nodes, or constants if the function without other captured values has become a constant.
        NodeRawConstPtrs captured_nodes;
        ColumnsWithTypeAndName captured_constants;
        /// The expression with the captured nodes, or nullptr if they are outside of the translated function.
        Scope * scope;
    };

    struct Scope
    {
        UnorderedMapWithMemoryTracking<String, Value> inputs;
        /// A lambda function that does not depend on the arguments of the outer one is captured by it.
        UnorderedMapWithMemoryTracking<String, Lambda> lambdas;
        /// Captured constants of all types, for example, the subscripts of `einsum`.
        UnorderedMapWithMemoryTracking<String, Constant> constants;
        UnorderedMapWithMemoryTracking<const Node *, Value> values;
        /// The name of the accumulator if it is the lambda function of the loop.
        String accumulator = {};
        /// The other arguments of this function, for which the elements of the arrays with these numbers are passed.
        UnorderedMapWithMemoryTracking<String, size_t> elements = {};
        /// Like `inputs` and `values`, for integers.
        UnorderedMapWithMemoryTracking<String, Value> input_numbers = {};
        UnorderedMapWithMemoryTracking<const Node *, Value> numbers = {};
        /// The captured conditions, see `translateCondition`.
        UnorderedMapWithMemoryTracking<String, size_t> conditions = {};
    };

    explicit LambdaTranslator(TypeIndex element_type_, const GetShape * get_shape_ = nullptr) : element_type(element_type_), get_shape(get_shape_) { }

    static std::optional<Lambda> tryGetLambda(const IColumn & constant)
    {
        const auto * column_const = typeid_cast<const ColumnConst *>(&constant);
        const auto * column = typeid_cast<const ColumnFunction *>(column_const ? &column_const->getDataColumn() : &constant);
        const auto * function = column ? typeid_cast<const FunctionExpression *>(column->getFunction().get()) : nullptr;
        if (!function)
            return {};
        return Lambda{function->getCapture(), function->getActionsDAGForSemanticAnalysis(), {}, column->getCapturedColumns(), nullptr};
    }

    static std::optional<Lambda> tryGetLambda(const Node * node, Scope * scope)
    {
        node = node->getWithoutAlias();
        if (node->column)
            return tryGetLambda(*node->column);
        if (node->type == ActionsDAG::ActionType::INPUT && scope)
        {
            const auto it = scope->lambdas.find(node->result_name);
            if (it != scope->lambdas.end())
                return it->second;
            return {};
        }

        const auto * function = typeid_cast<const FunctionCapture *>(node->function_base.get());
        if (!function)
            return {};
        return Lambda{function->getCapture(), function->getActionsDAGForSemanticAnalysis(), node->children, {}, scope};
    }

    /// Other captured values, for example, the name of the type in a cast, are not operands.
    void addCapturedOperands(const Lambda & lambda)
    {
        checkStackSize();

        for (const auto * captured : lambda.captured_nodes)
        {
            std::optional<Sizes> sizes;
            if (get_shape)
            {
                if (const auto shape = (*get_shape)(captured);
                    shape && (shape->sizes.empty() || shape->element_type == element_type || shape->element_type == any_element_type
                              || isConvertedElementType(shape->element_type)))
                    sizes = shape->sizes;
            }
            else if (isSupportedType(captured->result_type) || (isInt8Tensor(captured->result_type) && captured->column))
                sizes = getSizes(captured->result_type);
            if (sizes)
            {
                if (captured_operands.emplace(captured, Value{.number = function.operands.size(), .is_mapped = false, .sizes = *sizes}).second)
                {
                    if (get_shape && sizes->empty() && !isExactType((*get_shape)(captured)->element_type))
                        inexact_operands.insert(function.operands.size());
                    function.operands.push_back(captured);
                }
            }
            else if (const auto captured_lambda = tryGetLambda(captured, nullptr))
                addCapturedOperands(*captured_lambda);
        }
    }

    /// Call it after all operands are added, because the operations have the numbers after them. The elements that are integers become
    /// numbers of the type that the graph computes with.
    void convertOperands()
    {
        if (isConvertedElementType(element_type))
            return;
        const size_t num_operands = function.operands.size();
        for (size_t i = 0; i < num_operands; ++i)
        {
            const auto shape = (*get_shape)(function.operands[i]);
            if (shape && !shape->sizes.empty() && isConvertedElementType(shape->element_type))
                converted_operands.emplace(i, addOperation(makeConversion(i, element_type), /*is_mapped=*/ false).number);
        }
        for (auto & [_, value] : captured_operands)
            value = getConverted(value);
    }

    Value getConverted(Value value) const
    {
        if (const auto it = converted_operands.find(value.number); it != converted_operands.end())
            value.number = it->second;
        return value;
    }

    bool isSupportedType(const DataTypePtr & type) const
    {
        if (isTensorType(type) || (loop && tryGetTensorShape(type)))
            return getElementType(type) == element_type;
        return isNativeNumber(type);
    }

    /// The same for a value that the graph computes. Its elements have the type `element_type` there, although functions of `Array` widen
    /// them to `Float64`, and its sizes are known from those of the operands, although an `Array` does not tell them.
    bool isIntermediateType(const DataTypePtr & type) const
    {
        if (!loop && isArrayOfUInt(type))
            return true;
        const auto shape = tryGetTensorShape(type);
        if (!shape)
            return isNativeNumber(type);
        return shape->element_type == element_type || shape->element_type == TypeIndex::Float64
            || (!loop && isConvertedElementType(shape->element_type));
    }

    /// A value of a type that the graph can compute, or an array of other numbers that is constant or follows from a shape.
    bool isTranslatable(const Node * node, const Scope & scope) const
    {
        node = node->getWithoutAlias();
        return isIntermediateType(node->result_type)
            || (!loop && isArrayOfNumbers(node->result_type) && (isFunction(node, "arrayEnumerate") || tryGetConstant(node, &scope)));
    }

    /// A constant matrix, which multiplies `Float32`.
    bool isInt8Tensor(const DataTypePtr & type) const
    {
        return loop && element_type == TypeIndex::Float32 && getElementType(type) == TypeIndex::Int8 && getRank(type) != 0 && !hasUnknownSizes(type);
    }

    static std::optional<Constant> tryGetConstant(const Node * node, const Scope * scope)
    {
        node = node->getWithoutAlias();
        if (node->column)
            return Constant{node->column, node->result_type};
        if (node->type == ActionsDAG::ActionType::INPUT && scope)
            if (const auto it = scope->constants.find(node->result_name); it != scope->constants.end())
                return it->second;
        return {};
    }

    /// The value is in the first row. A constant without rows, as in a header, still has its value.
    static ColumnPtr getConstantData(const ColumnPtr & column)
    {
        const auto * column_const = typeid_cast<const ColumnConst *>(column.get());
        return column_const ? column_const->getDataColumnPtr() : column;
    }

    std::optional<Value> addConstant(const ColumnPtr & column, const DataTypePtr & type)
    {
        const ColumnPtr data = getConstantData(column);
        return data->empty() ? std::nullopt : addConstant(data, 0, type);
    }

    /// The steps of a loop use the same constants.
    std::optional<Value> addConstant(const ColumnPtr & column, size_t index, const DataTypePtr & type)
    {
        const auto key = std::make_pair(column.get(), index);
        if (const auto it = constant_values.find(key); it != constant_values.end())
            return it->second;
        const auto value = addConstantImpl(column, index, type);
        if (value)
            constant_values.emplace(key, *value);
        return value;
    }

    std::optional<Value> addConstantImpl(const ColumnPtr & column, size_t index, const DataTypePtr & type)
    {
        const bool is_int8 = isInt8Tensor(type);
        if (!loop && (isArrayOfNumbers(type) || (isTensorInputType(type) && !isTensorType(type))))
        {
            const ColumnPtr array = column->cut(index, 1);
            const auto sizes = tryGetSizesOfConstant(*array);
            if (!sizes)
                return {};
            const auto tensor_type = makeTensorType({.element_type = element_type, .sizes = *sizes});
            return isTensorType(tensor_type) ? addConstantImpl(castColumn({array, type, ""}, tensor_type), 0, tensor_type) : std::nullopt;
        }
        if (!is_int8 && (!isSupportedType(type) || hasUnknownSizes(type)))
            return {};
        if (is_int8 || isTensorType(type))
        {
            const auto shape = tryGetTensorShape(type);
            TensorOperation operation;
            operation.constant = TensorConstant{
                .column = column, .index = index, .layout = std::make_shared<const TensorLayout>(shape->element_type, shape->sizes)};
            auto value = addOperation(std::move(operation), /*is_mapped=*/ false);
            value.sizes = shape->sizes;
            return value;
        }
        const Float64 number = column->getFloat64(index);
        /// The format of graphs has no such numbers.
        if (!std::isfinite(number) || (element_type == TypeIndex::Float32 && !std::isfinite(static_cast<Float32>(number))))
            return {};
        return addOperation({.name = "scalar", .einsum = nullptr, .operands = {}, .number = number}, /*is_mapped=*/ false);
    }

    Value addOperation(TensorOperation operation, bool is_mapped)
    {
        const size_t number = function.operands.size() + function.operations.size();
        /// In a loop, the same expression is often in several lambda functions, or in several elements of the accumulator.
        if (loop && !operation.constant && !operation.state)
        {
            const auto [it, inserted] = numbers_of_operations.emplace(getTensorOperationKey(operation), number);
            if (!inserted)
                return {.number = it->second, .is_mapped = is_mapped};
        }
        function.operations.push_back(std::move(operation));
        return {.number = number, .is_mapped = is_mapped};
    }

    /// The arrays are constant, so that the number of steps is known.
    /// `scope` is the one of `node`, or nullptr if it is not in another translated function.
    std::optional<Value> translateFold(const Node & node, const Lambda & lambda, Value accumulator, const Scope * scope)
    {
        struct Array
        {
            ColumnPtr elements;
            DataTypePtr type;
        };
        VectorWithMemoryTracking<Array> arrays;
        std::optional<size_t> num_steps;
        for (size_t i = 1; i + 1 < node.children.size(); ++i)
        {
            const auto constant = tryGetConstant(node.children[i], scope);
            if (!constant)
                return {};
            const ColumnPtr data = getConstantData(constant->column);
            const IColumn & column = *data;
            if (column.empty())
                return {};

            size_t size = 0;
            if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(&column))
            {
                size = assert_cast<const DataTypeFixedArray &>(*constant->type).getArraySize();
                arrays.push_back({fixed_array->getDataPtr(), assert_cast<const DataTypeFixedArray &>(*constant->type).getNestedType()});
            }
            else if (const auto * array = typeid_cast<const ColumnArray *>(&column))
            {
                size = array->getOffsets()[0];
                arrays.push_back({array->getDataPtr(), assert_cast<const DataTypeArray &>(*constant->type).getNestedType()});
            }
            else
                return {};
            /// Different sizes are an error, which the function reports.
            if (num_steps && *num_steps != size)
                return {};
            num_steps = size;
        }

        for (size_t step = 0; step < num_steps.value_or(0); ++step)
        {
            Values arguments{accumulator};
            for (const auto & array : arrays)
            {
                const auto element = addConstant(array.elements, step, array.type);
                if (!element)
                    return {};
                arguments.push_back(*element);
            }
            const auto result = translateLambda(lambda, arguments, /*is_map=*/ false);
            if (!result || function.operations.size() > max_operations_of_fold)
                return {};
            accumulator = *result;
        }
        return accumulator;
    }

    /// Without the arguments of the lambda function.
    Scope makeScope(const Lambda & lambda)
    {
        Scope scope;
        const auto & captured_names = lambda.capture.captured_names;
        for (size_t i = 0; i < lambda.captured_constants.size(); ++i)
        {
            const auto & constant = lambda.captured_constants[i];
            if (auto captured_lambda = tryGetLambda(*constant.column))
                scope.lambdas.emplace(captured_names.at(i), std::move(*captured_lambda));
            else
            {
                scope.constants.emplace(captured_names.at(i), Constant{constant.column, constant.type});
                if (const auto value = addConstant(constant.column, constant.type))
                    scope.inputs.emplace(captured_names.at(i), *value);
            }
        }
        for (size_t i = 0; i < lambda.captured_nodes.size(); ++i)
        {
            const auto * captured = lambda.captured_nodes[i];
            if (const auto * input = captured->getWithoutAlias(); lambda.scope && input->type == ActionsDAG::ActionType::INPUT)
            {
                if (!lambda.scope->accumulator.empty() && input->result_name == lambda.scope->accumulator)
                {
                    scope.accumulator = captured_names.at(i);
                    continue;
                }
                if (const auto it = lambda.scope->elements.find(input->result_name); it != lambda.scope->elements.end())
                {
                    scope.elements.emplace(captured_names.at(i), it->second);
                    continue;
                }
            }
            if (loop && lambda.scope && WhichDataType(captured->result_type).isUInt8())
            {
                if (const auto condition = translateCondition(*captured->getWithoutAlias(), *lambda.scope))
                {
                    scope.conditions.emplace(captured_names.at(i), *condition);
                    continue;
                }
            }
            if (auto constant = tryGetConstant(captured, lambda.scope))
                scope.constants.emplace(captured_names.at(i), std::move(*constant));
            if (!lambda.scope)
            {
                if (const auto it = captured_operands.find(captured); it != captured_operands.end())
                {
                    scope.inputs.emplace(captured_names.at(i), it->second);
                    continue;
                }
            }
            if (!isIntermediateType(captured->result_type) && !isInt8Tensor(captured->result_type))
            {
                if (lambda.scope && isTranslatable(captured, *lambda.scope))
                {
                    if (const auto value = translate(captured, *lambda.scope))
                        scope.inputs.emplace(captured_names.at(i), *value);
                    continue;
                }
                if ((isNumbers(captured->result_type) || (loop && isArrayOfUInt32(captured->result_type))) && lambda.scope)
                {
                    if (const auto value = translateNumbers(captured, *lambda.scope))
                        scope.input_numbers.emplace(captured_names.at(i), *value);
                    continue;
                }
                if (auto captured_lambda = tryGetLambda(captured, lambda.scope))
                    scope.lambdas.emplace(captured_names.at(i), std::move(*captured_lambda));
                continue;
            }
            if (!lambda.scope)
                continue;
            const auto value = translate(captured, *lambda.scope);
            /// The dimensions of a value that depends on the arguments of the outer function would not be aligned.
            if (value && !value->is_mapped)
                scope.inputs.emplace(captured_names.at(i), *value);
        }
        return scope;
    }

    static const Node * tryGetResult(const Lambda & lambda)
    {
        for (const auto * output : lambda.body.getOutputs())
            if (output->result_name == lambda.capture.return_name)
                return output->getWithoutAlias();
        return nullptr;
    }

    std::optional<Value> translateLambda(const Lambda & lambda, const Values & arguments, bool is_map)
    {
        Scope scope = makeScope(lambda);
        size_t number = 0;
        for (const auto & argument : lambda.capture.lambda_arguments)
            scope.inputs.insert_or_assign(argument.name, arguments.at(number++));

        const auto * output = tryGetResult(lambda);
        auto result = output ? translate(output, scope) : std::nullopt;
        /// If the result of `arrayMap` does not depend on the arguments, it has to be repeated, which is not supported.
        if (!result || result->is_mapped != is_map || result->grown_state)
            return {};
        const TypeIndex type = getElementType(output->result_type);
        if (type == element_type || type == TypeIndex::Float64)
            return result;
        if (loop)
            return {};
        if (type == TypeIndex::UInt8)
            result->max_integer = result->is_mask ? 1 : std::numeric_limits<UInt8>::max();
        else if (isCount(*output))
        {
            result->max_integer = 1;
            for (const auto & argument : arguments)
                result->max_integer = std::max(*result->max_integer, getNumberOfElements(argument.sizes));
        }
        else if (!isExactType(type))
            return {};
        else if (type != TypeIndex::Float32)
            result->max_integer = getMaxAbsoluteValue(type);
        return result;
    }

    static UInt64 getNumberOfElements(const Sizes & sizes)
    {
        UInt64 result = 1;
        for (UInt64 size : sizes)
            result = size == TensorShape::UNKNOWN_SIZE ? size : common::mulIgnoreOverflow(result, size);
        return result;
    }

public:
    /// Whether a graph adds `size` integers without rounding.
    static bool isExactSum(UInt64 max_integer_, UInt64 size, TypeIndex element_type_)
    {
        const UInt64 limit = 1ULL << (element_type_ == TypeIndex::Float32 ? std::numeric_limits<Float32>::digits : std::numeric_limits<Float64>::digits);
        return size != 0 && max_integer_ <= limit / size;
    }

    /// The same for an array of this type.
    static bool isExactSumOf(const DataTypePtr & type, UInt64 size, TypeIndex element_type_)
    {
        const auto [rank, element] = getRankAndElement(type);
        if (rank == 0 || !isNativeInteger(element->getPtr()))
            return true;
        return isConvertedElementType(element->getTypeId()) && isExactSum(std::numeric_limits<UInt8>::max(), size, element_type_);
    }

private:
    /// A function whose result is an integer that is not greater than the number of elements, so the graph has it without rounding.
    static bool isCount(const Node & node)
    {
        static const UnorderedSetWithMemoryTracking<std::string_view> functions{
            "arrayCount", "arrayFirstIndex", "arrayLastIndex", "arrayMaxIndex", "arrayMinIndex", "countEqual", "indexOf", "length"};
        return node.type == ActionsDAG::ActionType::FUNCTION && !node.column && functions.contains(node.function_base->getName());
    }

    /// Of the integers of at most 32 bits.
    static UInt64 getMaxAbsoluteValue(TypeIndex type)
    {
        switch (type)
        {
            case TypeIndex::UInt8: return std::numeric_limits<UInt8>::max();
            case TypeIndex::Int8: return 1ULL << 7;
            case TypeIndex::UInt16: return std::numeric_limits<UInt16>::max();
            case TypeIndex::Int16: return 1ULL << 15;
            case TypeIndex::UInt32: return std::numeric_limits<UInt32>::max();
            case TypeIndex::Int32: return 1ULL << 31;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of an integer in a graph of tensors: {}", type);
        }
    }

    /// Arithmetic with integers whose result has a larger type, so that it does not overflow, and is not rounded in the graph.
    bool isExactArithmetic(const Node & node) const
    {
        const String & name = node.function_base->getName();
        if (loop || (name != "plus" && name != "minus" && name != "multiply" && name != "negate"))
            return false;
        const auto & type = node.result_type;
        return isNativeInteger(type) && isExactType(type->getTypeId()) && std::ranges::all_of(node.children, [&](const auto * child)
            { return isNativeInteger(child->result_type) && child->result_type->getSizeOfValueInMemory() < type->getSizeOfValueInMemory(); });
    }

    /// Whether the type of the elements in the graph has all numbers of the type.
    bool isExactType(TypeIndex type) const
    {
        switch (type)
        {
            case TypeIndex::UInt8:
            case TypeIndex::Int8:
            case TypeIndex::UInt16:
            case TypeIndex::Int16:
                return true;
            case TypeIndex::UInt32:
            case TypeIndex::Int32:
            case TypeIndex::Float32:
                return type == element_type || element_type == TypeIndex::Float64;
            default:
                return type == element_type;
        }
    }

    /// The number as an element of the graph. Null if there is no such element.
    std::optional<Float64> tryGetExactNumber(Float64 number) const
    {
        /// Larger integers can already have been rounded.
        static constexpr Float64 max_exact_integer = 1ULL << 53;
        if (!std::isfinite(number) || std::abs(number) >= max_exact_integer)
            return {};
        if (element_type == TypeIndex::Float32 && static_cast<Float64>(static_cast<Float32>(number)) != number)
            return {};
        return number;
    }

    /// The closest element of the graph that is not less, or not greater, than the number.
    Float64 roundNumber(Float64 number, bool up) const
    {
        if (element_type != TypeIndex::Float32)
            return number;
        const Float32 rounded = static_cast<Float32>(number);
        if (static_cast<Float64>(rounded) == number || (static_cast<Float64>(rounded) > number) == up)
            return static_cast<Float64>(rounded);
        static constexpr Float32 infinity = std::numeric_limits<Float32>::infinity();
        return static_cast<Float64>(std::nextafter(rounded, up ? infinity : -infinity));
    }

    /// Whether a comparison with the value gives the same result in the graph as in the query. Not if it is rounded to the type of the
    /// elements, for example, `has(array, 0.1)` for `Float32`. The values that functions of the graph compute are rounded in any case.
    bool isExact(const Node * node, const Value & value, const Scope & scope) const
    {
        const auto constant = tryGetConstant(node, &scope);
        if (!constant)
            return !inexact_operands.contains(value.number);
        ColumnPtr data = getConstantData(constant->column);
        if (data->empty())
            return false;
        data = data->cut(0, 1);
        while (true)
        {
            if (const auto * array = typeid_cast<const ColumnArray *>(data.get()))
                data = array->getDataPtr();
            else if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(data.get()))
                data = fixed_array->getDataPtr();
            else
                break;
        }
        for (size_t i = 0; i < data->size(); ++i)
            if (!tryGetExactNumber(data->getFloat64(i)))
                return false;
        return true;
    }

    /// `arrayMap((name, ...) -> expression, [value], ...)[1]` gives names to values.
    /// Unlike an alias, a name does not repeat the expression of the value everywhere it is used.
    struct NamedValues
    {
        Lambda lambda;
        Scope scope;
        const Node * result;
    };

    std::unique_ptr<NamedValues> translateNamedValues(const Node & node, Scope & scope)
    {
        if (!loop || !isFunction(&node, "arrayElement") || tryGetInteger(node.children.at(1), scope) != 1)
            return nullptr;
        const auto * map = node.children.at(0)->getWithoutAlias();
        if (map->column || !isFunction(map, "arrayMap"))
            return nullptr;
        auto lambda = tryGetLambda(map->children.at(0), &scope);
        const auto * output = lambda ? tryGetResult(*lambda) : nullptr;
        if (!output)
            return nullptr;

        Scope result_scope = makeScope(*lambda);
        size_t argument_number = 0;
        for (const auto & argument : lambda->capture.lambda_arguments)
        {
            const auto * array = map->children.at(++argument_number)->getWithoutAlias();
            if (!isFunction(array, "array") || array->children.size() != 1)
                return nullptr;
            const auto * element = array->children[0];
            const bool has_numbers = isNumbers(element->result_type) || isArrayOfUInt32(element->result_type);
            const auto value = has_numbers ? translateNumbers(element, scope) : translate(element, scope);
            if (!value || value->is_mapped)
                return nullptr;
            (has_numbers ? result_scope.input_numbers : result_scope.inputs).insert_or_assign(argument.name, *value);
        }
        return std::make_unique<NamedValues>(std::move(*lambda), std::move(result_scope), output);
    }

    /// The next values of all states.
    std::optional<Values> translateStep(const Lambda & lambda)
    {
        Scope step_scope = makeScope(lambda);
        for (const auto & argument : lambda.capture.lambda_arguments)
            step_scope.inputs.erase(argument.name);
        step_scope.accumulator = lambda.capture.lambda_arguments.front().name;
        size_t argument_number = 0;
        for (const auto & argument : lambda.capture.lambda_arguments)
        {
            if (argument_number > 0 && WhichDataType(argument.type).isUInt32())
                step_scope.elements.emplace(argument.name, argument_number - 1);
            ++argument_number;
        }

        const auto is_accumulator = [&](const Node * node)
        {
            node = node->getWithoutAlias();
            return node->type == ActionsDAG::ActionType::INPUT && node->result_name == step_scope.accumulator;
        };

        const auto * output = tryGetResult(lambda);
        if (!output)
            return {};
        output = skipTupleCast(output);
        if (isFunction(output, "if") && is_accumulator(output->children.at(1)))
        {
            loop->until = translateCondition(*output->children.at(0)->getWithoutAlias(), step_scope);
            if (!loop->until)
                return {};
            output = skipTupleCast(output->children.at(2)->getWithoutAlias());
        }

        /// The scopes refer to each other.
        std::vector<std::unique_ptr<NamedValues>> named_values;
        while (isFunction(output, "arrayElement"))
        {
            auto next = translateNamedValues(*output, named_values.empty() ? step_scope : named_values.back()->scope);
            if (!next)
                return {};
            output = skipTupleCast(next->result);
            named_values.push_back(std::move(next));
        }
        Scope & scope = named_values.empty() ? step_scope : named_values.back()->scope;
        if (!isFunction(output, "tuple"))
            return {};

        Values result;
        for (size_t i = 0; i < loop->states.size(); ++i)
        {
            const auto * element = output->children.at(i);
            const auto & state = loop->states[i];
            const bool has_numbers = state.kind == TensorLoop::State::Kind::Number || isArrayOfUInt32(state.type);
            const auto value = has_numbers ? translateNumbers(element, scope) : translate(element, scope);
            if (!value || value->is_mapped)
                return {};
            /// Its operands have the same dimensions, but a tensor cannot get another shape.
            if (!has_numbers && !isSameShape(element->result_type, state.type))
                return {};
            result.push_back(*value);
        }
        return result;
    }

    static bool isFunction(const Node * node, std::string_view name)
    {
        return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == name;
    }

    static bool isCast(const Node * node) { return isFunction(node, "_CAST") || isFunction(node, "CAST"); }

    static bool isArrayOfUInt32(const DataTypePtr & type)
    {
        const auto * array = typeid_cast<const DataTypeArray *>(type.get());
        return array && WhichDataType(array->getNestedType()).isUInt32();
    }

    /// A cast to the type of the accumulator, for example, for the names of the elements. The elements are checked on their own.
    static const Node * skipTupleCast(const Node * node)
    {
        while (isCast(node) && typeid_cast<const DataTypeTuple *>(node->children.at(0)->result_type.get()))
            node = node->children.at(0)->getWithoutAlias();
        return node;
    }

    /// The sizes that are not known are equal to any size.
    static bool isSameShape(const DataTypePtr & lhs, const DataTypePtr & rhs, bool same_type = true)
    {
        const auto a = tryGetTensorShape(lhs);
        const auto b = tryGetTensorShape(rhs);
        return a && b && (!same_type || a->element_type == b->element_type)
            && std::ranges::equal(a->sizes, b->sizes, [](UInt64 x, UInt64 y)
               { return x == y || x == TensorShape::UNKNOWN_SIZE || y == TensorShape::UNKNOWN_SIZE; });
    }

    /// `state.1` or `state.name`
    std::optional<Value> tryGetState(const Node * node, const Scope & scope) const
    {
        node = node->getWithoutAlias();
        if (loop && node->type == ActionsDAG::ActionType::INPUT)
        {
            /// A lambda function captures the whole expression.
            for (const auto * inputs : {&scope.inputs, &scope.input_numbers})
                if (const auto it = inputs->find(node->result_name); it != inputs->end())
                    if (std::ranges::contains(loop->states, it->second.number, &TensorLoop::State::current))
                        return it->second;
            return {};
        }
        const auto index = loop ? tryGetTupleElement(*node) : std::nullopt;
        if (!index)
            return {};
        const auto * tuple = node->children[0]->getWithoutAlias();
        if (tuple->type != ActionsDAG::ActionType::INPUT || scope.accumulator.empty() || tuple->result_name != scope.accumulator)
            return {};
        const auto & state = loop->states.at(*index);
        return Value{.number = state.current, .is_mapped = false, .offset = state.offset};
    }

    /// `UInt32` that depends on the states, or an array to which such numbers are appended.
    std::optional<Value> translateNumbers(const Node * node, Scope & scope)
    {
        checkStackSize();
        node = node->getWithoutAlias();
        if (const auto it = scope.numbers.find(node); it != scope.numbers.end())
            return it->second;
        const auto value = translateNumbersImpl(node, scope);
        if (value)
            scope.numbers.emplace(node, *value);
        return value;
    }

    std::optional<Value> translateNumbersImpl(const Node * node, Scope & scope)
    {
        if (auto state = tryGetState(node, scope))
            return state;
        if (node->type == ActionsDAG::ActionType::INPUT)
        {
            if (const auto it = scope.input_numbers.find(node->result_name); it != scope.input_numbers.end())
                return it->second;
            const auto it = scope.elements.find(node->result_name);
            if (it == scope.elements.end())
                return {};
            loop->used_arrays.insert(it->second);
            return addExpression(fmt::format("(reshape x{} 1)", it->second), {});
        }
        if (node->type != ActionsDAG::ActionType::FUNCTION || node->column)
            return {};
        const String & name = node->function_base->getName();
        if (name == "arrayElement")
        {
            const auto named = translateNamedValues(*node, scope);
            return named ? translateNumbers(named->result, named->scope) : std::nullopt;
        }

        if (isCast(node) || name == "toUInt32" || name == "toUInt64" || name == "toInt64")
        {
            const WhichDataType type(node->result_type);
            if (type.isUInt32() || type.isUInt64() || type.isInt64() || isArrayOfUInt32(node->result_type) || isTensorOfUInt32(node->result_type))
                return translateNumbers(node->children.at(0), scope);
            return {};
        }
        if (name == "if")
            return translateIf(*node, scope);
        if (name == "arrayTopK")
            return translateTopK(*node, scope);
        if (name == "arrayConcat" || name == "arrayPushBack")
            return translateAppend(*node, scope, /*has_numbers=*/ true);
        if (name == "plus" || name == "minus")
        {
            const auto number = translateNumbers(node->children.at(0), scope);
            const auto addend = tryGetInteger(node->children.at(1), scope);
            if (!number || !addend || !isInteger(node->children.at(0)->result_type))
                return {};
            auto result = *number;
            result.offset += static_cast<UInt32>(name == "plus" ? *addend : -*addend);
            return result;
        }
        /// The same for the first smallest element.
        if (name == "arrayMaxIndex" || name == "arrayMinIndex")
        {
            const auto * array = node->children.at(0);
            if (node->children.size() != 1 || getRank(array->result_type) != 1 || !isSupportedType(array->result_type))
                return {};
            auto value = translate(array, scope);
            if (!value || value->is_mapped || value->grown_state)
                return {};
            if (name == "arrayMinIndex")
                value = addElementwise("neg", {*value});
            auto result = addExpression("(top_k_indices $0 1)", {value->number});
            result.offset = 1;
            return result;
        }
        /// The position of the first largest element, from 1.
        if (name == "indexOf")
        {
            const auto * array = node->children.at(0)->getWithoutAlias();
            const auto * largest = node->children.at(1)->getWithoutAlias();
            if (!isTensorType(array->result_type) || getRank(array->result_type) != 1 || getElementType(array->result_type) != element_type
                || !isFunction(largest, "arrayMax") || largest->children.size() != 1 || largest->children[0]->getWithoutAlias() != array)
                return {};
            const auto value = translate(array, scope);
            if (!value || value->is_mapped)
                return {};
            auto result = addExpression("(top_k_indices $0 1)", {value->number});
            result.offset = 1;
            return result;
        }
        return {};
    }

    /// `UInt32`, or a `FixedArray` of it.
    static bool isTensorOfUInt32(const DataTypePtr & type)
    {
        const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(type.get());
        return fixed_array && WhichDataType(fixed_array->getNestedType()).isUInt32();
    }

    bool isNumbers(const DataTypePtr & type) const { return loop && (WhichDataType(type).isUInt32() || isTensorOfUInt32(type)); }

    /// `if(condition, number, number)`, see `translateCondition`.
    std::optional<Value> translateIf(const Node & node, Scope & scope)
    {
        const auto condition = translateCondition(*node.children.at(0)->getWithoutAlias(), scope);
        if (!condition || !WhichDataType(node.result_type).isUInt32())
            return {};

        std::optional<UInt32> offset;
        std::array<std::optional<Value>, 2> branches;
        for (size_t i = 0; i < 2; ++i)
        {
            if (tryGetInteger(node.children.at(i + 1), scope))
                continue;
            branches[i] = translateNumbers(node.children.at(i + 1), scope);
            if (!branches[i] || branches[i]->grown_state || (offset && *offset != branches[i]->offset))
                return {};
            offset = branches[i]->offset;
        }
        for (size_t i = 0; i < 2; ++i)
        {
            if (branches[i])
                continue;
            TensorOperation operation;
            operation.indices.push_back(static_cast<UInt32>(*tryGetInteger(node.children.at(i + 1), scope)) - offset.value_or(0));
            branches[i] = addOperation(std::move(operation), /*is_mapped=*/ false);
        }
        /// The condition is 0 or 1.
        auto result = addExpression(
            "(gather (concat (reshape $1 1) (reshape $0 1) 0) (reshape $2 1) 0)", {branches[0]->number, branches[1]->number, *condition});
        result.offset = offset.value_or(0);
        return result;
    }

    /// `arrayTopK((position, x) -> x, k, range(1, n + 1), tensor)`: the positions of the largest elements, from 1.
    std::optional<Value> translateTopK(const Node & node, Scope & scope)
    {
        if (node.children.size() != 4)
            return {};
        const auto * tensor = node.children[3]->getWithoutAlias();
        const auto lambda = tryGetLambda(node.children[0], &scope);
        const auto size = tryGetInteger(node.children[1], scope);
        const auto positions = tryGetConstant(node.children[2], &scope);
        if (!lambda || !size || !positions || !isTensorType(tensor->result_type) || getRank(tensor->result_type) != 1 || !isSupportedType(tensor->result_type))
            return {};
        const size_t num_elements = tryGetTensorLayout(tensor->result_type)->num_elements;
        if (*size <= 0 || static_cast<size_t>(*size) > num_elements)
            return {};

        const auto * key = tryGetResult(*lambda);
        if (!key || key->type != ActionsDAG::ActionType::INPUT || lambda->capture.lambda_arguments.size() != 2
            || key->result_name != lambda->capture.lambda_arguments.back().name)
            return {};

        const auto * type = typeid_cast<const DataTypeArray *>(positions->type.get());
        const ColumnPtr data = type ? getConstantData(positions->column) : nullptr;
        const auto * array = data && !data->empty() ? typeid_cast<const ColumnArray *>(data.get()) : nullptr;
        if (!array || !WhichDataType(type->getNestedType()).isNativeUInt() || array->getOffsets()[0] != num_elements)
            return {};
        for (size_t i = 0; i < num_elements; ++i)
            if (array->getData().getUInt(i) != i + 1)
                return {};

        const auto value = translate(tensor, scope);
        if (!value || value->is_mapped)
            return {};
        auto result = addExpression(fmt::format("(top_k_indices $0 {})", *size), {value->number});
        result.offset = 1;
        return result;
    }

    /// `arrayMap(i -> tensor[i], numbers)`: the rows with these positions.
    std::optional<Value> translateSelection(const Node & node, Scope & scope)
    {
        const auto shape = tryGetTensorShape(node.result_type);
        const auto lambda = shape && !shape->hasUnknownSizes() ? tryGetLambda(node.children.at(0), &scope) : std::nullopt;
        const auto * body = lambda ? tryGetResult(*lambda) : nullptr;
        if (!body || !isFunction(body, "arrayElement"))
            return {};
        const auto * index = body->children.at(1)->getWithoutAlias();
        if (index->type != ActionsDAG::ActionType::INPUT || index->result_name != lambda->capture.lambda_arguments.front().name)
            return {};
        const auto & type = body->children.at(0)->result_type;
        if ((!isTensorType(type) || !isSupportedType(type)) && !isInt8Tensor(type))
            return {};

        const auto numbers = translateNumbers(node.children.at(1), scope);
        if (!numbers || numbers->offset != 1)
            return {};
        Scope lambda_scope = makeScope(*lambda);
        const auto tensor = translate(body->children.at(0), lambda_scope);
        if (!tensor || tensor->is_mapped)
            return {};
        return addExpression("(gather $0 $1 0)", {tensor->number, numbers->number});
    }

    static std::optional<Int64> tryGetInteger(const Node * node, const Scope & scope)
    {
        const auto constant = tryGetConstant(node, &scope);
        if (!constant || !isInteger(constant->type) || !isNativeNumber(constant->type))
            return {};
        const ColumnPtr data = getConstantData(constant->column);
        if (data->empty())
            return {};
        const Int64 value = WhichDataType(constant->type).isNativeInt() ? data->getInt(0) : static_cast<Int64>(data->getUInt(0));
        /// Larger numbers would not be equal modulo 2^32.
        if (value < 0 ? value < -static_cast<Int64>(max_integer) : value > static_cast<Int64>(max_integer))
            return {};
        return value;
    }

    /// A constant positive integer or array of them. Empty for other values.
    static Sizes tryGetSizes(const Node * node, const Scope & scope)
    {
        const auto constant = tryGetConstant(node, &scope);
        const auto * array_type = constant ? typeid_cast<const DataTypeArray *>(constant->type.get()) : nullptr;
        if (!array_type)
        {
            const auto number = tryGetInteger(node, scope);
            return number && *number > 0 ? Sizes{static_cast<UInt64>(*number)} : Sizes{};
        }
        const ColumnPtr data = getConstantData(constant->column);
        const auto * array = typeid_cast<const ColumnArray *>(data.get());
        if (!array || array->empty() || !isNativeInteger(array_type->getNestedType()))
            return {};
        Sizes result;
        for (size_t i = 0; i < array->getOffsets()[0]; ++i)
        {
            const Int64 number = array->getData().getInt(i);
            if (number <= 0 || number > max_integer)
                return {};
            result.push_back(number);
        }
        return result;
    }

    /// `has(array, number)`, `number IN (...)` or `number = constant`. The result is not zero if the condition is true.
    std::optional<size_t> translateCondition(const Node & node, Scope & scope)
    {
        if (node.type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = scope.conditions.find(node.result_name);
            return it == scope.conditions.end() ? std::nullopt : std::optional(it->second);
        }

        VectorWithMemoryTracking<UInt64> numbers;
        const Node * number_node = nullptr;
        if (isFunction(&node, "has"))
        {
            const auto constant = tryGetConstant(node.children.at(0), &scope);
            const auto * type = constant ? typeid_cast<const DataTypeArray *>(constant->type.get()) : nullptr;
            const ColumnPtr data = type ? getConstantData(constant->column) : nullptr;
            const auto * array = data && !data->empty() ? typeid_cast<const ColumnArray *>(data.get()) : nullptr;
            if (!array || !WhichDataType(type->getNestedType()).isNativeUInt())
                return {};
            for (size_t i = 0; i < array->getOffsets()[0]; ++i)
                numbers.push_back(array->getData().getUInt(i));
            number_node = node.children.at(1);
        }
        else if (isFunction(&node, "in"))
        {
            const auto constant = tryGetConstant(node.children.at(1), &scope);
            const auto * set = constant ? typeid_cast<const ColumnSet *>(getConstantData(constant->column).get()) : nullptr;
            const auto * elements = set ? typeid_cast<const FutureSetFromTuple *>(set->getData().get()) : nullptr;
            if (!elements)
                return {};
            /// They have the type of the number.
            const Columns columns = elements->getKeyColumns();
            if (columns.size() != 1 || !typeid_cast<const ColumnUInt32 *>(columns[0].get()))
                return {};
            for (size_t i = 0; i < columns[0]->size(); ++i)
                numbers.push_back(columns[0]->getUInt(i));
            number_node = node.children.at(0);
        }
        else if (isFunction(&node, "equals"))
        {
            for (size_t i = 0; i < 2 && !number_node; ++i)
            {
                const auto constant = tryGetInteger(node.children.at(i), scope);
                if (!constant || *constant < 0)
                    continue;
                numbers.push_back(*constant);
                number_node = node.children.at(1 - i);
            }
        }
        if (!number_node)
            return {};

        const auto number = translateNumbers(number_node, scope);
        if (!number || number->grown_state || !WhichDataType(number_node->result_type).isUInt32())
            return {};
        TensorOperation operation;
        for (UInt64 value : numbers)
            if (value <= std::numeric_limits<UInt32>::max())
                operation.indices.push_back(static_cast<UInt32>(value) - number->offset);
        if (operation.indices.empty())
            return {};
        const auto set = addOperation(std::move(operation), /*is_mapped=*/ false);
        return addExpression("(contains $0 (reshape $1 1))", {set.number, number->number}).number;
    }

    Value addExpression(String expression, VectorWithMemoryTracking<size_t> operands)
    {
        TensorOperation operation;
        operation.expression = std::move(expression);
        operation.operands = std::move(operands);
        return addOperation(std::move(operation), /*is_mapped=*/ false);
    }

    /// `arrayConcat(state, tensor)`, `arrayConcat(state, [element])` or `arrayPushBack(state, element)`
    std::optional<Value> translateAppend(const Node & node, Scope & scope, bool has_numbers)
    {
        const auto state = node.children.size() == 2 ? tryGetState(node.children[0], scope) : std::nullopt;
        if (!state)
            return {};
        const size_t state_number
            = std::ranges::find(loop->states, state->number, &TensorLoop::State::current) - loop->states.begin();
        const auto & type = loop->states[state_number].type;
        if (loop->states[state_number].kind != TensorLoop::State::Kind::Array)
            return {};
        const auto & element_data_type = assert_cast<const DataTypeArray &>(*type).getNestedType();

        const auto * appended = node.children[1]->getWithoutAlias();
        const bool is_push = node.function_base->getName() == "arrayPushBack";
        const bool is_element = is_push || (isFunction(appended, "array") && appended->children.size() == 1);
        if (is_element && !is_push)
            appended = appended->children[0]->getWithoutAlias();
        const auto value = has_numbers ? (is_element ? translateNumbers(appended, scope) : std::nullopt)
            : isSupportedType(appended->result_type)     ? translate(appended, scope)
                                                         : std::nullopt;
        if (!value || value->is_mapped || value->grown_state)
            return {};

        Value rows = *value;
        if (has_numbers)
        {
            if (!isInteger(appended->result_type))
                return {};
            rows = addExpression("(reshape $0 1)", {value->number});
        }
        else if (is_element)
        {
            const auto & shape = isTensorType(element_data_type) ? tryGetTensorLayout(element_data_type)->shape : VectorWithMemoryTracking<UInt64>{};
            if (shape.empty() ? getRank(appended->result_type) != 0 : !isSameShape(appended->result_type, element_data_type))
                return {};
            rows = addExpression(
                fmt::format("(reshape $0 1 {})", fmt::join(shape, " ")), {value->number});
        }
        else
        {
            /// Every step appends the same number of elements.
            if (!isTensorType(appended->result_type) || !isSameShape(appended->result_type, type))
                return {};
            /// An operand could not be an output of the graph.
            const auto shape = tryGetTensorLayout(appended->result_type)->shape;
            rows = addExpression(
                fmt::format("(reshape $0 {})", fmt::join(shape, " ")), {value->number});
        }

        auto result = addExpression("(concat $0 $1 0)", {state->number, rows.number});
        result.grown_state = state_number;
        result.appended = rows.number;
        result.offset = value->offset;
        return result;
    }

    /// `tensor[number]`, where the number is `UInt32` that depends on the states, or `length(state) + 1`.
    std::optional<Value> translateRow(const Node & node, Scope & scope)
    {
        const auto & type = node.children.at(0)->result_type;
        const auto result_shape = tryGetTensorShape(node.result_type);
        if ((!isTensorType(type) || !isSupportedType(type)) && !isInt8Tensor(type))
            return {};
        /// A number is a tensor of the shape `[1]`.
        if (!result_shape && !isSupportedType(node.result_type))
            return {};
        const auto tensor = translate(node.children[0], scope);
        if (!tensor || tensor->is_mapped)
            return {};
        const String shape = result_shape ? fmt::format("{}", fmt::join(result_shape->sizes, " ")) : "1";

        /// The number of elements before the current step.
        const auto * index = node.children.at(1)->getWithoutAlias();
        Int64 begin = -1;
        while (isFunction(index, "plus") || isFunction(index, "minus"))
        {
            const auto addend = tryGetInteger(index->children.at(1), scope);
            if (!addend)
                return {};
            begin += isFunction(index, "plus") ? *addend : -*addend;
            index = index->children.at(0)->getWithoutAlias();
        }
        if (isFunction(index, "length"))
        {
            const auto state = tryGetState(index->children.at(0), scope);
            const bool is_array = state && std::ranges::any_of(loop->states, [&](const auto & other)
                { return other.current == state->number && other.kind == TensorLoop::State::Kind::Array; });
            if (!is_array || begin < 0)
                return {};
            return addExpression(
                fmt::format("(reshape (slice $0 0 (add (size $1 0) {}) 1) {})", begin, shape), {tensor->number, state->number});
        }

        const auto number = translateNumbers(node.children[1], scope);
        /// Positions are from 1 in the query, and from 0 in the graph.
        if (!number || number->grown_state || number->offset != 1)
            return {};
        return addExpression(fmt::format("(reshape (gather $0 (reshape $1 1) 0) {})", shape), {tensor->number, number->number});
    }

    std::optional<Value> translate(const Node * node, Scope & scope)
    {
        checkStackSize();

        node = node->getWithoutAlias();
        if (const auto it = scope.values.find(node); it != scope.values.end())
            return it->second;
        auto value = translateImpl(*node, scope);
        if (!value)
            return {};
        if (value->sizes.empty() && !value->is_mapped)
            value->sizes = getSizes(node->result_type);
        scope.values.emplace(node, *value);
        return value;
    }

    std::optional<Value> translateImpl(const Node & node, Scope & scope)
    {
        if (node.column)
            return addConstant(node.column, node.result_type);

        if (node.type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = scope.inputs.find(node.result_name);
            if (it == scope.inputs.end())
                return {};
            return it->second;
        }
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            return {};

        const String & name = node.function_base->getName();
        if (name == "arrayMap" && node.children.size() == 2 && isNumbers(node.children[1]->result_type))
            return translateSelection(node, scope);
        if (name == "arrayMap")
            return translateNestedArrayMap(node, scope);
        if (name == "arrayFold")
            return translateNestedArrayFold(node, scope);
        if (isReduction(name) || tryGetFilter(node))
            return translateReduction(node, scope);
        if (isSelectionByLambda(node))
            return translateSelectionByLambda(node, scope);
        if (name == "einsum")
            return translateProduct(node, scope);
        if (loop)
        {
            if (name == "tupleElement" || name == "getSubcolumn")
                return isSupportedType(node.result_type) ? tryGetState(&node, scope) : std::nullopt;
            if ((name == "arrayConcat" || name == "arrayPushBack") && isSupportedType(node.result_type))
                if (const auto value = translateAppend(node, scope, /*has_numbers=*/ false))
                    return value;
            if (name == "arrayElement")
            {
                if (const auto named = translateNamedValues(node, scope))
                {
                    const auto value = isSupportedType(named->result->result_type) ? translate(named->result, named->scope) : std::nullopt;
                    return value && !value->is_mapped ? value : std::nullopt;
                }
                if (const auto value = translateRow(node, scope))
                    return value;
            }
        }
        if (isTranslatedCall(node))
            return translateCall(node, scope);

        if (!loop && isConditional(name))
            return translateConditional(node, scope);

        /// All intermediate values have the type of the elements, so a cast to it does nothing.
        /// Arithmetic with integers that can overflow is not translated.
        const bool is_cast = name == "_CAST" || name == "CAST" || name == "toFloat32" || name == "toFloat64";
        const TypeIndex result_element_type = getElementType(node.result_type);
        const bool is_exact_arithmetic = isExactArithmetic(node);
        if (is_cast)
        {
            /// `Bool` has the same number, and is 1 for any other than 0.
            if (isBool(getRankAndElement(node.result_type).second->getPtr()))
                return {};
            if (result_element_type != element_type && !isExactCast(node))
                return {};
        }
        else if (result_element_type != element_type && result_element_type != TypeIndex::Float64 && !is_exact_arithmetic)
            return {};

        if (is_cast && isInt8Tensor(node.children.at(0)->result_type) && isSameShape(node.children[0]->result_type, node.result_type, /*same_type=*/ false))
        {
            const auto operand = translate(node.children[0], scope);
            return operand ? std::optional(addExpression("(dequantize $0)", {operand->number})) : std::nullopt;
        }

        const std::string_view operation_name = tryGetElementwiseTensorOperation(name);
        if (operation_name.empty() && !is_cast)
            return {};

        TensorOperation operation;
        operation.name = operation_name;
        Value result{.number = 0, .is_mapped = false};
        bool has_array = false;
        VectorWithMemoryTracking<Sizes> tensors;
        const size_t num_operands = is_cast ? 1 : node.children.size();
        for (size_t i = 0; i < num_operands; ++i)
        {
            const auto & type = node.children[i]->result_type;
            if (!isTranslatable(node.children[i], scope))
                return {};
            const auto operand = translate(node.children[i], scope);
            if (!operand || (operand->is_mapped && getRank(type) != getRank(node.result_type)))
                return {};
            if (is_cast)
            {
                /// It would check the sizes of the arrays.
                if (hasUnknownSizes(type) && !isSameShape(type, node.result_type) && !hasSizes(*operand, node.result_type))
                    return {};
                return operand;
            }
            if (getRank(type) != 0)
            {
                has_array |= hasUnknownSizes(type);
                tensors.push_back(operand->sizes);
            }
            operation.operands.push_back(operand->number);
            result.is_mapped |= operand->is_mapped;
            result.sizes = broadcastSizes(result.sizes, operand->sizes);
        }
        /// Tensor Engine would repeat a dimension of the size 1, while different sizes of an `Array` are an error in the query.
        if (has_array && tensors.size() > 1
            && (std::ranges::contains(tensors[0], TensorShape::UNKNOWN_SIZE)
                || std::ranges::any_of(tensors, [&](const auto & sizes) { return sizes != tensors[0]; })))
            return {};
        result.number = addOperation(std::move(operation), result.is_mapped).number;
        /// There is no -0 among integers.
        if (is_exact_arithmetic && (name == "multiply" || name == "negate"))
            result = addElementwise("add", {result, addScalar(0)});
        return result;
    }

    /// Of integers that all floating point types have to one of these types.
    bool isExactCast(const Node & node) const
    {
        const auto [rank, element] = getRankAndElement(node.children.at(0)->result_type);
        const auto [result_rank, result_element] = getRankAndElement(node.result_type);
        return !loop && rank == result_rank && isNativeInteger(element->getPtr()) && element->getSizeOfValueInMemory() <= sizeof(UInt16)
            && TensorLayout::isSupportedElementType(result_element->getTypeId());
    }

    static bool isComparison(std::string_view name)
    {
        return name == "equals" || name == "notEquals" || name == "less" || name == "greater" || name == "lessOrEquals"
            || name == "greaterOrEquals";
    }

    /// The functions of numbers that compare or choose.
    static bool isConditional(std::string_view name)
    {
        return isComparison(name) || name == "and" || name == "or" || name == "not" || name == "if" || name == "multiIf"
            || name == "greatest" || name == "least";
    }

    static Value asMask(Value value)
    {
        value.is_mask = true;
        return value;
    }

    Value addNegation(const Value & mask) { return asMask(addElementwise("sub", {addScalar(1), mask})); }

    /// 1 for the numbers that are not 0.
    Value addCondition(const Value & value)
    {
        return value.is_mask ? value : addNegation(asMask(addElementwise("equal", {value, addScalar(0)})));
    }

    /// The elements of `value` for which the mask is 1, and 0 instead of the others.
    Value addKept(const Value & value, const Value & mask) { return addElementwise("keep", {value, mask}); }

    Value addChoice(const Value & mask, const Value & if_true, const Value & if_false)
    {
        /// Instead of the others there is -0, which changes no sum.
        return addElementwise("add", {addKept(if_true, mask), addKept(if_false, addNegation(mask))});
    }

    std::optional<Value> translateConditional(const Node & node, Scope & scope)
    {
        const String & name = node.function_base->getName();
        const auto is_number = [](const Node * other) { return isNativeNumber(other->result_type); };
        if (!is_number(&node) || !std::ranges::all_of(node.children, is_number))
            return {};
        if (isComparison(name))
            return translateComparison(node, scope);

        /// Integers would be computed as `Float32`.
        const TypeIndex type = node.result_type->getTypeId();
        if (!isExactType(type) && type != TypeIndex::Float64)
            return {};
        Values arguments;
        for (const auto * child : node.children)
        {
            const auto value = translate(child, scope);
            if (!value)
                return {};
            arguments.push_back(*value);
        }

        if (name == "greatest" || name == "least")
        {
            Value result = arguments.at(0);
            for (const auto & argument : arguments | std::views::drop(1))
                result = addElementwise(name == "greatest" ? "max" : "min", {result, argument});
            return result;
        }
        if (name == "if" || name == "multiIf")
        {
            Value result = arguments.back();
            for (size_t i = arguments.size() - 1; i >= 2; i -= 2)
                result = addChoice(addCondition(arguments[i - 2]), arguments[i - 1], result);
            return result;
        }
        for (auto & argument : arguments)
            argument = addCondition(argument);
        if (name == "not")
            return addNegation(arguments.at(0));
        Value result = arguments.at(0);
        for (const auto & argument : arguments | std::views::drop(1))
            result = asMask(addElementwise(name == "and" ? "mul" : "max", {result, argument}));
        return result;
    }

    /// The query compares the exact values, also of different types. So a constant that is not an element of the graph is rounded in the
    /// direction that does not change the result.
    std::optional<Value> translateComparison(const Node & node, Scope & scope)
    {
        const String function_name = node.function_base->getName();
        std::string_view name = function_name;
        const Node * lhs = node.children.at(0)->getWithoutAlias();
        const Node * rhs = node.children.at(1)->getWithoutAlias();
        if (tryGetConstant(lhs, &scope))
        {
            std::swap(lhs, rhs);
            name = name == "less" ? "greater" : name == "greater" ? "less" : name == "lessOrEquals" ? "greaterOrEquals"
                : name == "greaterOrEquals" ? "lessOrEquals" : name;
        }
        const bool is_equality = name == "equals" || name == "notEquals";

        const auto left = translate(lhs, scope);
        if (!left || !isExact(lhs, *left, scope))
            return {};
        std::optional<Value> right;
        if (const auto constant = tryGetConstant(rhs, &scope))
        {
            const ColumnPtr data = getConstantData(constant->column);
            if (data->empty())
                return {};
            Float64 number = data->getFloat64(0);
            if (!tryGetExactNumber(number))
            {
                if (is_equality || !std::isfinite(number) || isInteger(constant->type))
                    return {};
                number = roundNumber(number, /*up=*/ name == "less" || name == "greaterOrEquals");
                if (!std::isfinite(number))
                    return {};
            }
            right = addScalar(number);
        }
        else
        {
            right = translate(rhs, scope);
            if (!right || !isExact(rhs, *right, scope))
                return {};
        }

        if (is_equality)
        {
            const auto result = asMask(addElementwise("equal", {*left, *right}));
            return name == "equals" ? result : addNegation(result);
        }
        const bool is_less = name == "less" || name == "lessOrEquals";
        const auto result = asMask(addElementwise("less", is_less ? Values{*left, *right} : Values{*right, *left}));
        /// Both are false for NaN.
        return name == "less" || name == "greater"
            ? result : asMask(addElementwise("add", {result, addElementwise("equal", {*left, *right})}));
    }

    /// Whether the last dimensions of the value are the ones of the type, all of which are known.
    static bool hasSizes(const Value & value, const DataTypePtr & type)
    {
        const auto sizes = getSizes(type);
        return !sizes.empty() && sizes.size() <= value.sizes.size() && !std::ranges::contains(sizes, TensorShape::UNKNOWN_SIZE)
            && std::ranges::equal(sizes, value.sizes | std::views::drop(value.sizes.size() - sizes.size()));
    }

    /// The sum over the last dimension.
    std::optional<Value> addSum(const Value & array)
    {
        auto operation = tryGetTensorSum(array.sizes);
        if (!operation)
            return {};
        operation->operands.push_back(array.number);
        auto result = addOperation(std::move(*operation), array.is_mapped);
        result.sizes.assign(array.sizes.begin(), array.sizes.end() - 1);
        return result;
    }

    Value addScalar(Float64 number)
    {
        return addOperation({.name = "scalar", .einsum = nullptr, .operands = {}, .number = number}, /*is_mapped=*/ false);
    }

    /// `name` is one of the elementwise operations. The operands are broadcast.
    Value addElementwise(std::string_view name, const Values & operands)
    {
        TensorOperation operation;
        operation.name = name;
        Value result{.number = 0, .is_mapped = false};
        for (const auto & operand : operands)
        {
            operation.operands.push_back(operand.number);
            result.is_mapped |= operand.is_mapped;
            result.sizes = broadcastSizes(result.sizes, operand.sizes);
        }
        result.number = addOperation(std::move(operation), result.is_mapped).number;
        return result;
    }

    /// The operands are vectors, with the additional dimensions if they are mapped.
    std::optional<Value> addDistance(std::string_view name, const Values & vectors)
    {
        /// Different sizes are an error, which the function reports.
        if (vectors.size() > 1
            && (vectors[0].sizes.back() == TensorShape::UNKNOWN_SIZE || vectors[0].sizes.back() != vectors[1].sizes.back()))
            return {};

        const auto dot_product = [&](const Value & x, const Value & y) { return addSum(addElementwise("mul", {x, y})); };
        if (name == "dotProduct" || name == "arrayDotProduct")
            return dot_product(vectors.at(0), vectors.at(1));
        if (name == "cosineDistance")
        {
            const auto product = dot_product(vectors.at(0), vectors.at(1));
            const auto lhs = dot_product(vectors[0], vectors[0]);
            const auto rhs = dot_product(vectors[1], vectors[1]);
            if (!product || !lhs || !rhs)
                return {};
            const auto similarity = addElementwise("div", {*product, addElementwise("sqrt", {addElementwise("mul", {*lhs, *rhs})})});
            return addElementwise("sub", {addScalar(1), similarity});
        }

        const auto vector = vectors.size() == 1 ? vectors[0] : addElementwise("sub", vectors);
        std::optional<Value> norm;
        if (name.starts_with("L1"))
            norm = addSum(addElementwise("abs", {vector}));
        else if (name.starts_with("Linf"))
        {
            norm = addReduce("reduce_max", addElementwise("abs", {vector}));
            /// NaN is ignored, also if there is nothing else.
            if (norm)
                norm = addElementwise("max", {*norm, addScalar(0)});
        }
        else
        {
            norm = dot_product(vector, vector);
            if (norm && name != "L2SquaredNorm" && name != "L2SquaredDistance")
                norm = addElementwise("sqrt", {*norm});
        }
        return norm && name.ends_with("Normalize") ? addElementwise("div", {vector, alignWithElements(*norm)}) : norm;
    }

    /// A number for each vector has to be aligned with the elements of the vector. If it is not mapped, it already has a dimension of the
    /// size 1.
    Value alignWithElements(const Value & number)
    {
        if (!number.is_mapped)
            return number;
        auto sizes = number.sizes;
        sizes.push_back(1);
        String dimensions;
        for (size_t i = 0; i < number.sizes.size(); ++i)
            dimensions += fmt::format("(size {}) ", i);
        return addRearrangement({number}, std::move(sizes), fmt::format("(reshape $0 {}1)", dimensions));
    }

    /// `operation` over the last dimension. With `keep_dimension`, its size becomes 1.
    std::optional<Value> addReduce(std::string_view operation, const Value & array, bool keep_dimension = false)
    {
        if (loop || array.sizes.empty() || !areKnown(array.sizes))
            return {};
        const size_t axis = array.sizes.size() - 1;
        Sizes sizes(array.sizes.begin(), array.sizes.end() - 1);
        if (keep_dimension)
            sizes.push_back(1);
        String expression = fmt::format("({} $0 {})", operation, axis);
        if (!keep_dimension && !sizes.empty())
            expression = fmt::format("(reshape {} {})", expression, formatDimensions(sizes));
        return addRearrangement({array}, std::move(sizes), std::move(expression));
    }

    /// An operation along the last dimension that does not change the sizes.
    std::optional<Value> addAlongLastDimension(std::string_view operation, const Value & array)
    {
        if (loop || !areKnown(array.sizes))
            return {};
        return addRearrangement({array}, array.sizes, fmt::format("({} $0)", operation));
    }

    static bool areKnown(const Sizes & sizes) { return !std::ranges::contains(sizes, TensorShape::UNKNOWN_SIZE); }

    /// An operation that does not change the elements. The operands that are not lists of positions either all are mapped, or none is.
    Value addRearrangement(const Values & operands, Sizes sizes, String expression)
    {
        VectorWithMemoryTracking<size_t> numbers;
        for (const auto & operand : operands)
            numbers.push_back(operand.number);
        auto result = addExpression(std::move(expression), std::move(numbers));
        result.is_mapped = operands.at(0).is_mapped;
        result.sizes = std::move(sizes);
        return result;
    }

    /// The dimensions for `reshape`. A number is a tensor of the shape `[1]`.
    static String formatDimensions(const Sizes & sizes)
    {
        return sizes.empty() ? "1" : fmt::format("{}", fmt::join(sizes, " "));
    }

    Value addReshape(const Value & value, Sizes sizes)
    {
        String expression = fmt::format("(reshape $0 {})", formatDimensions(sizes));
        return addRearrangement({value}, std::move(sizes), std::move(expression));
    }

    Value addPart(const Value & array, size_t axis, size_t begin, size_t size)
    {
        auto sizes = array.sizes;
        sizes[axis] = size;
        return addRearrangement({array}, std::move(sizes), fmt::format("(slice $0 {} {} {})", axis, begin, size));
    }

    using Positions = VectorWithMemoryTracking<UInt32>;

    /// The elements with these positions, from 0, along the axis.
    Value addSelection(const Value & array, size_t axis, Positions positions)
    {
        const bool is_part = std::ranges::adjacent_find(positions, [](UInt32 lhs, UInt32 rhs) { return lhs + 1 != rhs; }) == positions.end();
        if (is_part)
            return addPart(array, axis, positions.at(0), positions.size());

        auto sizes = array.sizes;
        sizes[axis] = positions.size();
        TensorOperation operation;
        operation.indices = std::move(positions);
        const auto indices = addOperation(std::move(operation), /*is_mapped=*/ false);
        return addRearrangement({array, indices}, std::move(sizes), fmt::format("(gather $0 $1 {})", axis));
    }

    /// `arrayBlocks` and `arraySlidingWindows`: the numbers of the windows along the dimensions from `axis`, and then the windows.
    /// With `is_exact`, no elements may be left at the end. The function reports the errors.
    std::optional<Value> addWindows(Value array, size_t axis, const Sizes & window, const Sizes & steps, bool is_exact)
    {
        const size_t num_dims = window.size();
        if (num_dims == 0 || steps.size() != num_dims || axis + num_dims > array.sizes.size() || !areKnown(array.sizes))
            return {};

        /// The windows of every dimension one after another, as two dimensions: their number and their size.
        Sizes divided_sizes(array.sizes.begin(), array.sizes.begin() + axis);
        VectorWithMemoryTracking<size_t> permutation;
        for (size_t i = 0; i < axis; ++i)
            permutation.push_back(i);
        Sizes counts;
        for (size_t dim = 0; dim < num_dims; ++dim)
        {
            const UInt64 size = array.sizes[axis + dim];
            if (window[dim] > size || (is_exact && size % window[dim] != 0))
                return {};
            counts.push_back((size - window[dim]) / steps[dim] + 1);
            divided_sizes.push_back(counts.back());
            divided_sizes.push_back(window[dim]);
        }
        divided_sizes.insert(divided_sizes.end(), array.sizes.begin() + axis + num_dims, array.sizes.end());
        if (!isTensorInputType(makeTensorType({.element_type = element_type, .sizes = divided_sizes})))
            return {};

        /// From the last dimension, so that the repeated elements of the others are copied as whole lines.
        for (size_t dim = num_dims; dim-- > 0;)
        {
            const UInt64 num_positions = counts[dim] * window[dim];
            if (steps[dim] == window[dim] || counts[dim] == 1)
            {
                if (num_positions != array.sizes[axis + dim])
                    array = addPart(array, axis + dim, 0, num_positions);
                continue;
            }
            if (num_positions > max_positions)
                return {};
            Positions positions;
            for (UInt64 i = 0; i < counts[dim]; ++i)
                for (UInt64 j = 0; j < window[dim]; ++j)
                    positions.push_back(static_cast<UInt32>(i * steps[dim] + j));
            array = addSelection(array, axis + dim, std::move(positions));
        }

        array = addReshape(array, divided_sizes);
        if (num_dims == 1)
            return array;
        for (size_t part : {0, 1})
            for (size_t dim = 0; dim < num_dims; ++dim)
                permutation.push_back(axis + dim * 2 + part);
        for (size_t i = permutation.size(); i < divided_sizes.size(); ++i)
            permutation.push_back(i);
        Sizes sizes;
        for (size_t i : permutation)
            sizes.push_back(divided_sizes[i]);
        return addRearrangement({array}, std::move(sizes), fmt::format("(transpose $0 {})", fmt::join(permutation, " ")));
    }

    /// The operands have the same sizes, except for the one of the axis.
    Value addConcat(const Value & lhs, const Value & rhs, size_t axis)
    {
        auto sizes = lhs.sizes;
        sizes[axis] += rhs.sizes[axis];
        return addRearrangement({lhs, rhs}, std::move(sizes), fmt::format("(concat $0 $1 {})", axis));
    }

    /// A constant tensor of equal elements.
    std::optional<Value> addFilled(Float64 number, const Sizes & sizes)
    {
        const TensorShape shape{.element_type = element_type, .sizes = sizes};
        if (!areKnown(sizes) || !isTensorType(makeTensorType(shape)))
            return {};
        auto & value = filled_values[std::make_pair(number, sizes)];
        if (value)
            return value;
        auto layout = std::make_shared<const TensorLayout>(element_type, sizes);
        ColumnPtr column = layout->dispatchByElementType([&](auto element) -> ColumnPtr
            { return ColumnVector<decltype(element)>::create(layout->num_elements, static_cast<decltype(element)>(number)); });
        for (UInt64 size : sizes | std::views::reverse)
            column = ColumnFixedArray::create(column, size);
        TensorOperation operation;
        operation.constant = TensorConstant{.column = std::move(column), .index = 0, .layout = std::move(layout)};
        value = addOperation(std::move(operation), /*is_mapped=*/ false);
        value->sizes = sizes;
        return value;
    }

    /// The numbers from 1 to `size`, or in the opposite order. Null if they are not exact.
    std::optional<Value> addPositions(size_t size, bool is_reversed)
    {
        if (size >= (1ULL << std::numeric_limits<Float32>::digits) || !TensorLayout::isSupportedElementType(element_type))
            return {};
        const Sizes sizes{size};
        auto layout = std::make_shared<const TensorLayout>(element_type, sizes);
        ColumnPtr column = layout->dispatchByElementType([&](auto element) -> ColumnPtr
        {
            using Element = decltype(element);
            auto data = ColumnVector<Element>::create();
            for (size_t i = 0; i < size; ++i)
                data->insertValue(static_cast<Element>(is_reversed ? size - i : i + 1));
            return data;
        });
        TensorOperation operation;
        operation.constant = TensorConstant{.column = ColumnFixedArray::create(column, size), .index = 0, .layout = std::move(layout)};
        auto result = addOperation(std::move(operation), /*is_mapped=*/ false);
        result.sizes = sizes;
        return result;
    }

    /// The value repeated along the dimensions that it does not have or that have the size 1 in it.
    std::optional<Value> addRepeated(const Value & value, const Sizes & sizes)
    {
        const auto ones = addFilled(1, sizes);
        return ones ? std::optional(addElementwise("mul", {*ones, value})) : std::nullopt;
    }

    /// `size` elements along the axis, each of which is `element`. The other sizes are those of `array`.
    std::optional<Value> addElements(const Value & array, size_t axis, Value element, size_t size)
    {
        const Sizes element_sizes(array.sizes.begin() + axis + 1, array.sizes.end());
        const size_t num_outer = element.is_mapped ? axis : 0;
        if (!areKnown(element.sizes) || element.sizes.size() != num_outer + element_sizes.size()
            || !std::ranges::equal(element.sizes | std::views::drop(num_outer), element_sizes))
            return {};
        Sizes sizes = array.sizes;
        if (element.is_mapped)
        {
            sizes = element.sizes;
            sizes.insert(sizes.begin() + axis, 1);
            element = addReshape(element, sizes);
        }
        sizes[axis] = size;
        return addRepeated(element, sizes);
    }

    /// The values one after another along the first dimension of the arrays, which have `rank` dimensions without the additional ones.
    std::optional<Value> addConcat(Values values, size_t rank)
    {
        Sizes outer_sizes;
        bool is_mapped = false;
        for (const auto & value : values)
        {
            if (value.sizes.size() < rank || !areKnown(value.sizes))
                return {};
            if (!value.is_mapped)
                continue;
            is_mapped = true;
            outer_sizes.assign(value.sizes.begin(), value.sizes.end() - rank);
        }
        for (auto & value : values)
        {
            const auto inner_sizes = value.sizes | std::views::drop(value.sizes.size() - rank);
            const auto first_sizes = values[0].sizes | std::views::drop(values[0].sizes.size() - rank);
            /// The result would have arrays of different sizes.
            if (!std::ranges::equal(inner_sizes | std::views::drop(1), first_sizes | std::views::drop(1)))
                return {};
            if (value.is_mapped != is_mapped)
            {
                auto sizes = outer_sizes;
                sizes.insert(sizes.end(), inner_sizes.begin(), inner_sizes.end());
                const auto repeated = addRepeated(value, sizes);
                if (!repeated)
                    return {};
                value = *repeated;
                value.is_mapped = true;
            }
        }
        Value result = values.at(0);
        for (const auto & value : values | std::views::drop(1))
            result = addConcat(result, value, outer_sizes.size());
        return result;
    }

    /// The array with `size` elements added at the beginning or at the end. They are 0 if there is no `element`.
    std::optional<Value> addPadding(const Value & array, size_t rank, const Value * element, size_t size, bool at_end)
    {
        /// The default value of an array is an empty one.
        if (!element && rank != 1)
            return {};
        const auto padding = addElements(array, array.sizes.size() - rank, element ? *element : addScalar(0), size);
        if (!padding)
            return {};
        return at_end ? addConcat({array, *padding}, rank) : addConcat({*padding, array}, rank);
    }

    /// `arraySlice(array, offset[, length])`
    std::optional<Value> addSlice(const Value & array, size_t axis, Int64 offset, std::optional<Int64> length)
    {
        /// Negative numbers count from the end. What is outside of the array is ignored.
        const Int64 size = array.sizes[axis];
        if (offset == 0)
            return {};
        Int64 begin = offset > 0 ? offset - 1 : size + offset;
        Int64 end = size;
        if (length)
            end = *length >= 0 ? begin + *length : size + *length;
        begin = std::max<Int64>(begin, 0);
        end = std::min(end, size);
        /// There are no empty tensors.
        if (begin >= end)
            return {};
        return addPart(array, axis, begin, end - begin);
    }

    /// The positions of the elements of all shingles, combinations or permutations, one after another. Empty if there are none or too many.
    static Positions getPositionsOfLists(std::string_view name, size_t size, size_t list_size)
    {
        Positions result;
        if (list_size == 0 || list_size > size)
            return result;
        if (name == "arrayShingles")
        {
            if ((size - list_size + 1) * list_size > max_positions)
                return result;
            for (size_t i = 0; i + list_size <= size; ++i)
                for (size_t j = 0; j < list_size; ++j)
                    result.push_back(static_cast<UInt32>(i + j));
            return result;
        }

        /// In lexicographical order. A position is greater than the previous one for combinations, and not equal to others for permutations.
        const bool is_combination = name == "arrayCombinations";
        Positions list;
        size_t next = 0;
        while (true)
        {
            while (next < size && !is_combination && std::ranges::contains(list, next))
                ++next;
            if (next < size)
            {
                list.push_back(static_cast<UInt32>(next));
                next = is_combination ? next + 1 : 0;
                if (list.size() < list_size)
                    continue;
                if (result.size() + list_size > max_positions)
                    return {};
                result.insert(result.end(), list.begin(), list.end());
            }
            if (list.empty())
                return result;
            next = list.back() + 1;
            list.pop_back();
        }
    }

    /// The result for the value of `array`, whose last dimension has the numbers.
    std::optional<Value> addReduction(std::string_view name, const Value & array)
    {
        if (name == "arraySum")
            return addSum(array);
        const UInt64 size = array.sizes.back();
        if (size == TensorShape::UNKNOWN_SIZE)
            return {};
        if (name == "arrayMax")
            return addReduce("reduce_max", array);
        if (name == "arrayMin")
            return addReduce("reduce_min", array);
        if (name == "arrayProduct")
            return addReduce("reduce_prod", array);
        if (name == "arrayCumSum")
            return addAlongLastDimension("cumulative_sum", array);
        if (loop && name != "arrayAvg" && name != "arrayDifference")
            return {};
        if (name == "arrayCount")
            return addSum(addCondition(array));
        if (name == "arrayExists")
            return addReduce("reduce_max", addCondition(array));
        if (name == "arrayAll")
            return addReduce("reduce_min", addCondition(array));
        if (name == "arrayAvg")
        {
            const auto sum = addSum(array);
            return sum ? std::optional(addElementwise("div", {*sum, addScalar(static_cast<Float64>(size))})) : std::nullopt;
        }

        /// `arrayDifference`, whose first element is 0.
        if (size < 2)
            return {};
        const size_t axis = array.sizes.size() - 1;
        const auto difference = addElementwise("sub", {addPart(array, axis, 1, size - 1), addPart(array, axis, 0, size - 1)});
        return addPadding(difference, 1, nullptr, 1, /*at_end=*/ false);
    }

    /// The function of the elements of `array` for which `mask` is 1.
    std::optional<Value> addFilteredReduction(std::string_view name, const Value & array, const Value & mask)
    {
        if (loop || !areKnown(array.sizes) || array.sizes != mask.sizes)
            return {};
        if (name == "arraySum")
            return addSum(addKept(array, mask));
        if (name == "length")
            return addSum(mask);
        const auto exists = addReduce("reduce_max", mask);
        if (!exists || name == "notEmpty")
            return exists;
        if (name == "empty")
            return addNegation(*exists);
        if (name == "arrayAvg")
        {
            /// 0 if there are no elements.
            const auto sum = addSum(addKept(array, mask));
            const auto count = addSum(mask);
            return sum && count ? std::optional(addElementwise("div", {*sum, addElementwise("max", {*count, addScalar(1)})})) : std::nullopt;
        }
        std::optional<Value> result;
        if (name == "arrayProduct")
            result = addReduce("reduce_prod", addChoice(mask, array, addScalar(1)));
        else if (name == "arrayMax" || name == "arrayMin")
        {
            /// NaN is ignored, and it is 0 / 0 for the other elements.
            const auto elements = addElementwise("add", {array, addElementwise("div", {addScalar(0), mask})});
            result = addReduce(name == "arrayMax" ? "reduce_max" : "reduce_min", elements);
        }
        /// 0, and not -0, if there are no elements.
        return result ? std::optional(addElementwise("add", {addKept(*result, *exists), addScalar(0)})) : std::nullopt;
    }

    /// The position, from 1, of the first or the last 1 in the last dimension of the mask. 0 if there is none.
    std::optional<Value> addPositionInMask(const Value & mask, bool is_first)
    {
        const UInt64 size = mask.sizes.back();
        const auto positions = areKnown(mask.sizes) ? addPositions(size, is_first) : std::nullopt;
        const auto largest = positions ? addReduce("reduce_max", addElementwise("mul", {mask, *positions})) : std::nullopt;
        if (!largest || !is_first)
            return largest;
        return addKept(addElementwise("sub", {addScalar(static_cast<Float64>(size + 1)), *largest}), *largest);
    }

    /// The elements of `array` at the positions, from 0, along the first dimension.
    Value addGather(const Value & array, const Value & operand, std::string_view positions)
    {
        return addRearrangement({array, operand}, array.sizes, fmt::format("(gather $0 {} 0)", positions));
    }

    /// See `isSelectionByLambda`. `result` has the results of the lambda function.
    std::optional<Value> addSelectionByLambda(std::string_view name, const Value & array, const Value & result)
    {
        if (loop || !areKnown(array.sizes) || !areKnown(result.sizes))
            return {};
        const UInt64 size = result.sizes.back();
        if (name == "arrayFirstIndex" || name == "arrayLastIndex")
            return addPositionInMask(addCondition(result), name == "arrayFirstIndex");
        if (name == "arrayFirst" || name == "arrayLast")
        {
            if (array.sizes != result.sizes)
                return {};
            /// The sum of the only element whose position is the found one. The default value is 0.
            const auto positions = addPositions(size, /*is_reversed=*/ name == "arrayFirst");
            const auto found = positions
                ? addReduce("reduce_max", addElementwise("mul", {addCondition(result), *positions}), /*keep_dimension=*/ true) : std::nullopt;
            return found ? addSum(addKept(array, addElementwise("equal", {*positions, *found}))) : std::nullopt;
        }

        /// The positions differ between the arrays of an outer function.
        if (array.is_mapped || result.is_mapped || result.sizes.size() != 1)
            return {};
        if (name == "arrayFill" || name == "arrayReverseFill")
        {
            const bool is_reverse = name == "arrayReverseFill";
            Positions reverse;
            for (size_t i = size; i > 0; --i)
                reverse.push_back(static_cast<UInt32>(i - 1));
            auto mask = addCondition(result);
            if (is_reverse)
                mask = addSelection(mask, 0, reverse);
            /// The position of the last element until the current one that is kept. The first one always is.
            const auto positions = addPositions(size, /*is_reversed=*/ false);
            const auto last = positions ? addAlongLastDimension("cumulative_max", addElementwise("mul", {mask, *positions})) : std::nullopt;
            if (!last)
                return {};
            const auto index = addElementwise("sub", {addElementwise("max", {*last, addScalar(1)}), addScalar(1)});
            const auto filled = addGather(is_reverse ? addSelection(array, 0, reverse) : array, index, "(to_uint32 $1)");
            return is_reverse ? addSelection(filled, 0, reverse) : filled;
        }
        /// The order is stable, and NaN goes last in both directions.
        const bool is_descending = name == "arrayReverseSort" || name == "arrayPartialReverseSort";
        return addGather(
            array, is_descending ? result : addElementwise("neg", {result}), fmt::format("(top_k_indices $1 {})", size));
    }

    /// `result` has the results of the lambda function, and `array` is the first of its arguments.
    std::optional<Value> addFunctionOfLambda(std::string_view name, const Value & array, const Value & result, bool is_filter)
    {
        if (is_filter)
            return addFilteredReduction(name, array, addCondition(result));
        if ((name == "arraySum" || name == "arrayCumSum") && result.max_integer
            && !isExactSum(*result.max_integer, result.sizes.back(), element_type))
            return {};
        return isReduction(name) ? addReduction(name, result) : addSelectionByLambda(name, array, result);
    }

    static std::optional<String> tryGetString(const Node * node, const Scope & scope)
    {
        const auto constant = tryGetConstant(node, &scope);
        if (!constant || !isString(constant->type))
            return {};
        const ColumnPtr data = getConstantData(constant->column);
        return data->empty() ? std::nullopt : std::optional(String(data->getDataAt(0)));
    }

    /// The function of arrays for the aggregate function of `arrayReduce`, or an empty string.
    static std::string_view getReductionForAggregate(std::string_view name)
    {
        return name == "sum" ? "arraySum" : name == "avg" ? "arrayAvg" : name == "min" ? "arrayMin" : name == "max" ? "arrayMax" : "";
    }

    /// For `ranges` of the form `[(position, length), ...]`.
    std::optional<Value> addReductionInRanges(std::string_view name, const Value & array, const Node * ranges, const Scope & scope)
    {
        static constexpr size_t max_ranges = 64;
        const auto constant = tryGetConstant(ranges, &scope);
        const auto * type = constant ? typeid_cast<const DataTypeArray *>(constant->type.get()) : nullptr;
        const auto * tuple_type = type ? typeid_cast<const DataTypeTuple *>(type->getNestedType().get()) : nullptr;
        if (!tuple_type || tuple_type->getElements().size() != 2 || !std::ranges::all_of(tuple_type->getElements(), [](const auto & element) { return isNativeInteger(element); }))
            return {};
        const ColumnPtr data = getConstantData(constant->column);
        const auto * column = typeid_cast<const ColumnArray *>(data.get());
        const auto * tuples = column && !column->empty() ? typeid_cast<const ColumnTuple *>(&column->getData()) : nullptr;
        const size_t num_ranges = tuples ? column->getOffsets()[0] : 0;
        if (num_ranges == 0 || num_ranges > max_ranges)
            return {};

        const Int64 size = array.sizes.back();
        const size_t axis = array.sizes.size() - 1;
        Values results;
        for (size_t i = 0; i < num_ranges; ++i)
        {
            const Int64 position = tuples->getColumn(0).getInt(i);
            const Int64 length = tuples->getColumn(1).getInt(i);
            if (position <= 0 || length <= 0 || position > size || length > size - position + 1)
                return {};
            auto result = addReduction(name, addPart(array, axis, position - 1, length));
            if (!result)
                return {};
            auto sizes = result->sizes;
            sizes.push_back(1);
            results.push_back(addReshape(*result, std::move(sizes)));
        }
        return addConcat(std::move(results), 1);
    }

    /// The functions of an array of numbers that compare or order its elements. `size` is the size of the array.
    static bool isFunctionOfElements(std::string_view name)
    {
        static const UnorderedSetWithMemoryTracking<std::string_view> functions{
            "arrayMaxIndex", "arrayMinIndex", "arrayPartialReverseSort", "arrayPartialSort", "arrayReduce", "arrayReduceInRanges",
            "arrayReverseSort", "arraySort", "countEqual", "has", "hasAll", "hasAny", "indexOf"};
        return functions.contains(name);
    }

    std::optional<Value> addFunctionOfElements(const Node & node, const Value & array, const Values & arguments, const Scope & scope)
    {
        const String & name = node.function_base->getName();
        const UInt64 size = array.sizes.back();
        if (loop || !areKnown(array.sizes))
            return {};
        if (name == "arrayReduce" || name == "arrayReduceInRanges")
        {
            const auto aggregate = tryGetString(node.children[0], scope);
            const std::string_view reduction = aggregate ? getReductionForAggregate(*aggregate) : std::string_view{};
            if (reduction.empty())
                return {};
            return name == "arrayReduce" ? addReduction(reduction, array) : addReductionInRanges(reduction, array, node.children[1], scope);
        }
        if (name == "arrayMaxIndex" || name == "arrayMinIndex")
        {
            const auto extreme = addReduce(name == "arrayMaxIndex" ? "reduce_max" : "reduce_min", array, /*keep_dimension=*/ true);
            const auto position = extreme ? addPositionInMask(addElementwise("equal", {array, *extreme}), /*is_first=*/ true) : std::nullopt;
            /// If all elements are NaN, it is the first one.
            return position ? std::optional(addElementwise("max", {*position, addScalar(1)})) : std::nullopt;
        }
        if (name.ends_with("Sort"))
        {
            /// `arrayPartialSort` leaves the order of the other elements open.
            const bool is_descending = name == "arrayReverseSort" || name == "arrayPartialReverseSort";
            const auto sorted = addRearrangement(
                {is_descending ? array : addElementwise("neg", {array})}, array.sizes,
                fmt::format("(top_k_values $0 {})", size));
            return is_descending ? sorted : addElementwise("neg", {sorted});
        }

        if (!isExact(node.children[0], arguments[0], scope) || !isExact(node.children[1], arguments[1], scope))
            return {};
        if (name == "hasAny" || name == "hasAll")
        {
            const auto & other = arguments[1];
            if (array.is_mapped || other.is_mapped || getRank(node.children[1]->result_type) != 1 || !areKnown(other.sizes)
                || size * other.sizes[0] > max_positions)
                return {};
            /// For each element of the other array, whether the array has it.
            const auto equal = addElementwise("equal", {addReshape(other, {other.sizes[0], 1}), array});
            const auto found = addReduce("reduce_max", equal);
            return found ? addReduce(name == "hasAny" ? "reduce_max" : "reduce_min", *found) : std::nullopt;
        }
        if (getRank(node.children[1]->result_type) != 0)
            return {};
        const auto mask = asMask(addElementwise("equal", {array, alignWithElements(arguments[1])}));
        if (name == "countEqual")
            return addSum(mask);
        return name == "has" ? addReduce("reduce_max", mask) : addPositionInMask(mask, /*is_first=*/ true);
    }

    /// See `getArgumentKinds`. For `ArgumentKind::Shape`, only the sizes of the argument are set, and nothing for constants.
    std::optional<Value> addCall(const Node & node, const Values & arguments, const Scope & scope)
    {
        const String & name = node.function_base->getName();
        if (!isIntermediateType(node.result_type) && name != "arrayEnumerate")
            return {};
        /// An array of constants can have integers that would be rounded.
        const auto [result_rank, result_element] = getRankAndElement(node.result_type);
        if (result_rank != 0 && WhichDataType(*result_element).isNativeUInt() && !isUInt8(result_element->getPtr()) && name != "arrayEnumerate")
            return {};
        if (isDistance(name))
            return std::ranges::all_of(node.children, [](const auto * child) { return getRank(child->result_type) == 1; })
                ? addDistance(name, arguments) : std::nullopt;

        const auto get_rank = [&](size_t i) { return getRank(node.children[i]->result_type); };
        if (name == "arrayWithConstant" || name == "replicate")
        {
            const bool is_replicate = name == "replicate";
            const auto & element = arguments[is_replicate ? 0 : 1];
            const auto size = is_replicate ? std::optional<Int64>(arguments[1].sizes.at(arguments[1].sizes.size() - get_rank(1)))
                                           : tryGetInteger(node.children[0], scope);
            if (get_rank(is_replicate ? 0 : 1) != 0 || !size || *size <= 0)
                return {};
            auto sizes = element.sizes;
            sizes.push_back(*size);
            return addElements({.number = 0, .is_mapped = element.is_mapped, .sizes = sizes}, sizes.size() - 1, element, *size);
        }

        const bool is_second_array = name == "arrayTopK" || name == "arrayBottomK" || name == "arrayPartialSort"
            || name == "arrayPartialReverseSort" || name == "arrayReduce";
        const size_t array_number = name == "arrayReduceInRanges" ? 2 : is_second_array;
        const auto & array = arguments[array_number];
        const size_t rank = get_rank(array_number);
        if (rank == 0 || array.sizes.size() < rank)
            return {};
        const size_t axis = array.sizes.size() - rank;
        const UInt64 size = array.sizes[axis];
        const Sizes outer_sizes(array.sizes.begin(), array.sizes.begin() + axis);
        const Sizes element_sizes(array.sizes.begin() + axis + 1, array.sizes.end());
        const auto with_sizes = [&](const Sizes & inner)
        {
            Sizes sizes = outer_sizes;
            sizes.insert(sizes.end(), inner.begin(), inner.end());
            return sizes;
        };

        /// The next functions do not need the other sizes.
        if (size == TensorShape::UNKNOWN_SIZE)
            return {};
        if (isReduction(name))
        {
            const bool is_sum = name == "arraySum" || name == "arrayCumSum";
            if (is_sum && !isExactSumOf(node.children[0]->result_type, size, element_type))
                return {};
            return rank == 1 ? addReduction(name, array) : std::nullopt;
        }
        if (isFunctionOfElements(name))
            return rank == 1 ? addFunctionOfElements(node, array, arguments, scope) : std::nullopt;
        if (name == "empty" || name == "notEmpty")
            return loop ? std::nullopt : std::optional(asMask(addScalar(name == "notEmpty")));

        if (name == "arrayBlocks" || name == "arraySlidingWindows")
        {
            const auto window = tryGetSizes(node.children[1], scope);
            const bool is_blocks = name == "arrayBlocks";
            const auto steps = is_blocks ? window : node.children.size() > 2 ? tryGetSizes(node.children[2], scope) : Sizes(window.size(), 1);
            return addWindows(array, axis, window, steps, /*is_exact=*/ is_blocks);
        }

        std::optional<Int64> number;
        if (node.children.size() > 1 && name != "arrayPushBack" && name != "arrayPushFront" && name != "arrayConcat")
        {
            number = tryGetInteger(node.children[1 - array_number], scope);
            if (!number)
                return {};
        }
        if (name == "length")
            return addScalar(static_cast<Float64>(size));
        if (name == "arraySlice")
        {
            const auto length = node.children.size() > 2 ? tryGetInteger(node.children[2], scope) : std::nullopt;
            return node.children.size() > 2 && !length ? std::nullopt : addSlice(array, axis, *number, length);
        }
        if (name == "arrayPopBack")
            return size > 1 ? std::optional(addPart(array, axis, 0, size - 1)) : std::nullopt;
        if (name == "arrayPopFront")
            return size > 1 ? std::optional(addPart(array, axis, 1, size - 1)) : std::nullopt;

        if (!areKnown(array.sizes))
            return {};
        if (name == "arrayFlattenedLength")
        {
            Float64 num_elements = static_cast<Float64>(size);
            for (UInt64 other_size : element_sizes)
                num_elements *= static_cast<Float64>(other_size);
            return addScalar(num_elements);
        }
        if (name == "arrayEnumerate")
        {
            auto data = ColumnFloat64::create();
            for (size_t i = 1; i <= size; ++i)
                data->insertValue(static_cast<Float64>(i));
            const auto type = makeTensorType({.element_type = TypeIndex::Float64, .sizes = {size}});
            const auto tensor_type = makeTensorType({.element_type = element_type, .sizes = {size}});
            return addConstant(castColumn({ColumnFixedArray::create(ColumnPtr(std::move(data)), size), type, ""}, tensor_type), 0, tensor_type);
        }
        if (name == "arrayConcat")
            return addConcat(arguments, rank);
        if (name == "arrayPushBack" || name == "arrayPushFront")
            return addPadding(array, rank, &arguments[1], 1, /*at_end=*/ name == "arrayPushBack");

        if (name == "arrayElement")
        {
            const Int64 position = *number > 0 ? *number - 1 : static_cast<Int64>(size) + *number;
            if (*number == 0 || position < 0 || position >= static_cast<Int64>(size))
                return {};
            return addRearrangement(
                {array}, with_sizes(element_sizes),
                fmt::format("(reshape (slice $0 {} {} 1) {})", axis, position, formatDimensions(with_sizes(element_sizes))));
        }
        if (name == "arrayTopK" || name == "arrayBottomK")
        {
            if (rank != 1 || *number <= 0)
                return {};
            const size_t result_size = std::min<UInt64>(*number, size);
            const bool is_bottom = name == "arrayBottomK";
            const auto result = addRearrangement(
                {is_bottom ? addElementwise("neg", {array}) : array}, with_sizes({result_size}),
                fmt::format("(top_k_values $0 {})", result_size));
            return is_bottom ? addElementwise("neg", {result}) : result;
        }
        if (name == "arrayTranspose")
        {
            if (rank < 2)
                return {};
            auto sizes = array.sizes;
            std::swap(sizes[axis], sizes[axis + 1]);
            VectorWithMemoryTracking<size_t> permutation;
            for (size_t i = 0; i < sizes.size(); ++i)
                permutation.push_back(i);
            std::swap(permutation[axis], permutation[axis + 1]);
            return addRearrangement({array}, std::move(sizes), fmt::format("(transpose $0 {})", fmt::join(permutation, " ")));
        }
        if (name == "arrayFlatten")
        {
            UInt64 num_elements = size;
            for (UInt64 other_size : element_sizes)
                num_elements *= other_size;
            return addReshape(array, with_sizes({num_elements}));
        }

        if (name == "arrayResize")
        {
            const auto * element = node.children.size() > 2 ? &arguments[2] : nullptr;
            const UInt64 result_size = std::abs(*number);
            const bool at_end = *number > 0;
            if (result_size == 0)
                return {};
            if (result_size <= size)
                return addPart(array, axis, at_end ? 0 : size - result_size, result_size);
            return addPadding(array, rank, element, result_size - size, at_end);
        }
        if (name == "arrayShiftLeft" || name == "arrayShiftRight")
        {
            const auto * element = node.children.size() > 2 ? &arguments[2] : nullptr;
            const UInt64 shift = std::abs(*number);
            const bool is_left = (name == "arrayShiftLeft") == (*number >= 0);
            if (shift >= size)
                return {};
            const auto part = addPart(array, axis, is_left ? shift : 0, size - shift);
            return shift == 0 ? part : addPadding(part, rank, element, shift, /*at_end=*/ is_left);
        }

        Positions positions;
        if (name == "arrayReverse")
        {
            for (size_t i = size; i > 0; --i)
                positions.push_back(static_cast<UInt32>(i - 1));
            return addSelection(array, axis, std::move(positions));
        }
        if (name == "arrayRotateLeft" || name == "arrayRotateRight")
        {
            const UInt64 shift = std::abs(*number) % size;
            const bool is_left = (name == "arrayRotateLeft") == (*number >= 0);
            for (size_t i = 0; i < size; ++i)
                positions.push_back(static_cast<UInt32>((i + (is_left ? shift : size - shift)) % size));
            return addSelection(array, axis, std::move(positions));
        }
        if (name == "arrayRemoveAt")
        {
            const Int64 removed = *number > 0 ? *number - 1 : static_cast<Int64>(size) + *number;
            /// The function reports an error for 0, and does nothing for other positions outside of the array.
            if (*number == 0)
                return {};
            for (size_t i = 0; i < size; ++i)
                if (static_cast<Int64>(i) != removed)
                    positions.push_back(static_cast<UInt32>(i));
            return positions.empty() ? std::nullopt : std::optional(addSelection(array, axis, std::move(positions)));
        }

        /// `arrayShingles`, `arrayCombinations`, `arrayPermutations` and `arrayPartialPermutations`
        if (number && *number <= 0)
            return {};
        const UInt64 list_size = number ? *number : size;
        positions = getPositionsOfLists(name, size, list_size);
        if (positions.empty())
            return {};
        Sizes sizes{positions.size() / list_size, list_size};
        sizes.insert(sizes.end(), element_sizes.begin(), element_sizes.end());
        sizes = with_sizes(sizes);
        if (!isTensorInputType(makeTensorType({.element_type = element_type, .sizes = sizes})))
            return {};
        return addReshape(addSelection(array, axis, std::move(positions)), std::move(sizes));
    }

    std::optional<Value> translateCall(const Node & node, Scope & scope)
    {
        const auto kinds = getArgumentKinds(node);
        Values arguments;
        for (size_t i = 0; i < kinds.size(); ++i)
        {
            auto & argument = arguments.emplace_back();
            if (kinds[i] == ArgumentKind::Constant)
                continue;
            const auto value = isTranslatable(node.children[i], scope) ? translate(node.children[i], scope) : std::nullopt;
            if (!value || value->grown_state)
                return {};
            argument = *value;
        }
        return addCall(node, arguments, scope);
    }

    /// `arraySum(array)` or `arraySum(lambda, array, ...)`, and the other functions of `isReduction`, also of `arrayFilter`
    std::optional<Value> translateReduction(const Node & node, Scope & scope)
    {
        const String & name = node.function_base->getName();
        const auto * filter = tryGetFilter(node);
        if (filter || node.children.size() > 1)
            return translateFunctionOfLambda(name, filter ? *filter : node, scope, filter != nullptr);
        const auto & type = node.children.at(0)->result_type;
        if (getRank(type) != 1 || !isIntermediateType(type))
            return {};
        const auto array = translate(node.children[0], scope);
        if (!array || ((name == "arraySum" || name == "arrayCumSum") && !isExactSumOf(type, array->sizes.back(), element_type)))
            return {};
        return addReduction(name, *array);
    }

    std::optional<Value> translateSelectionByLambda(const Node & node, Scope & scope)
    {
        return translateFunctionOfLambda(node.function_base->getName(), node, scope, /*is_filter=*/ false);
    }

    /// `node` has the lambda function and the arrays.
    std::optional<Value> translateFunctionOfLambda(std::string_view name, const Node & node, Scope & scope, bool is_filter)
    {
        const auto lambda = tryGetLambda(node.children[0], &scope);
        Value first_array;
        const auto result = lambda ? translateLambdaOfArrays(node, *lambda, scope, &first_array) : std::nullopt;
        return result ? addFunctionOfLambda(name, first_array, *result, is_filter) : std::nullopt;
    }

    /// For example, `arrayMap(row -> arrayMap(x -> exp(x), row), matrix)`.
    /// If one array has the additional dimensions of the outer function, the others are repeated along them.
    std::optional<Value> translateNestedArrayMap(const Node & node, Scope & scope)
    {
        const auto lambda = getRank(node.result_type) != 0 && isIntermediateType(node.result_type) ? tryGetLambda(node.children.at(0), &scope) : std::nullopt;
        return lambda ? translateLambdaOfArrays(node, *lambda, scope) : std::nullopt;
    }

    /// The array of the results of the lambda function, the first argument of `node`, for the elements of the arrays, the other arguments.
    /// `first_array` becomes the first of them, with the same additional dimensions as the result.
    std::optional<Value> translateLambdaOfArrays(const Node & node, const Lambda & lambda, Scope & scope, Value * first_array = nullptr)
    {
        Values arrays;
        std::optional<UInt64> first_size;
        bool is_mapped = false;
        /// The additional dimensions of the outer function.
        Sizes outer_sizes;
        const size_t first_number = getNumberOfFirstArray(node);
        for (size_t i = first_number; i < node.children.size(); ++i)
        {
            const auto & type = node.children[i]->result_type;
            const auto value = getRank(type) != 0 && isTranslatable(node.children[i], scope) ? translate(node.children[i], scope) : std::nullopt;
            if (!value)
                return {};
            if (value->is_mapped)
            {
                is_mapped = true;
                outer_sizes.assign(value->sizes.begin(), value->sizes.end() - getRank(type));
            }
            /// Different sizes are an error, which the function reports.
            const UInt64 size = value->sizes.at(value->sizes.size() - getRank(type));
            if (node.children.size() > first_number + 1
                && (std::ranges::contains(value->sizes, TensorShape::UNKNOWN_SIZE) || (first_size && *first_size != size)))
                return {};
            first_size = size;
            arrays.push_back(*value);
        }
        for (auto & array : arrays)
        {
            if (is_mapped && !array.is_mapped)
            {
                auto sizes = outer_sizes;
                sizes.insert(sizes.end(), array.sizes.begin(), array.sizes.end());
                const auto repeated = addRepeated(array, sizes);
                if (!repeated)
                    return {};
                array = *repeated;
            }
            array.is_mapped = true;
        }
        auto result = translateLambda(lambda, arrays, /*is_map=*/ true);
        if (result)
            result->is_mapped = is_mapped;
        if (first_array)
        {
            *first_array = arrays.at(0);
            first_array->is_mapped = is_mapped;
        }
        return result;
    }

    std::optional<Value> translateNestedArrayFold(const Node & node, Scope & scope)
    {
        const auto lambda = tryGetLambda(node.children.at(0), &scope);
        if (!lambda || !isSupportedType(node.result_type))
            return {};
        const auto accumulator = translate(node.children.back(), scope);
        if (!accumulator || accumulator->is_mapped)
            return {};
        return translateFold(node, *lambda, *accumulator, &scope);
    }

    /// `einsum` of tensors without additional dimensions.
    std::optional<Value> translateProduct(const Node & node, Scope & scope)
    {
        ColumnsWithTypeAndName arguments;
        for (const auto * child : node.children)
        {
            auto constant = tryGetConstant(child, &scope);
            ColumnPtr column = constant ? constant->column : nullptr;
            if (column && !isColumnConst(*column))
                column = ColumnConst::create(column->cut(0, 1), 1);
            arguments.emplace_back(std::move(column), child->result_type, child->result_name);
        }
        auto operation = getElementType(node.result_type) == element_type
            ? tryGetTensorOperation(node.function_base->getName(), arguments, node.result_type, loop != nullptr) : std::nullopt;
        if (!operation)
            return {};
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            const auto operand = translate(node.children[i], scope);
            if (!operand || operand->is_mapped)
                return {};
            operation->operands.push_back(operand->number);
        }
        return addOperation(std::move(*operation), /*is_mapped=*/ false);
    }

    static constexpr Int64 max_integer = std::numeric_limits<UInt32>::max();

    const TypeIndex element_type;
    /// Null in `tryTranslateLoop`, which goes by the types.
    const GetShape * get_shape;
    TensorFunction function;
    /// Not null in `tryTranslateLoop`.
    TensorLoop * loop = nullptr;
    UnorderedMapWithMemoryTracking<const Node *, Value> captured_operands;
    /// By the number of the operand, the number of the operation that converts it.
    UnorderedMapWithMemoryTracking<size_t, size_t> converted_operands;
    /// The operands that are numbers of a type that is rounded in the graph.
    UnorderedSetWithMemoryTracking<size_t> inexact_operands;
    MapWithMemoryTracking<std::pair<const IColumn *, size_t>, Value> constant_values;
    /// By the number and the sizes.
    MapWithMemoryTracking<std::pair<Float64, Sizes>, std::optional<Value>> filled_values;
    UnorderedMapWithMemoryTracking<String, size_t> numbers_of_operations;
};

bool isCast(const Node & node)
{
    return node.function_base->getName() == "CAST" || node.function_base->getName() == "_CAST";
}

/// A function for which the types do not tell that its result is a tensor, for example, `minus`, which returns an `Array` for `FixedArray`.
std::optional<TensorFunction> tryGetFunctionByShapes(const Node & node, const GetShape & get_shape)
{
    const String & name = node.function_base->getName();
    const bool is_einsum = name == "einsum";
    const bool is_cast = isCast(node);
    const bool is_sum = name == "arraySum";
    const std::string_view elementwise = tryGetElementwiseTensorOperation(name);
    if (!is_einsum && !is_cast && !is_sum && elementwise.empty())
        return {};
    if (is_cast ? !isTensorType(node.result_type) : !is_sum && !TensorLayout::isSupportedElementType(getElementType(node.result_type)))
        return {};
    if (!is_einsum && !is_sum && getRank(node.result_type) == 0)
        return {};

    TensorFunction function;
    TypeIndex element_type = any_element_type;
    VectorWithMemoryTracking<TensorShape> shapes;
    std::optional<Sizes> sizes;
    bool has_same_sizes = true;
    ColumnsWithTypeAndName arguments;
    if (is_einsum)
        arguments.emplace_back(node.children.at(0)->column, node.children[0]->result_type, node.children[0]->result_name);
    for (size_t i = is_einsum ? 1 : 0; i < (is_cast ? 1 : node.children.size()); ++i)
    {
        const auto shape = get_shape(node.children[i]);
        if (!shape)
            return {};
        function.operands.push_back(node.children[i]);
        shapes.push_back(*shape);
        if (shape->sizes.empty())
            continue;
        if (!LambdaTranslator::mergeElementType(element_type, shape->element_type))
            return {};
        has_same_sizes &= !sizes || *sizes == shape->sizes;
        sizes = shape->sizes;
    }
    if (element_type == any_element_type || !LambdaTranslator::chooseElementType(element_type, node, /*moves_integers=*/ false))
        return {};
    /// The operands and, for integers, the results of their conversion.
    VectorWithMemoryTracking<size_t> numbers;
    for (size_t i = 0; i < shapes.size(); ++i)
    {
        numbers.push_back(i);
        if (!shapes[i].sizes.empty())
        {
            if (isConvertedElementType(shapes[i].element_type))
            {
                numbers.back() = function.operands.size() + function.operations.size();
                function.operations.push_back(LambdaTranslator::makeConversion(i, element_type));
            }
            shapes[i].element_type = element_type;
        }
        const auto * operand = function.operands[i];
        arguments.emplace_back(nullptr, shapes[i].sizes.empty() ? operand->result_type : makeTensorType(shapes[i]), operand->result_name);
    }

    std::optional<TensorOperation> operation;
    if (is_einsum)
    {
        operation = tryGetTensorOperation(name, arguments, makeTensorType({.element_type = element_type, .sizes = {}}));
        if (!operation)
            return {};
        sizes = Sizes{};
        for (size_t index : getEinsumSpec(*operation).output)
            sizes->push_back(getEinsumSizes(*operation)[index]);
    }
    else if (is_sum)
    {
        operation = sizes->size() == 1 && LambdaTranslator::isExactSumOf(node.children[0]->result_type, sizes->at(0), element_type)
            ? tryGetTensorSum(*sizes) : std::nullopt;
        if (!operation)
            return {};
        sizes = Sizes{};
    }
    else if (is_cast)
    {
        /// It does nothing in the graph, so it is only worth one if it is between other functions.
        if (element_type != getElementType(node.result_type) || *sizes != getSizes(node.result_type))
            return {};
        if (!function.operations.empty())
        {
            function.shape = {.element_type = element_type, .sizes = std::move(*sizes)};
            return function;
        }
        operation.emplace().expression = fmt::format("(reshape $0 {})", fmt::join(*sizes, " "));
        function.is_cast = true;
    }
    else
    {
        /// Different sizes are an error, which the function reports.
        if (!has_same_sizes)
            return {};
        operation.emplace().name = elementwise;
    }
    operation->operands = std::move(numbers);
    function.operations.push_back(std::move(*operation));
    function.shape = {.element_type = element_type, .sizes = std::move(*sizes)};
    return function;
}

std::optional<TensorFunction> tryGetFunction(const Node & node, const GetShape & get_shape)
{
    /// A node with a column is a constant that has already been computed.
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
        return {};
    const String name = node.function_base->getName();
    if (const auto * filter = LambdaTranslator::tryGetFilter(node))
        return LambdaTranslator::tryTranslateMap(node, get_shape, filter);
    if (name == "arrayMap" || (LambdaTranslator::isReduction(name) && node.children.size() > 1) || LambdaTranslator::isSelectionByLambda(node))
        return LambdaTranslator::tryTranslateMap(node, get_shape);
    if (name == "arrayFold")
        return LambdaTranslator::tryTranslateFold(node, get_shape);
    if (LambdaTranslator::isTranslatedCall(node))
        return LambdaTranslator::tryTranslateCall(node, get_shape);

    ColumnsWithTypeAndName arguments;
    for (const auto * child : node.children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);
    auto operation = tryGetTensorOperation(name, arguments, node.result_type);
    if (!operation)
        return tryGetFunctionByShapes(node, get_shape);

    /// The subscripts of `einsum` are a part of the operation.
    TensorFunction function;
    function.operands.assign(node.children.begin() + (operation->einsum ? 1 : 0), node.children.end());
    for (size_t i = 0; i < function.operands.size(); ++i)
        operation->operands.push_back(i);
    function.operations.push_back(std::move(*operation));
    function.shape = {.element_type = getElementType(node.result_type), .sizes = getSizes(node.result_type)};
    if (isConvertedElementType(function.shape.element_type) && !LambdaTranslator::onlyMovesElements(function, get_shape))
        return {};
    return function;
}

/// The functions of tensors among the nodes. Their shapes follow from those of the functions whose results they use.
class TensorFunctions
{
public:
    /// With `only_if_faster`, the functions that are faster on their own are not included. `get_shape_of_column` returns the shape of a node
    /// that is an `Array` of elements of tensors and not a function of tensors. Without it, such nodes have no shape.
    explicit TensorFunctions(bool only_if_faster_, GetShape get_shape_of_column_ = {})
        : only_if_faster(only_if_faster_), get_shape_of_column(std::move(get_shape_of_column_)) { }

    /// Null if it is not a function of tensors.
    const TensorFunction * get(const Node * node)
    {
        auto it = functions.find(node);
        if (it == functions.end())
        {
            checkStackSize();
            auto function = tryGetFunction(*node, get_shape);
            if (only_if_faster && function && LambdaTranslator::isDistance(node->function_base->getName())
                && getShape(node->children[0])->sizes[0] < min_size_of_vectors_for_graph)
                function.reset();
            it = functions.emplace(node, std::move(function)).first;
        }
        return it->second ? &*it->second : nullptr;
    }

    /// The type that a graph with elements of `element_type` takes for the node. An `Array` whose shape is known is a `FixedArray` there.
    DataTypePtr getOperandType(const Node * node, TypeIndex element_type)
    {
        auto shape = getShape(node);
        if (!shape || shape->sizes.empty())
            return node->result_type;
        if (shape->element_type == any_element_type)
            shape->element_type = element_type;
        return makeTensorType(*shape);
    }

    std::optional<TensorShape> getShape(const Node * node)
    {
        node = node->getWithoutAlias();
        const auto & type = node->result_type;
        if (isTensorType(type))
            return tryGetTensorShape(type);
        if (const auto * function = get(node))
            return function->shape;
        if (isTensorInputType(type))
            return tryGetTensorShape(type);
        if (isNativeNumber(type))
            return TensorShape{.element_type = type->getTypeId(), .sizes = {}};
        if (!node->column && get_shape_of_column && isArrayOfElements(type))
            return get_shape_of_column(node);
        if (!node->column || !isArrayOfNumbers(type))
            return {};
        auto sizes = tryGetSizesOfConstant(*node->column);
        if (!sizes || !isTensorType(makeTensorType({.element_type = TypeIndex::Float64, .sizes = *sizes})))
            return {};
        return TensorShape{.element_type = any_element_type, .sizes = std::move(*sizes)};
    }

private:
    const bool only_if_faster;
    const GetShape get_shape_of_column;
    const GetShape get_shape = [this](const Node * node) { return getShape(node); };
    UnorderedMapWithMemoryTracking<const Node *, std::optional<TensorFunction>> functions;
};

/// The result is an array of `Float64`, while the graph computes `Float32`. It has to be computed as usual if something else than the
/// graph uses it.
bool isWidened(const Node & node, const TensorFunction & function)
{
    if (function.shape.sizes.empty())
        return false;
    /// Integers are not rounded.
    if (isNativeInteger(getRankAndElement(node.result_type).second->getPtr()))
        return false;
    return getElementType(node.result_type) != function.shape.element_type;
}

/// Children go before their parents. `is_leaf` nodes are included, but their children are not visited.
template <typename IsLeaf, typename GetChildren>
void appendInPostOrder(
    const Node * root,
    UnorderedSetWithMemoryTracking<const Node *> & visited,
    NodeRawConstPtrs & result,
    IsLeaf && is_leaf,
    GetChildren && get_children)
{
    if (!visited.insert(root).second)
        return;
    std::stack<std::pair<const Node *, size_t>> stack;
    stack.emplace(root, 0);
    while (!stack.empty())
    {
        auto & [node, next_child] = stack.top();
        const NodeRawConstPtrs & children = get_children(node);
        if (!is_leaf(node) && next_child < children.size())
        {
            const auto * child = children[next_child++]->getWithoutAlias();
            if (visited.insert(child).second)
                stack.emplace(child, 0);
            continue;
        }
        result.push_back(node);
        stack.pop();
    }
}

/// `root` and the functions whose results it uses as one function. `get_function` returns nullptr for the nodes that stay operands.
template <typename GetFunction>
TensorFunction combineFunctions(const Node * root, GetFunction && get_function)
{
    UnorderedSetWithMemoryTracking<const Node *> visited;
    NodeRawConstPtrs combined_nodes;
    appendInPostOrder(
        root, visited, combined_nodes,
        [&](const Node * node) { return !get_function(node); },
        [&](const Node * node) -> const NodeRawConstPtrs &
        {
            const TensorFunction * function = get_function(node);
            return function ? function->operands : node->children;
        });

    /// The arguments have the first numbers.
    std::ranges::stable_partition(combined_nodes, [&](const Node * node) { return !get_function(node); });
    UnorderedMapWithMemoryTracking<const Node *, size_t> numbers;
    TensorFunction result;
    for (const auto * node : combined_nodes)
    {
        const TensorFunction * function = get_function(node);
        if (!function)
        {
            numbers.emplace(node, result.operands.size());
            result.operands.push_back(node);
            continue;
        }
        const auto & operands = function->operands;
        const size_t first_result = result.operands.size() + result.operations.size();
        for (auto operation : function->operations)
        {
            for (auto & operand : operation.operands)
                operand = operand < operands.size() ? numbers.at(operands[operand]->getWithoutAlias())
                                                    : first_result + operand - operands.size();
            result.operations.push_back(std::move(operation));
        }
        if (node == root)
        {
            result.shape = function->shape;
            result.is_loop = function->is_loop;
        }
        /// The last operation gives the result.
        numbers.emplace(node, result.operands.size() + result.operations.size() - 1);
    }
    return result;
}

/// Whether the function can be in a graph that computes with elements of `element_type`. Integers are converted after they are moved.
bool canBeInGraph(const TensorFunction & function, TypeIndex element_type)
{
    return function.shape.element_type == element_type || isConvertedElementType(function.shape.element_type);
}

/// Whether the function can be the last one of a graph, whose result is needed on its own.
bool canGiveResult(const Node & node, const TensorFunction & function)
{
    return TensorLayout::isSupportedElementType(function.shape.element_type) && !isWidened(node, function);
}

/// `root` and all functions of tensors with elements of the same type whose results it uses. The operands are other nodes.
std::optional<TensorFunction> tryCombineAll(TensorFunctions & functions, const Node * root)
{
    const auto * root_function = functions.get(root);
    if (!root_function || !canGiveResult(*root, *root_function))
        return {};
    auto result = combineFunctions(root, [&](const Node * other) -> const TensorFunction *
    {
        const auto * function = functions.get(other);
        return function && canBeInGraph(*function, root_function->shape.element_type) ? function : nullptr;
    });
    return result.operands.empty() ? std::nullopt : std::optional(std::move(result));
}

/// The same elements as `FixedArray`, without a copy, and the sizes. Null if the arrays have different sizes, or if they are empty.
ColumnPtr tryConvertToFixedArrays(const ColumnPtr & column, Sizes & sizes)
{
    if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(column.get()))
    {
        sizes.push_back(fixed_array->getArraySize());
        const ColumnPtr data = tryConvertToFixedArrays(fixed_array->getDataPtr(), sizes);
        return data ? ColumnFixedArray::create(data, fixed_array->getArraySize()) : nullptr;
    }
    const auto * array = typeid_cast<const ColumnArray *>(column.get());
    if (!array)
        return column;
    const auto & offsets = array->getOffsets();
    const UInt64 size = offsets.empty() ? 0 : offsets[0];
    if (size == 0)
        return nullptr;
    UInt64 num_different = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
        num_different += offsets[i] != (i + 1) * size;
    if (num_different != 0)
        return nullptr;
    sizes.push_back(size);
    const ColumnPtr data = tryConvertToFixedArrays(array->getDataPtr(), sizes);
    return data ? ColumnFixedArray::create(data, size) : nullptr;
}

/** Functions of columns of `Array` as one graph. The graph depends on the sizes of the arrays, which are known only for each block.
  * If the rows of a block have arrays of different sizes, or the functions are not a graph for these sizes, they are computed as usual.
  */
class FunctionTensorGraphOfArrays final : public IFunction, public ITensorEngineFunction
{
public:
    /// `expression_` is the result of `cloneForArguments`. `graph_text_` is for sizes that were assumed.
    FunctionTensorGraphOfArrays(ActionsDAG expression_, String graph_text_)
        : expression(std::move(expression_)), graph_text(std::move(graph_text_)), functions(expression.clone(), ExpressionActionsSettings{})
    {
    }

    String getName() const override { return "tensorGraph"; }
    size_t getNumberOfArguments() const override { return expression.getInputs().size(); }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool useDefaultImplementationForReplicatedColumns() const override { return false; }
    bool useDefaultImplementationForFixedArray() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    DataTypePtr getReturnTypeImpl(const DataTypes & /*arguments*/) const override { return getRoot()->result_type; }
    String getGraphText() const override { return graph_text; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        ColumnsWithTypeAndName tensors = arguments;
        ShapesOfArguments shapes(arguments.size());
        bool have_same_sizes = true;
        for (size_t i = 0; i < arguments.size() && have_same_sizes; ++i)
        {
            if (!isArrayOfElements(arguments[i].type))
                continue;
            tensors[i].column = arguments[i].column->convertToFullColumnIfReplicated();
            const auto * constant = typeid_cast<const ColumnConst *>(tensors[i].column.get());
            auto & shape = shapes[i].emplace(TensorShape{.element_type = tryGetTensorShape(arguments[i].type)->element_type, .sizes = {}});
            ColumnPtr converted = tryConvertToFixedArrays(constant ? constant->getDataColumnPtr() : tensors[i].column, shape.sizes);
            tensors[i].type = converted ? makeTensorType(shape) : nullptr;
            have_same_sizes = converted && isTensorInputType(tensors[i].type);
            if (have_same_sizes)
                tensors[i].column = constant ? ColumnConst::create(converted, input_rows_count) : converted;
        }

        if (have_same_sizes)
        {
            if (const auto graph = getGraph(tensors, shapes))
            {
                ColumnsWithTypeAndName operands;
                for (const auto & operand : graph->operands)
                {
                    operands.push_back(operand.argument ? tensors[*operand.argument] : operand.constant);
                    if (!operand.argument)
                        operands.back().column = operand.constant.column->cloneResized(input_rows_count);
                }
                return graph->function->execute(operands, result_type, input_rows_count, /*dry_run=*/ false);
            }
        }

        Block block;
        for (size_t i = 0; i < arguments.size(); ++i)
            block.insert({arguments[i].column, arguments[i].type, toString(i)});
        size_t num_rows = input_rows_count;
        functions.execute(block, num_rows);
        return block.getByName("result").column->convertToFullColumnIfConst();
    }

private:
    using ShapesOfArguments = VectorWithMemoryTracking<std::optional<TensorShape>>;

    struct Graph
    {
        struct Operand
        {
            std::optional<size_t> argument;
            ColumnWithTypeAndName constant;
        };
        VectorWithMemoryTracking<Operand> operands;
        FunctionBasePtr function;
    };
    using GraphPtr = std::shared_ptr<const Graph>;

    /// More combinations of sizes are not kept.
    static constexpr size_t max_graphs = 100;

    const Node * getRoot() const { return expression.getOutputs().at(0); }

    /// Null if the functions are not one graph for these sizes.
    GraphPtr getGraph(const ColumnsWithTypeAndName & tensors, const ShapesOfArguments & shapes) const
    {
        VectorWithMemoryTracking<Sizes> key;
        for (const auto & shape : shapes)
            key.push_back(shape ? shape->sizes : Sizes{});
        std::lock_guard lock(mutex);
        if (const auto it = graphs.find(key); it != graphs.end())
            return it->second;
        if (graphs.size() >= max_graphs)
            graphs.clear();
        auto graph = createGraph(tensors, shapes);
        graphs.emplace(std::move(key), graph);
        return graph;
    }

    GraphPtr createGraph(const ColumnsWithTypeAndName & tensors, const ShapesOfArguments & shapes) const
    {
        UnorderedMapWithMemoryTracking<const Node *, size_t> numbers;
        for (const auto * input : expression.getInputs())
            numbers.emplace(input, numbers.size());
        TensorFunctions tensor_functions(/*only_if_faster=*/ true, [&](const Node * node) -> std::optional<TensorShape>
        {
            const auto it = numbers.find(node);
            return it != numbers.end() ? shapes[it->second] : std::nullopt;
        });
        auto combined = tryCombineAll(tensor_functions, getRoot());
        if (!combined)
            return nullptr;

        auto graph = std::make_shared<Graph>();
        ColumnsWithTypeAndName arguments;
        DataTypes tensor_types;
        for (const auto * operand : combined->operands)
        {
            auto & result = graph->operands.emplace_back();
            tensor_types.push_back(tensor_functions.getOperandType(operand, combined->shape.element_type));
            if (const auto it = numbers.find(operand); it != numbers.end())
            {
                result.argument = it->second;
                arguments.emplace_back(nullptr, tensors[it->second].type, operand->result_name);
            }
            else if (operand->column)
            {
                result.constant = {operand->column, operand->result_type, operand->result_name};
                arguments.push_back(result.constant);
            }
            else
                return nullptr;
        }
        graph->function = createTensorGraphFunction(
            std::move(combined->operations), arguments, tensor_types, makeTensorType(combined->shape), getRoot()->result_type);
        return graph;
    }

    const ActionsDAG expression;
    const String graph_text;
    const ExpressionActions functions;

    mutable std::mutex mutex;
    mutable MapWithMemoryTracking<VectorWithMemoryTracking<Sizes>, GraphPtr> graphs TSA_GUARDED_BY(mutex);
};

/// The assumed size of the arrays whose sizes are not known yet: usually they are used together with the constants and columns of a known
/// size in the same expression.
UInt64 getAssumedSize(const ActionsDAG::Nodes & nodes)
{
    static constexpr UInt64 default_size = 1024;
    UInt64 result = 0;
    for (const auto & node : nodes)
    {
        std::optional<Sizes> sizes;
        if (isTensorType(node.result_type))
            sizes = getSizes(node.result_type);
        else if (node.column && isArrayOfNumbers(node.result_type))
            sizes = tryGetSizesOfConstant(*node.column);
        if (sizes && !sizes->empty())
            result = std::max(result, sizes->back());
    }
    return result ? result : default_size;
}

}

ActionsDAG ActionsDAG::cloneForArguments(
    const Node & root, const std::function<bool(const Node &)> & is_argument, NodeRawConstPtrs & arguments)
{
    ActionsDAG result;
    UnorderedMapWithMemoryTracking<const Node *, const Node *> copies;
    const std::function<const Node *(const Node *)> copy = [&](const Node * node)
    {
        checkStackSize();
        node = node->getWithoutAlias();
        if (const auto it = copies.find(node); it != copies.end())
            return it->second;
        const Node * copied = nullptr;
        if (!node->column && is_argument(*node))
        {
            copied = &result.addInput(toString(arguments.size()), node->result_type);
            arguments.push_back(node);
        }
        else
        {
            Node new_node = *node;
            for (auto & child : new_node.children)
                child = copy(child);
            copied = &result.nodes.emplace_back(std::move(new_node));
        }
        copies.emplace(node, copied);
        return copied;
    };
    copy(&root);
    /// The last one is the root.
    result.nodes.back().result_name = "result";
    result.outputs.push_back(&result.nodes.back());
    return result;
}

std::optional<TensorFunction> tryGetTensorFunction(const ActionsDAG::Node & node)
{
    TensorFunctions functions(/*only_if_faster=*/ false);
    auto result = tryCombineAll(functions, &node);
    if (!result)
        return {};
    for (const auto * operand : result->operands)
        result->operand_types.push_back(functions.getOperandType(operand, result->shape.element_type));
    return result;
}

/// `arrayFold` with a tuple as the accumulator. If only one element of the result is used, the others are not copied from the device.
void ActionsDAG::fuseTensorLoops(std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    UnorderedMapWithMemoryTracking<const Node *, size_t> num_uses;
    for (const auto * output : outputs)
        ++num_uses[output->getWithoutAlias()];
    for (const auto & node : nodes)
        if (node.type != ActionType::ALIAS)
            for (const auto * child : node.children)
                ++num_uses[child->getWithoutAlias()];

    const auto is_fold = [](const Node & node)
    { return node.type == ActionType::FUNCTION && !node.column && node.function_base->getName() == "arrayFold"; };

    UnorderedSetWithMemoryTracking<const Node *> replaced_folds;
    bool is_fused = false;
    const auto replace = [&](Node & node, const Node & fold, std::optional<size_t> result_state)
    {
        auto function = LambdaTranslator::tryTranslateLoop(fold, result_state);
        if (!function)
            return;
        ColumnsWithTypeAndName arguments;
        for (const auto * operand : function->operands)
            arguments.emplace_back(operand->column, operand->result_type, operand->result_name);
        auto loop = createTensorLoopFunction(
            std::move(function->operations), std::move(function->loop), function->num_arrays, arguments, node.result_type);

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = loop->prepare(arguments);
        node.function_base = std::move(loop);
        node.children = std::move(function->operands);
        replaced_folds.insert(&fold);
        is_fused = true;
    };

    for (auto & node : nodes)
    {
        const auto element = tryGetTupleElement(node);
        if (!element)
            continue;
        const auto * fold = node.children[0]->getWithoutAlias();
        if (is_fold(*fold) && num_uses[fold] == 1)
            replace(node, *fold, element);
    }
    for (auto & node : nodes)
        if (is_fold(node) && !replaced_folds.contains(&node))
            replace(node, node, {});

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

/** The functions are divided into groups, each of which becomes one function. A function belongs to the group of the functions that use
  * its result if they all are in one group. Otherwise, its result is needed on its own, so it is the last function of its own group.
  * So nothing is computed twice.
  */
void ActionsDAG::fuseTensorFunctions(
    bool with_arrays, const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes, std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    fuseTensorLoops(unfused_actions_dag);

    GetShape get_assumed_shape;
    if (with_arrays)
        get_assumed_shape = [assumed_size = getAssumedSize(nodes)](const Node * node) -> std::optional<TensorShape>
        {
            auto shape = tryGetTensorShape(node->result_type);
            std::ranges::replace(shape->sizes, TensorShape::UNKNOWN_SIZE, assumed_size);
            /// There is no `FixedArray` of so many elements.
            UInt64 num_elements = 1;
            for (UInt64 size : shape->sizes)
                if (common::mulOverflow(num_elements, size, num_elements) || num_elements > TensorLayout::MAX_VALUE_BYTES)
                    return {};
            return isTensorInputType(makeTensorType(*shape)) ? shape : std::nullopt;
        };
    TensorFunctions functions(/*only_if_faster=*/ true, get_assumed_shape);
    size_t num_functions = 0;
    for (const auto & node : nodes)
        if (const auto * function = functions.get(&node))
            num_functions += function->is_loop ? 2 : 1;
    if (num_functions < 2)
        return;

    NodeRawConstPtrs ordered_nodes;
    {
        UnorderedSetWithMemoryTracking<const Node *> visited;
        for (const auto & node : nodes)
            if (node.type != ActionType::ALIAS)
                appendInPostOrder(
                    &node, visited, ordered_nodes,
                    [](const Node *) { return false; },
                    [](const Node * parent) -> const NodeRawConstPtrs & { return parent->children; });
    }

    /// For each function, the last function of its group. Null if there is no group that could include the function.
    UnorderedMapWithMemoryTracking<const Node *, const Node *> groups;
    /// Whether all functions that use the node are translated together with it, for example, a lambda function, or `arrayFilter` in
    /// `arraySum`. Its arguments are then operands of these functions.
    UnorderedMapWithMemoryTracking<const Node *, bool> is_part_of_functions;
    for (const auto * output : outputs)
    {
        groups[output->getWithoutAlias()] = nullptr;
        is_part_of_functions[output->getWithoutAlias()] = false;
    }

    UnorderedMapWithMemoryTracking<const Node *, size_t> group_sizes;
    for (const auto * node : std::views::reverse(ordered_nodes))
    {
        /// All functions that use the result have been visited.
        const Node * group = nullptr;
        const auto * function = functions.get(node);
        if (function)
        {
            auto & node_group = groups[node];
            /// Only functions with elements of the same type can be in one graph.
            if (node_group && !canBeInGraph(*function, functions.get(node_group)->shape.element_type))
                node_group = nullptr;
            if (!node_group && canGiveResult(*node, *function))
                node_group = node;
            group = node_group;
            /// A loop is worth a graph also on its own.
            if (group)
                group_sizes[group] += function->is_loop ? 2 : (function->is_cast ? 0 : 1);
        }

        if (const auto it = is_part_of_functions.find(node); it != is_part_of_functions.end() && it->second)
            continue;

        UnorderedSetWithMemoryTracking<const Node *> used_nodes;
        if (group)
            for (const auto * operand : function->operands)
                used_nodes.insert(operand->getWithoutAlias());
        for (const auto * child_or_alias : node->children)
        {
            const auto * child = child_or_alias->getWithoutAlias();
            const bool is_part = group && !used_nodes.contains(child);
            const auto [it, inserted] = is_part_of_functions.emplace(child, is_part);
            it->second &= is_part;
            if (!is_part)
                used_nodes.insert(child);
            else
                groups[child] = nullptr;
        }
        for (const auto * child : used_nodes)
        {
            /// A function that is skipped for some rows must not be computed for all of them.
            const bool can_be_in_group = group && (!lazy_executed_nodes.contains(child) || lazy_executed_nodes.contains(group));
            const auto [it, inserted] = groups.emplace(child, can_be_in_group ? group : nullptr);
            if (!inserted && (!can_be_in_group || it->second != group))
                it->second = nullptr;
        }
    }

    bool is_fused = false;
    for (auto & node : nodes)
    {
        const auto size = group_sizes.find(&node);
        if (size == group_sizes.end() || size->second < 2)
            continue;

        auto combined = combineFunctions(&node, [&](const Node * other) -> const TensorFunction *
        {
            const auto it = groups.find(other);
            return it != groups.end() && it->second == &node ? functions.get(other) : nullptr;
        });
        /// Everything follows from the shapes.
        if (combined.operands.empty())
            continue;
        ColumnsWithTypeAndName arguments;
        DataTypes tensor_types;
        for (const auto * operand : combined.operands)
        {
            arguments.emplace_back(operand->column, operand->result_type, operand->result_name);
            tensor_types.push_back(functions.getOperandType(operand, combined.shape.element_type));
        }

        auto function = createTensorGraphFunction(
            std::move(combined.operations), arguments, tensor_types, makeTensorType(combined.shape), node.result_type);

        if (std::ranges::any_of(combined.operands, [](const auto * operand) { return !operand->column && isArrayOfElements(operand->result_type); }))
        {
            combined.operands.clear();
            auto expression = cloneForArguments(node, [&](const Node & other)
            {
                const auto group = groups.find(&other);
                const bool is_in_group = group != groups.end() && group->second == &node && functions.get(&other);
                const auto part = is_part_of_functions.find(&other);
                return !is_in_group && (other.type != ActionType::FUNCTION || part == is_part_of_functions.end() || !part->second);
            }, combined.operands);
            arguments.clear();
            for (const auto * operand : combined.operands)
                arguments.emplace_back(nullptr, operand->result_type, operand->result_name);
            const auto * graph = dynamic_cast<const ITensorEngineFunction *>(function.get());
            if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(function.get()))
                graph = dynamic_cast<const ITensorEngineFunction *>(adaptor->getFunction().get());
            function = FunctionToOverloadResolverAdaptor(std::make_shared<FunctionTensorGraphOfArrays>(std::move(expression), graph->getGraphText())).build(arguments);
        }

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = function->prepare(arguments);
        node.function_base = std::move(function);
        node.children = std::move(combined.operands);
        is_fused = true;
    }

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

}

#endif
