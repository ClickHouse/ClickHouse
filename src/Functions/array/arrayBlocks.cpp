#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedArray.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>

#include <ranges>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

using Sizes = VectorWithMemoryTracking<size_t>;

/** `arrayBlocks` and `arraySlidingWindows`: an array of parts of a multidimensional array, with the numbers of the part first.
  * With `K` sizes, the first `K` dimensions are divided, and the others belong to the elements:
  * an image of `(height, width, 3)` becomes `(vertical blocks, horizontal blocks, block height, block width, 3)`.
  * So every part is again an image.
  */
template <bool is_blocks>
class FunctionArrayBlocks final : public IFunction
{
public:
    static constexpr auto name = is_blocks ? "arrayBlocks" : "arraySlidingWindows";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayBlocks>(); }
    String getName() const override { return name; }
    bool isVariadic() const override { return !is_blocks; }
    size_t getNumberOfArguments() const override { return is_blocks ? 2 : 0; }
    bool useDefaultImplementationForConstants() const override { return true; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2}; }
    /// The sizes of the result are known if those of the argument are.
    bool useDefaultImplementationForFixedArray() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!is_blocks && arguments.size() != 2 && arguments.size() != 3)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 2 or 3", name, arguments.size());
        const auto [sizes, steps] = getSizesAndSteps(arguments);

        VectorWithMemoryTracking<DataTypePtr> levels;
        DataTypePtr element = arguments[0].type;
        for (size_t dim = 0; dim < sizes.size(); ++dim)
        {
            levels.push_back(element);
            if (const auto * array = typeid_cast<const DataTypeArray *>(element.get()))
                element = array->getNestedType();
            else if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element.get()))
                element = fixed_array->getNestedType();
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of the first argument of function {}, expected an array of at least {} dimensions, as many as there are sizes",
                    arguments[0].type->getName(), name, sizes.size());
        }

        DataTypePtr result = element;
        for (size_t dim = sizes.size(); dim > 0; --dim)
        {
            if (typeid_cast<const DataTypeFixedArray *>(levels[dim - 1].get()))
                result = make_intrusive<DataTypeFixedArray>(sizes[dim - 1], result);
            else
                result = make_intrusive<DataTypeArray>(result);
        }
        for (size_t dim = sizes.size(); dim > 0; --dim)
        {
            if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(levels[dim - 1].get()))
                result = make_intrusive<DataTypeFixedArray>(
                    getCount(fixed_array->getArraySize(), sizes[dim - 1], steps[dim - 1]), result, fixed_array->getDimensionName());
            else
                result = make_intrusive<DataTypeArray>(result);
        }
        return result;
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        const auto [sizes, steps] = getSizesAndSteps(arguments);
        const size_t num_dims = sizes.size();

        /// For each row, the sizes of the divided dimensions, and the number of the first element. The elements of a row are adjacent.
        Sizes dims(input_rows_count * num_dims);
        Sizes begins(input_rows_count);
        VectorWithMemoryTracking<bool> is_fixed;
        const ColumnPtr full_column = arguments[0].column->convertToFullColumnIfConst();
        const IColumn * data = full_column.get();
        {
            Sizes counts(input_rows_count, 1);
            for (size_t row = 0; row < input_rows_count; ++row)
                begins[row] = row;
            for (size_t dim = 0; dim < num_dims; ++dim)
            {
                if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(data))
                {
                    const size_t size = fixed_array->getArraySize();
                    for (size_t row = 0; row < input_rows_count; ++row)
                    {
                        dims[row * num_dims + dim] = size;
                        begins[row] *= size;
                        counts[row] *= size;
                    }
                    data = &fixed_array->getData();
                    is_fixed.push_back(true);
                    continue;
                }
                const auto * array = typeid_cast<const ColumnArray *>(data);
                if (!array)
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of the first argument of function {}", data->getName(), name);
                const auto & offsets = array->getOffsets();
                for (size_t row = 0; row < input_rows_count; ++row)
                {
                    const ssize_t begin = begins[row];
                    const size_t size = counts[row] ? offsets[begin] - offsets[begin - 1] : 0;
                    for (size_t i = 1; i < counts[row]; ++i)
                        if (offsets[begin + i] - offsets[begin + i - 1] != size)
                            throw Exception(
                                ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                                "The arrays inside the first argument of function {} must have equal sizes, but there are arrays of size {} and {}",
                                name, size, offsets[begin + i] - offsets[begin + i - 1]);
                    dims[row * num_dims + dim] = size;
                    begins[row] = offsets[begin - 1];
                    counts[row] *= size;
                }
                data = &array->getData();
                is_fixed.push_back(false);
            }
        }

        /// The dimensions that are not divided are a part of the elements.
        Sizes element_dims;
        size_t element_size = 1;
        while (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(data))
        {
            element_dims.push_back(fixed_array->getArraySize());
            element_size *= fixed_array->getArraySize();
            data = &fixed_array->getData();
        }

        size_t part_size = element_size;
        bool is_overflow = false;
        for (size_t size : sizes)
            is_overflow |= common::mulOverflow(part_size, size, part_size);
        Sizes counts(dims.size());
        size_t num_result_elements = 0;
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            size_t num_elements = part_size;
            for (size_t dim = 0; dim < num_dims; ++dim)
            {
                const size_t i = row * num_dims + dim;
                /// If there are no parts along an outer dimension, there are no arrays inside, whose sizes would have to be checked.
                counts[i] = num_elements == 0 && !is_fixed[dim] ? 0 : getCount(dims[i], sizes[dim], steps[dim]);
                is_overflow |= common::mulOverflow(num_elements, counts[i], num_elements);
            }
            is_overflow |= common::addOverflow(num_result_elements, num_elements, num_result_elements);
        }
        if (is_overflow)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "The result of function {} has too many elements", name);

        auto elements = data->cloneEmpty();
        elements->reserve(num_result_elements);
        for (size_t row = 0; row < input_rows_count; ++row)
            copyParts(*data, *elements, begins[row], &dims[row * num_dims], &counts[row * num_dims], sizes, steps, element_size);

        ColumnPtr result = std::move(elements);
        for (size_t size : element_dims | std::views::reverse)
            result = ColumnFixedArray::create(result, size);
        for (size_t dim = num_dims; dim > 0; --dim)
        {
            const size_t size = sizes[dim - 1];
            if (is_fixed[dim - 1])
            {
                result = ColumnFixedArray::create(result, size);
                continue;
            }
            auto offsets = ColumnArray::ColumnOffsets::create(result->size() / size);
            for (size_t i = 0; i < offsets->size(); ++i)
                offsets->getData()[i] = (i + 1) * size;
            result = ColumnArray::create(result, std::move(offsets));
        }
        for (size_t dim = num_dims; dim > 0; --dim)
        {
            if (is_fixed[dim - 1])
            {
                result = ColumnFixedArray::create(result, counts[dim - 1]);
                continue;
            }
            auto offsets = ColumnArray::ColumnOffsets::create();
            size_t offset = 0;
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                size_t num_arrays = 1;
                for (size_t outer = 0; outer + 1 < dim; ++outer)
                    num_arrays *= counts[row * num_dims + outer];
                for (size_t i = 0; i < num_arrays; ++i)
                    offsets->insertValue(offset += counts[row * num_dims + dim - 1]);
            }
            result = ColumnArray::create(result, std::move(offsets));
        }
        return result;
    }

private:
    /// The number of parts along a dimension.
    static size_t getCount(size_t dim, size_t size, size_t step)
    {
        if constexpr (is_blocks)
        {
            if (dim % size != 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Function {} cannot divide a dimension of size {} into blocks of size {}", name, dim, size);
            return dim / size;
        }
        else
        {
            if (size > dim)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "A window of size {} of function {} exceeds a dimension of size {}", size, name, dim);
            return (dim - size) / step + 1;
        }
    }

    static std::pair<Sizes, Sizes> getSizesAndSteps(const ColumnsWithTypeAndName & arguments)
    {
        Sizes sizes = getPositiveIntegers(arguments[1], "sizes");
        if (is_blocks)
            return {sizes, sizes};
        Sizes steps = arguments.size() > 2 ? getPositiveIntegers(arguments[2], "steps") : Sizes(sizes.size(), 1);
        if (steps.size() != sizes.size())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Function {} has {} sizes, but {} steps", name, sizes.size(), steps.size());
        return {std::move(sizes), std::move(steps)};
    }

    /// A constant integer or array of integers.
    static Sizes getPositiveIntegers(const ColumnWithTypeAndName & argument, std::string_view what)
    {
        const auto * array_type = typeid_cast<const DataTypeArray *>(argument.type.get());
        const DataTypePtr & type = array_type ? array_type->getNestedType() : argument.type;
        const auto * constant = argument.column ? typeid_cast<const ColumnConst *>(argument.column.get()) : nullptr;
        if (!isNativeInteger(type) || !constant)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The {} in function {} must be a constant integer or a constant array of integers, got {}",
                what, name, argument.type->getName());

        const IColumn & column = constant->getDataColumn();
        const IColumn & numbers = array_type ? assert_cast<const ColumnArray &>(column).getData() : column;
        Sizes result;
        for (size_t i = 0; i < numbers.size(); ++i)
        {
            if (WhichDataType(type).isNativeInt() ? numbers.getInt(i) <= 0 : numbers.getUInt(i) == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} in function {} must be positive", what, name);
            result.push_back(numbers.getUInt(i));
        }
        if (result.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} in function {} must not be empty", what, name);
        return result;
    }

    /// The parts of one array, whose first element is `begin`, counted in elements of `element_size` values.
    static void copyParts(
        const IColumn & from, IColumn & to, size_t begin, const size_t * dims, const size_t * counts, const Sizes & sizes, const Sizes & steps,
        size_t element_size)
    {
        const size_t num_dims = sizes.size();
        /// The loops over the parts and then over the lines in a part. The elements of a line are adjacent.
        Sizes loop_sizes(counts, counts + num_dims);
        loop_sizes.insert(loop_sizes.end(), sizes.begin(), sizes.end() - 1);
        if (std::ranges::contains(loop_sizes, 0))
            return;
        Sizes strides(num_dims);
        size_t stride = element_size;
        for (size_t dim = num_dims; dim > 0; --dim)
        {
            strides[dim - 1] = stride;
            stride *= dims[dim - 1];
        }
        Sizes loop_strides;
        for (size_t dim = 0; dim < num_dims; ++dim)
            loop_strides.push_back(strides[dim] * steps[dim]);
        loop_strides.insert(loop_strides.end(), strides.begin(), strides.end() - 1);

        const size_t line_size = sizes.back() * element_size;
        size_t position = begin * element_size;
        Sizes indices(loop_sizes.size());
        while (true)
        {
            to.insertRangeFrom(from, position, line_size);
            size_t loop = loop_sizes.size();
            while (loop > 0)
            {
                position += loop_strides[loop - 1];
                if (++indices[loop - 1] < loop_sizes[loop - 1])
                    break;
                position -= loop_strides[loop - 1] * loop_sizes[loop - 1];
                indices[loop - 1] = 0;
                --loop;
            }
            if (loop == 0)
                return;
        }
    }
};

}

REGISTER_FUNCTION(ArrayBlocks)
{
    const FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    const auto category = FunctionDocumentation::Category::Array;

    factory.registerFunction<FunctionArrayBlocks<true>>(FunctionDocumentation{
        .description = R"(
Divides an array into blocks of equal sizes that do not overlap.

With one size, the first dimension is divided. With several sizes, as many of the first dimensions of a multidimensional array are divided, for
example, the height and the width of an image, and the other dimensions stay inside the elements of the blocks.
An array with the dimensions `[height, width, 3]` and blocks of the sizes `[h, w]` become an array with the dimensions
`[height / h, width / w, h, w, 3]`.

Throws an exception if a dimension is not a multiple of the size of the block.
)",
        .syntax = "arrayBlocks(arr, sizes)",
        .arguments
        = {{"arr", "The array. The arrays inside it must have equal sizes in the dimensions that are divided.", {"Array(T)", "FixedArray(N, T)"}},
           {"sizes", "The size of a block, or an array with its size in each of the first dimensions. Constant.", {"const (U)Int*", "const Array((U)Int*)"}}},
        .returned_value = {"The array of blocks. It is a `FixedArray` if `arr` is.", {"Array(T)", "FixedArray(N, T)"}},
        .examples
        = {{"One dimension", "SELECT arrayBlocks([1, 2, 3, 4, 5, 6], 2) AS res", R"(
┌─res─────────────────┐
│ [[1,2],[3,4],[5,6]] │
└─────────────────────┘
)"},
           {"Two dimensions", "SELECT arrayBlocks([[1, 2, 3, 4], [5, 6, 7, 8]], [2, 2]) AS res", R"(
┌─res─────────────────────────────┐
│ [[[[1,2],[5,6]],[[3,4],[7,8]]]] │
└─────────────────────────────────┘
)"}},
        .introduced_in = introduced_in,
        .category = category});

    factory.registerFunction<FunctionArrayBlocks<false>>(FunctionDocumentation{
        .description = R"(
Returns all windows of the given sizes in an array. They overlap if the step from one window to the next is smaller than the window.

With one size, the windows move along the first dimension, as in [`arrayShingles`](#arrayShingles). With several sizes, they move along as many of
the first dimensions of a multidimensional array, for example, the height and the width of an image, and the other dimensions stay inside the
elements of the windows. The result has the numbers of the window as the first dimensions, and then the dimensions of the window.

Elements at the end that are not enough for another step are not in any window. Throws an exception if a window is larger than the array.
)",
        .syntax = "arraySlidingWindows(arr, sizes[, steps])",
        .arguments
        = {{"arr", "The array. The arrays inside it must have equal sizes in the dimensions along which the windows move.", {"Array(T)", "FixedArray(N, T)"}},
           {"sizes", "The size of a window, or an array with its size in each of the first dimensions. Constant.", {"const (U)Int*", "const Array((U)Int*)"}},
           {"steps", "Optional. The distance between adjacent windows, in the same form as `sizes`. Constant. The default is 1.", {"const (U)Int*", "const Array((U)Int*)"}}},
        .returned_value = {"The array of windows. It is a `FixedArray` if `arr` is.", {"Array(T)", "FixedArray(N, T)"}},
        .examples
        = {{"One dimension", "SELECT arraySlidingWindows([1, 2, 3, 4, 5], 3) AS res", R"(
┌─res───────────────────────┐
│ [[1,2,3],[2,3,4],[3,4,5]] │
└───────────────────────────┘
)"},
           {"With steps", "SELECT arraySlidingWindows([1, 2, 3, 4, 5], 3, 2) AS res", R"(
┌─res───────────────┐
│ [[1,2,3],[3,4,5]] │
└───────────────────┘
)"},
           {"Two dimensions", "SELECT arraySlidingWindows([[1, 2, 3], [4, 5, 6]], [2, 2]) AS res", R"(
┌─res─────────────────────────────┐
│ [[[[1,2],[4,5]],[[2,3],[5,6]]]] │
└─────────────────────────────────┘
)"}},
        .introduced_in = introduced_in,
        .category = category});
}

}
