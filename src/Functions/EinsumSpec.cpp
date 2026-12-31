#include <Functions/EinsumSpec.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>

#include <algorithm>
#include <array>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// The maximum number of different letters in subscripts: a-z and A-Z.
constexpr size_t max_einsum_indices = 52;

namespace
{

/// The numbers of dimensions that `...` stands for in each of the inputs, and the largest one.
struct Ellipses
{
    VectorWithMemoryTracking<size_t> num_dimensions;
    size_t max_dimensions = 0;
    bool is_used = false;
};

Ellipses getEllipses(std::string_view str, std::span<const size_t> ranks)
{
    Ellipses result;
    const std::string_view inputs = str.substr(0, str.find('-'));
    size_t begin = 0;
    while (true)
    {
        const size_t end = std::min(inputs.find(',', begin), inputs.size());
        const std::string_view input = inputs.substr(begin, end - begin);
        const size_t number = result.num_dimensions.size();
        auto & num_dimensions = result.num_dimensions.emplace_back(0);
        if (input.contains('.') && number < ranks.size())
        {
            const size_t num_letters = std::ranges::count_if(input, isAlphaASCII);
            if (ranks[number] < num_letters)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Tensor {} has {} dimensions, but the einsum subscripts '{}' have {} indices for it besides the ellipsis",
                    number + 1, ranks[number], str, num_letters);
            num_dimensions = ranks[number] - num_letters;
            result.is_used = true;
            result.max_dimensions = std::max(result.max_dimensions, num_dimensions);
        }
        if (end == inputs.size())
            break;
        begin = end + 1;
    }

    if (result.num_dimensions.size() != ranks.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "The einsum subscripts '{}' are for {} tensors, but {} tensors are passed", str, result.num_dimensions.size(), ranks.size());
    return result;
}

}

EinsumSpec parseEinsumSpec(std::string_view str, std::span<const size_t> ranks)
{
    const Ellipses ellipses = getEllipses(str, ranks);
    EinsumSpec spec;
    std::array<int, 128> index_of_letter{};
    index_of_letter.fill(-1);
    std::array<size_t, 128> occurrences{};

    auto get_index = [&](char letter)
    {
        auto & index = index_of_letter[static_cast<UInt8>(letter)];
        if (index < 0)
        {
            if (spec.letters.size() - ellipses.max_dimensions == max_einsum_indices)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many different indices in einsum subscripts '{}'", str);
            index = static_cast<int>(spec.letters.size());
            spec.letters.push_back(letter);
        }
        return static_cast<size_t>(index);
    };

    /// The dimensions of `...` are the first indices.
    spec.letters.assign(ellipses.max_dimensions, 0);
    auto add_ellipsis = [&](EinsumSpec::Indices & indices, size_t num_dimensions)
    {
        for (size_t index = ellipses.max_dimensions - num_dimensions; index < ellipses.max_dimensions; ++index)
            indices.push_back(index);
    };

    std::optional<VectorWithMemoryTracking<size_t>> output;
    bool has_ellipsis = false;
    spec.inputs.emplace_back();

    for (size_t pos = 0; pos < str.size(); ++pos)
    {
        char c = str[pos];
        if (isWhitespaceASCII(c))
            continue;

        if (isAlphaASCII(c))
        {
            if (output)
            {
                if (index_of_letter[static_cast<UInt8>(c)] < 0)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Index '{}' in the output of einsum subscripts '{}' does not appear in the inputs", c, str);
                size_t index = get_index(c);
                if (std::find(output->begin(), output->end(), index) != output->end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Index '{}' appears more than once in the output of einsum subscripts '{}'", c, str);
                output->push_back(index);
            }
            else
            {
                spec.inputs.back().push_back(get_index(c));
                ++occurrences[static_cast<UInt8>(c)];
            }
        }
        else if (c == ',' && !output)
        {
            spec.inputs.emplace_back();
            has_ellipsis = false;
        }
        else if (c == '-' && !output && pos + 1 < str.size() && str[pos + 1] == '>')
        {
            output.emplace();
            has_ellipsis = false;
            ++pos;
        }
        else if (str.substr(pos).starts_with("..."))
        {
            if (has_ellipsis)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Einsum subscripts '{}' have more than one ellipsis for a tensor", str);
            if (output && !ellipses.is_used)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Einsum subscripts '{}' have an ellipsis in the output but not in the inputs", str);
            has_ellipsis = true;
            if (output)
                add_ellipsis(*output, ellipses.max_dimensions);
            else
                add_ellipsis(spec.inputs.back(), ellipses.num_dimensions[spec.inputs.size() - 1]);
            pos += 2;
        }
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected character '{}' in einsum subscripts '{}'", c, str);
    }

    if (output)
    {
        if (ellipses.max_dimensions && !has_ellipsis)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Einsum subscripts '{}' have an ellipsis in the inputs but not in the output. Use letters for the dimensions to sum over", str);
        spec.output = std::move(*output);
    }
    else
    {
        add_ellipsis(spec.output, ellipses.max_dimensions);
        /// The implicit output consists of the dimensions of `...` and the indices that appear once, in the alphabetical order.
        VectorWithMemoryTracking<char> once;
        for (char letter : spec.letters)
            if (letter && occurrences[static_cast<UInt8>(letter)] == 1)
                once.push_back(letter);
        std::sort(once.begin(), once.end());
        for (char letter : once)
            spec.output.push_back(static_cast<size_t>(index_of_letter[static_cast<UInt8>(letter)]));
    }

    for (size_t index = 0; index < spec.numIndices(); ++index)
        if (std::find(spec.output.begin(), spec.output.end(), index) == spec.output.end())
            spec.contracted.push_back(index);

    return spec;
}

}
