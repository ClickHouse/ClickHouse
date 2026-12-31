#include <Functions/TensorOperators.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

#include <fmt/format.h>

#include <algorithm>
#include <span>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// A list, or a word if `is_list` is false.
struct Expression
{
    std::string_view word;
    VectorWithMemoryTracking<Expression> items;
    bool is_list = false;
};

Expression parse(std::string_view text)
{
    /// Without recursion: a graph is not deep, but it can be a constant that the user gives.
    VectorWithMemoryTracking<Expression> lists(1);
    for (size_t pos = 0; pos < text.size();)
    {
        const char c = text[pos];
        if (c == '(')
        {
            lists.push_back({.word = {}, .items = {}, .is_list = true});
            ++pos;
        }
        else if (c == ')')
        {
            if (lists.size() < 2)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unbalanced parentheses in a graph of Tensor Engine");
            Expression list = std::move(lists.back());
            lists.pop_back();
            lists.back().items.push_back(std::move(list));
            ++pos;
        }
        else if (c == ' ' || c == '\n' || c == '\t' || c == '\r')
            ++pos;
        else
        {
            const size_t end = std::min(text.find_first_of("() \n\t\r", pos), text.size());
            lists.back().items.push_back({.word = text.substr(pos, end - pos), .items = {}});
            pos = end;
        }
    }
    if (lists.size() != 1 || lists[0].items.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A graph of Tensor Engine must be one expression");
    return std::move(lists[0].items[0]);
}

String format(std::span<const String> operators)
{
    String result;
    for (size_t begin = 0; begin < operators.size();)
    {
        /// The repeated part that covers the most operators.
        size_t best_period = 1;
        size_t best_count = 1;
        for (size_t period = 1; period <= (operators.size() - begin) / 2; ++period)
        {
            size_t end = begin + period;
            while (end < operators.size() && operators[end] == operators[end - period])
                ++end;
            const size_t count = (end - begin) / period;
            if (count > 1 && count * period > best_count * best_period)
            {
                best_period = period;
                best_count = count;
            }
        }

        if (!result.empty())
            result += " → ";
        if (best_count == 1)
            result += operators[begin];
        else if (best_period == 1)
            result += fmt::format("{} × {}", operators[begin], best_count);
        else
            result += fmt::format("({}) × {}", format(operators.subspan(begin, best_period)), best_count);
        begin += best_period * best_count;
    }
    return result;
}

void addOperators(const Expression & expression, VectorWithMemoryTracking<String> & operators)
{
    if (!expression.is_list || expression.items.empty() || expression.items[0].is_list)
        return;

    const auto items = std::span(expression.items).subspan(1);
    const std::string_view name = expression.items[0].word;
    if (name == "graph")
    {
        /// The other items are declarations.
        if (!items.empty())
            addOperators(items.back(), operators);
        return;
    }
    if (name == "let*")
    {
        if (items.empty())
            return;
        for (const auto & binding : items[0].items)
            if (binding.items.size() == 2)
                addOperators(binding.items[1], operators);
        for (const auto & body : items.subspan(1))
            addOperators(body, operators);
        return;
    }
    if (name == "loop")
    {
        /// After the number of steps and the initial states.
        VectorWithMemoryTracking<String> inner;
        for (const auto & body : items.subspan(std::min<size_t>(items.size(), 2)))
            addOperators(body, inner);
        operators.push_back(fmt::format("loop({})", format(inner)));
        return;
    }
    /// The size of a dimension and a number are not computed.
    if (name == "size" || name == "scalar")
        return;
    for (const auto & item : items)
        addOperators(item, operators);
    if (name != "output" && name != "next" && name != "collect" && name != "until")
        operators.emplace_back(name);
}

}

String describeTensorOperators(std::string_view graph)
{
    VectorWithMemoryTracking<String> operators;
    addOperators(parse(graph), operators);
    return format(operators);
}

}
