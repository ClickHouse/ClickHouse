#include <Interpreters/extractStringValueFilters.h>

#include <Columns/ColumnConst.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>

#include <algorithm>
#include <optional>
#include <unordered_set>

namespace DB
{

namespace
{

using Condition = StringValueFilter::Condition;

/// Conditions extracted for one column, together with the set of DAG nodes that are allowed to read
/// this column: the nodes of the extracted predicates that reference it directly.
/// Any other reader of the column would observe the empty string substituted by the scan before the
/// filter has rejected the row, so the optimization must be disabled for such a column.
/// `conjuncts` are the extracted conjuncts the conditions come from, and the nodes between such a conjunct and its reader.
struct ColumnCandidate
{
    std::vector<Condition> conditions;
    std::unordered_set<const ActionsDAG::Node *> allowed_readers;
    std::unordered_set<const ActionsDAG::Node *> conjuncts;
};

using ConditionsByColumn = std::unordered_map<String, ColumnCandidate>;

/// Too many conditions would make checking values too expensive.
constexpr size_t MAX_CONDITIONS_PER_COLUMN = 8;

const ActionsDAG::Node * skipAliases(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS && node->children.size() == 1)
        node = node->children.front();
    return node;
}

/// Returns the name of the column if the node is an input of type String or Nullable(String).
std::optional<String> tryGetStringInputName(const ActionsDAG::Node * node)
{
    node = skipAliases(node);

    if (node->type != ActionsDAG::ActionType::INPUT)
        return {};

    if (!isString(removeNullable(node->result_type)))
        return {};

    return node->result_name;
}

std::optional<String> tryGetStringOrLowCardinalityInputName(const ActionsDAG::Node * node)
{
    node = skipAliases(node);
    if (node->type != ActionsDAG::ActionType::INPUT || !isString(removeNullable(removeLowCardinality(node->result_type))))
        return {};
    return node->result_name;
}

std::optional<String> tryGetConstString(const ActionsDAG::Node * node)
{
    node = skipAliases(node);

    if (!node->column || !isColumnConst(*node->column))
        return {};

    /// Only a `String` constant, because a `FixedString` one carries its zero padding in the `Field`,
    /// while the comparison itself ignores it: `'hello' = toFixedString('hello', 10)` is true, but the
    /// needle would be the ten-byte `hello\0\0\0\0\0` and would match no value at all.
    if (!isString(removeLowCardinality(removeNullable(node->result_type))))
        return {};

    Field field = (*node->column)[0];
    if (field.getType() != Field::Types::String)
        return {};

    return field.safeGet<String>();
}

/// Parses a LIKE pattern into a list of required fixed substrings. For example, for the pattern
/// `abc%def_xyz` the value must start with `abc`, contain `def` and end with `xyz`. The conditions
/// are necessary but not sufficient for the pattern to match, which is enough for the filter.
/// Returns an empty list if nothing can be extracted (e.g. the pattern is `%` or is malformed).
std::vector<Condition> parseLikePattern(const String & pattern)
{
    std::vector<Condition> res;
    String chunk;
    bool wildcard_before_chunk = false;

    auto flush_chunk = [&](bool wildcard_after_chunk)
    {
        if (!chunk.empty())
        {
            Condition::Type type = Condition::Type::Substring;
            if (!wildcard_before_chunk && !wildcard_after_chunk)
                type = Condition::Type::Equals;
            else if (!wildcard_before_chunk)
                type = Condition::Type::Prefix;
            else if (!wildcard_after_chunk)
                type = Condition::Type::Suffix;
            else
                type = Condition::Type::Substring;

            res.push_back({type, std::move(chunk)});
            chunk = {};
        }
    };

    size_t i = 0;
    while (i < pattern.size())
    {
        char c = pattern[i];
        if (c == '\\')
        {
            /// The pattern is malformed and LIKE itself will throw an exception on it.
            if (i + 1 == pattern.size())
                return {};

            char next = pattern[i + 1];
            if (next == '%' || next == '_' || next == '\\')
            {
                chunk += next;
                i += 2;
            }
            else
            {
                /// For an unknown escape sequence LIKE treats the backslash as a literal character.
                chunk += '\\';
                ++i;
            }
        }
        else if (c == '%' || c == '_')
        {
            flush_chunk(true);
            wildcard_before_chunk = true;
            ++i;
        }
        else
        {
            chunk += c;
            ++i;
        }
    }

    flush_chunk(false);
    return res;
}

/// Returns (column name, needle) for a node of the form `position(column, 'needle')` with a non-empty needle.
std::optional<std::pair<String, String>> tryGetPosition(const ActionsDAG::Node * node)
{
    node = skipAliases(node);

    if (node->type != ActionsDAG::ActionType::FUNCTION || node->function_base->getName() != "position" || node->children.size() != 2)
        return {};

    auto column_name = tryGetStringInputName(node->children[0]);
    auto needle = tryGetConstString(node->children[1]);
    if (!column_name || !needle || needle->empty())
        return {};

    return std::make_pair(*column_name, *needle);
}

}

std::optional<bool> evaluatePositionComparison(
    const String & function_name, const Field & constant, bool position_is_left_argument, UInt64 position_value)
{
    /// Comparisons of `position_value` with the constant.
    bool equals = false;
    bool less = false;
    bool greater = false;

    switch (constant.getType())
    {
        case Field::Types::UInt64:
        {
            UInt64 value = constant.safeGet<UInt64>();
            equals = position_value == value;
            less = position_value < value;
            greater = position_value > value;
            break;
        }
        case Field::Types::Int64:
        {
            Int64 value = constant.safeGet<Int64>();
            equals = value >= 0 && position_value == static_cast<UInt64>(value);
            less = value > 0 && position_value < static_cast<UInt64>(value);
            greater = value < 0 || position_value > static_cast<UInt64>(value);
            break;
        }
        case Field::Types::Float64:
        {
            /// `position_value` is 0 or 1 at the call sites, exactly representable. NaN compares false.
            Float64 value = constant.safeGet<Float64>();
            Float64 position_float = static_cast<Float64>(position_value);
            equals = position_float == value;
            less = position_float < value;
            greater = position_float > value;
            break;
        }
        case Field::Types::Bool:
        {
            UInt64 value = constant.safeGet<bool>();
            equals = position_value == value;
            less = position_value < value;
            greater = position_value > value;
            break;
        }
        default:
            return {};
    }

    if (function_name == "equals")
        return equals;
    if (function_name == "notEquals")
        return !equals;
    if (function_name == "greater")
        return position_is_left_argument ? greater : less;
    if (function_name == "less")
        return position_is_left_argument ? less : greater;
    if (function_name == "greaterOrEquals")
        return position_is_left_argument ? (greater || equals) : (less || equals);
    if (function_name == "lessOrEquals")
        return position_is_left_argument ? (less || equals) : (greater || equals);

    return {};
}

std::optional<bool> evaluatePositionComparisonAtZero(const String & function_name, const Field & constant, bool position_is_left_argument)
{
    return evaluatePositionComparison(function_name, constant, position_is_left_argument, 0);
}

namespace
{

/// A function of a string column and a constant regular expression with a fixed result for a value without a match:
/// `match` returns 0, `extract` returns '', `extractAll`, `extractGroups` and `extractAllGroupsVertical` return [].
/// Every value with a match satisfies `condition`, so it returns that result both for a value that does not and for ''.
struct RegexpReader
{
    enum class Kind : UInt8
    {
        Match,
        Extract,
        ExtractArray,
    };

    const ActionsDAG::Node * node;
    const ActionsDAG::Node * input;
    Kind kind;
    Condition condition;
};

std::optional<RegexpReader> tryGetRegexpReader(const ActionsDAG::Node * node)
{
    node = skipAliases(node);
    if (node->type != ActionsDAG::ActionType::FUNCTION || node->children.size() != 2)
        return {};

    const String & name = node->function_base->getName();
    RegexpReader::Kind kind = RegexpReader::Kind::Match;
    if (name == "extract")
        kind = RegexpReader::Kind::Extract;
    else if (name == "extractAll" || name == "extractGroups" || name == "extractAllGroupsVertical")
        kind = RegexpReader::Kind::ExtractArray;
    else if (name != "match")
        return {};

    const auto * input = skipAliases(node->children[0]);
    auto pattern = tryGetConstString(node->children[1]);
    if (!tryGetStringInputName(input) || !pattern)
        return {};

    auto analysis = OptimizedRegularExpression::analyze(*pattern);
    if (analysis.required_substring.empty())
        return {};

    /// An anchored literal matches at one offset only, which is cheaper to compare at than to search for.
    auto type = Condition::Type::Substring;
    switch (analysis.match_kind)
    {
        case RegexpMatchKind::Prefix:
            type = Condition::Type::Prefix;
            break;
        case RegexpMatchKind::Suffix:
            type = Condition::Type::Suffix;
            break;
        case RegexpMatchKind::Exact:
            type = Condition::Type::Equals;
            break;
        case RegexpMatchKind::General:
        case RegexpMatchKind::Substring:
            break;
    }

    return RegexpReader{node, input, kind, Condition{type, std::move(analysis.required_substring)}};
}

/// The reader of a comparison `argument <op> other` (`other <op> argument` if `!argument_is_left`) that is false
/// for the no-match result: `length(R)` compared so that 0 is rejected, `extract(...) = 'non-empty'` or `extract(...) != ''`.
std::optional<RegexpReader> tryGetRegexpReaderOfComparison(
    const String & name,
    const ActionsDAG::Node * argument,
    const ActionsDAG::Node * other,
    bool argument_is_left,
    const ActionsDAG::Node *& length_node)
{
    argument = skipAliases(argument);
    other = skipAliases(other);
    if (!other->column || !isColumnConst(*other->column))
        return {};

    if (argument->type == ActionsDAG::ActionType::FUNCTION && argument->function_base->getName() == "length"
        && argument->children.size() == 1)
    {
        auto reader = tryGetRegexpReader(argument->children[0]);
        if (!reader || reader->kind == RegexpReader::Kind::Match)
            return {};

        auto result_at_zero = evaluatePositionComparisonAtZero(name, (*other->column)[0], argument_is_left);
        if (!result_at_zero || *result_at_zero)
            return {};

        length_node = argument;
        return reader;
    }

    if (name != "equals" && name != "notEquals")
        return {};

    auto reader = tryGetRegexpReader(argument);
    auto constant = tryGetConstString(other);
    if (!reader || reader->kind != RegexpReader::Kind::Extract || !constant || constant->empty() != (name == "notEquals"))
        return {};

    return reader;
}

/// Extracts the required substring of a regular expression from a conjunct that is false for the no-match result of its
/// reader: `match`, `notEmpty(R)`, `has(R, constant)` for an array, or a comparison above.
/// Returns the column node if the conjunct is recognized.
const ActionsDAG::Node * tryExtractRegexpCondition(const ActionsDAG::Node * atom, ConditionsByColumn & res)
{
    const String & name = atom->function_base->getName();
    std::optional<RegexpReader> reader;
    const ActionsDAG::Node * length_node = nullptr;

    if (name == "match")
    {
        reader = tryGetRegexpReader(atom);
    }
    else if (name == "notEmpty" && atom->children.size() == 1)
    {
        reader = tryGetRegexpReader(atom->children[0]);
        if (reader && reader->kind == RegexpReader::Kind::Match)
            reader.reset();
    }
    else if (name == "has" && atom->children.size() == 2)
    {
        reader = tryGetRegexpReader(atom->children[0]);
        const auto * constant = skipAliases(atom->children[1]);
        if (reader && (reader->kind != RegexpReader::Kind::ExtractArray || !constant->column || !isColumnConst(*constant->column)))
            reader.reset();
    }
    else if (
        (name == "equals" || name == "notEquals" || name == "greater" || name == "less" || name == "greaterOrEquals"
         || name == "lessOrEquals")
        && atom->children.size() == 2)
    {
        for (size_t reader_pos : {0, 1})
        {
            reader = tryGetRegexpReaderOfComparison(
                name, atom->children[reader_pos], atom->children[1 - reader_pos], reader_pos == 0, length_node);
            if (reader)
                break;
        }
    }

    if (!reader)
        return nullptr;

    auto & candidate = res[reader->input->result_name];
    candidate.conditions.push_back(std::move(reader->condition));
    candidate.allowed_readers.insert(reader->node);
    candidate.conjuncts.insert(atom);
    if (length_node)
        candidate.conjuncts.insert(length_node);

    return reader->input;
}

void tryExtractConditionsFromAtom(const ActionsDAG::Node * atom, ConditionsByColumn & res)
{
    if (atom->type != ActionsDAG::ActionType::FUNCTION)
        return;

    if (tryExtractRegexpCondition(atom, res))
        return;

    const String & name = atom->function_base->getName();

    if (name == "like")
    {
        if (atom->children.size() != 2)
            return;

        auto column_name = tryGetStringInputName(atom->children[0]);
        auto pattern = tryGetConstString(atom->children[1]);
        if (!column_name || !pattern)
            return;

        auto conditions = parseLikePattern(*pattern);
        if (conditions.empty())
            return;

        auto & candidate = res[*column_name];
        candidate.conditions.insert(candidate.conditions.end(), conditions.begin(), conditions.end());
        candidate.allowed_readers.insert(atom);
        candidate.conjuncts.insert(atom);
    }
    else if (name == "startsWith" || name == "endsWith")
    {
        if (atom->children.size() != 2)
            return;

        auto column_name = tryGetStringInputName(atom->children[0]);
        auto needle = tryGetConstString(atom->children[1]);
        if (!column_name || !needle || needle->empty())
            return;

        auto type = name == "startsWith" ? Condition::Type::Prefix : Condition::Type::Suffix;
        auto & candidate = res[*column_name];
        candidate.conditions.push_back({type, std::move(*needle)});
        candidate.allowed_readers.insert(atom);
        candidate.conjuncts.insert(atom);
    }
    else if (name == "position")
    {
        /// A `position` result used directly as a condition means it must be non-zero,
        /// i.e. the needle must be present in the value.
        if (auto position = tryGetPosition(atom))
        {
            auto & candidate = res[position->first];
            candidate.conditions.push_back({Condition::Type::Substring, std::move(position->second)});
            candidate.allowed_readers.insert(skipAliases(atom));
            candidate.conjuncts.insert(atom);
        }
    }
    else if (name == "equals" || name == "notEquals" || name == "greater" || name == "less" || name == "greaterOrEquals" || name == "lessOrEquals")
    {
        if (atom->children.size() != 2)
            return;

        if (name == "equals")
        {
            /// Equality with a non-empty constant string.
            for (size_t column_pos : {0, 1})
            {
                auto column_name = tryGetStringInputName(atom->children[column_pos]);
                auto needle = tryGetConstString(atom->children[1 - column_pos]);
                if (column_name && needle && !needle->empty())
                {
                    auto & candidate = res[*column_name];
                    candidate.conditions.push_back({Condition::Type::Equals, std::move(*needle)});
                    candidate.allowed_readers.insert(atom);
                    candidate.conjuncts.insert(atom);
                    return;
                }
            }
        }

        /// A comparison of `position(column, 'needle')` with a constant.
        for (size_t position_pos : {0, 1})
        {
            auto position = tryGetPosition(atom->children[position_pos]);
            if (!position)
                continue;

            const auto * constant_node = skipAliases(atom->children[1 - position_pos]);
            if (!constant_node->column || !isColumnConst(*constant_node->column))
                return;

            Field constant = (*constant_node->column)[0];
            auto result_at_zero = evaluatePositionComparisonAtZero(name, constant, position_pos == 0);
            if (result_at_zero && !*result_at_zero)
            {
                auto & candidate = res[position->first];
                candidate.conditions.push_back({Condition::Type::Substring, std::move(position->second)});
                candidate.allowed_readers.insert(skipAliases(atom->children[position_pos]));
                candidate.conjuncts.insert(atom);
            }
            return;
        }
    }
}

bool filterNodeRejectsEmptyString(const ActionsDAG::Node * filter_node, const String & column_name)
{
    std::vector<const ActionsDAG::Node *> stack;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    stack.push_back(skipAliases(filter_node));
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (node->type != ActionsDAG::ActionType::FUNCTION)
            continue;

        const String & name = node->function_base->getName();
        if (name == "and")
        {
            if (!visited.insert(node).second)
                continue;
            for (const auto * child : node->children)
                stack.push_back(skipAliases(child));
            continue;
        }

        if (name == "notEmpty" && node->children.size() == 1)
        {
            if (tryGetStringOrLowCardinalityInputName(node->children[0]) == column_name)
                return true;
            continue;
        }

        if ((name == "notEquals" || name == "greater" || name == "less") && node->children.size() == 2)
        {
            for (size_t column_pos : {0, 1})
            {
                if ((name == "greater" && column_pos != 0) || (name == "less" && column_pos != 1))
                    continue;
                auto constant = tryGetConstString(node->children[1 - column_pos]);
                if (constant && constant->empty() && tryGetStringOrLowCardinalityInputName(node->children[column_pos]) == column_name)
                    return true;
            }
        }

        /// The conditions of string value filters never match the empty string.
        ConditionsByColumn conditions_by_column;
        tryExtractConditionsFromAtom(node, conditions_by_column);
        auto it = conditions_by_column.find(column_name);
        if (it != conditions_by_column.end() && !it->second.conditions.empty())
            return true;
    }
    return false;
}

}

bool filterRejectsEmptyString(const ActionsDAG & filter_dag, const String & filter_column_name, const String & column_name)
{
    const auto * root = filter_dag.tryFindInOutputs(filter_column_name);
    return root && filterNodeRejectsEmptyString(root, column_name);
}

bool filterRejectsEmptyString(const ActionsDAG & filter_dag, const String & column_name)
{
    const auto & outputs = filter_dag.getOutputs();
    return outputs.size() == 1 && filterNodeRejectsEmptyString(outputs.front(), column_name);
}

bool likePatternHasStringValueFilterConditions(const String & pattern)
{
    return !parseLikePattern(pattern).empty();
}

const ActionsDAG::Node * tryGetRegexpStringValueFilterInput(const ActionsDAG::Node * node)
{
    node = skipAliases(node);
    if (node->type != ActionsDAG::ActionType::FUNCTION)
        return nullptr;

    ConditionsByColumn conditions_by_column;
    return tryExtractRegexpCondition(node, conditions_by_column);
}

StringValueFiltersPtr extractStringValueFilters(
    const ActionsDAG & filter_dag, const String & filter_column_name, const ActionsDAG * row_level_filter)
{
    const auto * root = filter_dag.tryFindInOutputs(filter_column_name);
    if (!root)
        return nullptr;

    /// Flatten the top-level AND chain into atoms, unwrapping aliases.
    /// Only conjuncts can be used: every row not matching a conjunct is filtered out regardless
    /// of the rest of the expression.
    std::vector<const ActionsDAG::Node *> atoms;
    std::unordered_set<const ActionsDAG::Node *> and_nodes;
    std::vector<const ActionsDAG::Node *> stack;
    stack.push_back(skipAliases(root));

    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "and")
        {
            if (!and_nodes.insert(node).second)
                continue;
            for (const auto * child : node->children)
                stack.push_back(skipAliases(child));
            continue;
        }

        atoms.push_back(node);
    }

    ConditionsByColumn conditions_by_column;
    for (const auto * atom : atoms)
        tryExtractConditionsFromAtom(atom, conditions_by_column);

    if (conditions_by_column.empty())
        return nullptr;

    /// The scan substitutes an empty string for every value that does not match the extracted
    /// conditions, and the row is rejected only after the whole filter expression has been evaluated.
    /// Therefore the optimization is correct only if nothing else in this expression reads the column:
    /// any other expression on the same column would be evaluated on the substituted empty string,
    /// which can change the observable behavior, e.g. `PREWHERE throwIf(length(s) = 0) AND s LIKE '%needle%'`
    /// would start throwing on rows that the `LIKE` rejects.
    /// Note that reading the column itself (an output of the expression) is fine: those values are
    /// observed only for the rows that passed the filter, and for them nothing was substituted.
    for (const auto & node : filter_dag.getNodes())
    {
        /// Aliases are transparent: the consumer of the alias is checked instead.
        if (node.type == ActionsDAG::ActionType::ALIAS && node.children.size() == 1)
            continue;

        for (const auto * child : node.children)
        {
            const auto * input = skipAliases(child);
            if (input->type != ActionsDAG::ActionType::INPUT)
                continue;

            auto it = conditions_by_column.find(input->result_name);
            if (it != conditions_by_column.end() && !it->second.allowed_readers.contains(&node))
                it->second.conditions.clear();
        }
    }

    /// With conditions from two or more readers, a value matching one reader but not another is substituted, which flips
    /// the first reader's result. So every node depending on the column must be a part of the conjunction.
    std::unordered_map<const ActionsDAG::Node *, std::vector<const ActionsDAG::Node *>> consumers;
    for (auto & [column_name, candidate] : conditions_by_column)
    {
        if (candidate.conditions.empty() || candidate.allowed_readers.size() < 2)
            continue;

        if (consumers.empty())
            for (const auto & node : filter_dag.getNodes())
                for (const auto * child : node.children)
                    consumers[child].push_back(&node);

        std::vector<const ActionsDAG::Node *> to_visit;
        std::unordered_set<const ActionsDAG::Node *> visited;
        for (const auto & node : filter_dag.getNodes())
        {
            if (node.type == ActionsDAG::ActionType::INPUT && node.result_name == column_name)
            {
                to_visit.push_back(&node);
                visited.insert(&node);
            }
        }

        bool only_conjunction = true;
        while (only_conjunction && !to_visit.empty())
        {
            const auto * node = to_visit.back();
            to_visit.pop_back();

            auto it = consumers.find(node);
            if (it == consumers.end())
                continue;

            for (const auto * consumer : it->second)
            {
                if (!visited.insert(consumer).second)
                    continue;

                if (consumer->type != ActionsDAG::ActionType::ALIAS && !and_nodes.contains(consumer)
                    && !candidate.conjuncts.contains(consumer) && !candidate.allowed_readers.contains(consumer))
                {
                    only_conjunction = false;
                    break;
                }

                to_visit.push_back(consumer);
            }
        }

        if (!only_conjunction)
            candidate.conditions.clear();
    }

    /// The row-level filter (row policy) is a separate expression that the readers evaluate on the
    /// scanned columns before this one, so it observes the substituted values of every row, including
    /// the rows that the extracted conditions reject afterwards. A column it reads in any way
    /// (even only to output it) is therefore excluded.
    if (row_level_filter)
    {
        for (const auto & node : row_level_filter->getNodes())
        {
            if (node.type != ActionsDAG::ActionType::INPUT)
                continue;

            auto it = conditions_by_column.find(node.result_name);
            if (it != conditions_by_column.end())
                it->second.conditions.clear();
        }
    }

    auto filters = std::make_shared<StringValueFilters>();
    for (auto & [column_name, candidate] : conditions_by_column)
    {
        auto & conditions = candidate.conditions;
        if (conditions.empty())
            continue;

        /// Prefer longer needles: they are more selective and cheaper to check.
        std::stable_sort(
            conditions.begin(), conditions.end(),
            [](const auto & lhs, const auto & rhs) { return lhs.needle.size() > rhs.needle.size(); });

        /// Remove duplicates.
        std::vector<Condition> unique_conditions;
        for (auto & condition : conditions)
        {
            bool duplicate = std::any_of(
                unique_conditions.begin(), unique_conditions.end(),
                [&](const auto & other) { return other.type == condition.type && other.needle == condition.needle; });

            if (!duplicate)
                unique_conditions.push_back(std::move(condition));

            if (unique_conditions.size() == MAX_CONDITIONS_PER_COLUMN)
                break;
        }

        filters->emplace(column_name, std::make_shared<StringValueFilter>(std::move(unique_conditions)));
    }

    if (filters->empty())
        return nullptr;

    return filters;
}

}
