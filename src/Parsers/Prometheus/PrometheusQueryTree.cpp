#include <Parsers/Prometheus/PrometheusQueryTree.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Core/DecimalFunctions.h>
#include <IO/WriteHelpers.h>
#include <Parsers/Prometheus/PrometheusQueryParsingUtil.h>
#include <base/EnumReflection.h>
#include <base/arithmeticOverflow.h>
#include <fmt/ranges.h>

#include <cmath>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_PROMQL_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{
    using Node = PrometheusQueryTree::Node;

    bool isLegacyLabelName(std::string_view label)
    {
        if (label.empty())
            return false;

        if (!isAlphaASCII(label.front()) && label.front() != '_')
            return false;

        for (char c : label.substr(1))
        {
            if (!isAlphaNumericASCII(c) && c != '_')
                return false;
        }

        return true;
    }

    bool isLegacyMetricName(std::string_view metric)
    {
        if (metric.empty())
            return false;

        if (!isAlphaASCII(metric.front()) && metric.front() != '_' && metric.front() != ':')
            return false;

        for (char c : metric.substr(1))
        {
            if (!isAlphaNumericASCII(c) && c != '_' && c != ':')
                return false;
        }

        return true;
    }

    /// Keywords which cannot be used as a bare metric name because a parser reading them
    /// in the position of an operand would treat them as a binary operator or a modifier.
    /// For example, `foo * on` is not a multiplication of `foo` and the metric `on`,
    /// it's an incomplete `on (...)` matching modifier. Such names must stay quoted.
    bool isReservedKeyword(std::string_view name)
    {
        static constexpr std::string_view keywords[]
            = {"and", "or", "unless", "atan2", "by", "without", "on", "ignoring", "group_left", "group_right", "offset", "bool"};

        for (const auto & keyword : keywords)
        {
            if (equalsCaseInsensitive(name, keyword))
                return true;
        }

        return false;
    }

    bool canPrintLabelNameUnquoted(std::string_view label)
    {
        return isLegacyLabelName(label)
            && !equalsCaseInsensitive(label, "inf")
            && !equalsCaseInsensitive(label, "nan");
    }

    bool canPrintMetricNameUnquoted(std::string_view metric)
    {
        return isLegacyMetricName(metric)
            && !equalsCaseInsensitive(metric, "inf")
            && !equalsCaseInsensitive(metric, "nan")
            && !isReservedKeyword(metric);
    }

    String formatLabelName(const String & label)
    {
        return canPrintLabelNameUnquoted(label) ? label : PrometheusQueryParsingUtil::quoteStringLiteral(label);
    }

    String formatMetricName(const String & metric)
    {
        return canPrintMetricNameUnquoted(metric) ? metric : PrometheusQueryParsingUtil::quoteStringLiteral(metric);
    }

    /// Prints a duration in the units the parser accepts, longest first, the way Prometheus prints one.
    /// A year or a week is used only when it divides the duration exactly, because 90d reads better than 12w6d.
    String formatDuration(PrometheusQueryTree::DurationType duration, UInt32 scale)
    {
        static constexpr struct { std::string_view name; UInt64 length_ms; bool exact_only; } units[]
            = {{"y", 365ULL * 24 * 60 * 60 * 1000, true}, {"w", 7ULL * 24 * 60 * 60 * 1000, true},
               {"d", 24ULL * 60 * 60 * 1000, false}, {"h", 60ULL * 60 * 1000, false},
               {"m", 60ULL * 1000, false}, {"s", 1000ULL, false}, {"ms", 1ULL, false}};

        /// A duration finer than a millisecond has no spelling in the grammar, so it keeps the plain numeric form.
        if (scale < 3)
            return DB::toString(duration, scale);
        const Int64 divisor = DecimalUtils::scaleMultiplier<Int64>(scale - 3);
        if (duration.value % divisor)
            return DB::toString(duration, scale);

        const Int64 milliseconds = duration.value / divisor;
        if (milliseconds == 0)
            return "0s";

        String str;
        if (milliseconds < 0)
            str += "-";
        /// Negated as unsigned, so the most negative duration is not undefined behaviour.
        UInt64 rest = milliseconds < 0 ? common::negateIgnoreOverflow(static_cast<UInt64>(milliseconds)) : static_cast<UInt64>(milliseconds);
        for (const auto & unit : units)
        {
            if (unit.exact_only && (rest % unit.length_ms))
                continue;
            if (const UInt64 count = rest / unit.length_ms)
            {
                str += std::to_string(count);
                str += unit.name;
                rest -= count * unit.length_ms;
            }
        }
        return str;
    }

    template <typename NodeType>
    NodeType * cloneNodeImpl(const NodeType * node, std::vector<std::unique_ptr<Node>> & node_list)
    {
        checkStackSize();

        auto new_node = std::make_unique<NodeType>(*node);
        for (const auto * & child : new_node->children)
        {
            auto * new_child = child->clone(node_list);
            new_child->parent = new_node.get();
            child = new_child;
        }
        new_node->parent = nullptr;
        node_list.emplace_back(std::move(new_node));
        return static_cast<NodeType *>(node_list.back().get());
    }
}

Node * PrometheusQueryTree::Scalar::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::StringLiteral::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::InstantSelector::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::RangeSelector::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::Subquery::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::Offset::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::Function::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::UnaryOperator::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::BinaryOperator::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::AggregationOperator::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

Node * PrometheusQueryTree::StepInvariantWrapper::clone(std::vector<std::unique_ptr<Node>> & node_list_) const
{
    return cloneNodeImpl(this, node_list_);
}

PrometheusQueryTree & PrometheusQueryTree::operator=(const PrometheusQueryTree & src)
{
    if (this != &src)
    {
        const Node * new_root = nullptr;
        std::vector<std::unique_ptr<Node>> new_node_list;
        new_node_list.reserve(src.node_list.size());

        if (src.root)
            new_root = src.root->clone(new_node_list);

        *this = PrometheusQueryTree{std::move(new_node_list), new_root, src.time_scale};
    }
    return *this;
}

PrometheusQueryTree::PrometheusQueryTree(std::vector<std::unique_ptr<Node>> node_list_, const Node * root_, UInt32 time_scale_)
    : node_list(std::move(node_list_))
    , root(root_)
    , time_scale(time_scale_)
{
}

PrometheusQueryTree::PrometheusQueryTree(std::unique_ptr<Node> single_node_, UInt32 time_scale_)
    : time_scale(time_scale_)
{
    node_list.emplace_back(std::move(single_node_));
    root = node_list.back().get();
}

PrometheusQueryTree & PrometheusQueryTree::operator=(PrometheusQueryTree && src) noexcept
{
    node_list = std::exchange(src.node_list, {});
    root = std::exchange(src.root, nullptr);
    time_scale = std::exchange(src.time_scale, 0);
    return *this;
}

PrometheusQueryResultType PrometheusQueryTree::getResultType() const
{
    if (!root)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Prometheus query tree shouldn't be empty");
    return root->result_type;
}

namespace
{
    constexpr const size_t NUM_SPACES_PER_INDENT = 4;

    String makeIndent(size_t indent) { return String(indent * NUM_SPACES_PER_INDENT, ' '); }
}

String PrometheusQueryTree::dumpTree() const
{
    if (root)
        return fmt::format("\nPrometheusQueryTree({}):\n{}\n", root->result_type, root->dumpNode(*this, 1));
    else
        return "\nPrometheusQueryTree(EMPTY)\n";
}

bool PrometheusQueryTree::isOurNode(const Node * node) const noexcept
{
    const auto node_it = std::find_if(node_list.begin(), node_list.end(), [node](const auto & n) { return n.get() == node; });

    return node_it != node_list.end();
}


String PrometheusQueryTree::Scalar::dumpNode(const PrometheusQueryTree & /* tree */, size_t indent) const
{
    return fmt::format("{}Scalar({})", makeIndent(indent), ::DB::toString(scalar));
}

String PrometheusQueryTree::StringLiteral::dumpNode(const PrometheusQueryTree & /* tree */, size_t indent) const
{
    return fmt::format("{}StringLiteral({})", makeIndent(indent), quoteString(string));
}

String PrometheusQueryTree::InstantSelector::dumpNode(const PrometheusQueryTree & /* tree */, size_t indent) const
{
    String str = fmt::format("{}InstantSelector:", makeIndent(indent));
    for (const auto & matcher : matchers)
        str += fmt::format("\n{}{} {} {}", makeIndent(indent + 1), matcher.label_name, matcher.matcher_type, quoteString(matcher.label_value));
    return str;
}

String PrometheusQueryTree::RangeSelector::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}RangeSelector:", makeIndent(indent));
    str += fmt::format("\n{}range: {}", makeIndent(indent + 1), ::DB::toString(range, tree.time_scale));
    str += fmt::format("\n{}", getInstantSelector()->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::Subquery::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}Subquery:", makeIndent(indent));
    str += fmt::format("\n{}range: {}", makeIndent(indent + 1), ::DB::toString(range, tree.time_scale));
    if (step)
        str += fmt::format("\n{}step: {}", makeIndent(indent + 1), ::DB::toString(*step, tree.time_scale));
    str += fmt::format("\n{}", getExpression()->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::Offset::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}Offset:", makeIndent(indent));
    switch (at_modifier)
    {
        case AtModifier::None:
            break;
        case AtModifier::Timestamp:
            chassert(at_timestamp);
            str += fmt::format("\n{}at: {}", makeIndent(indent + 1), ::DB::toString(*at_timestamp, tree.time_scale));
            break;
        case AtModifier::Start:
            str += fmt::format("\n{}at: start()", makeIndent(indent + 1));
            break;
        case AtModifier::End:
            str += fmt::format("\n{}at: end()", makeIndent(indent + 1));
            break;
    }
    if (offset_value)
        str += fmt::format("\n{}offset: {}", makeIndent(indent + 1), ::DB::toString(*offset_value, tree.time_scale));
    str += fmt::format("\n{}", getExpression()->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::Function::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    const auto & arguments = getArguments();
    std::string_view maybe_colon = arguments.empty() ? "" : ":";
    String str = fmt::format("{}Function({}){}", makeIndent(indent), function_name, maybe_colon);
    for (const auto * argument : arguments)
        str += fmt::format("\n{}", argument->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::UnaryOperator::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}UnaryOperator({})", makeIndent(indent), operator_name);
    str += fmt::format("\n{}", getArgument()->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::BinaryOperator::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}BinaryOperator({})", makeIndent(indent), operator_name);
    if (bool_modifier)
        str += fmt::format("\n{}bool", makeIndent(indent + 1));
    if (on || ignoring)
    {
        std::string_view on_or_ignoring = on ? "on" : "ignoring";
        String joined_labels;
        if (!labels.empty())
            joined_labels += fmt::format(" {}", fmt::join(labels, ", "));
        str += fmt::format("\n{}{}{}", makeIndent(indent + 1), on_or_ignoring, joined_labels);
    }
    if (group_left || group_right)
    {
        std::string_view group_left_or_right = group_left ? "group_left" : "group_right";
        String joined_extra_labels;
        if (!extra_labels.empty())
            joined_extra_labels += fmt::format(" {}", fmt::join(extra_labels, ", "));
        str += fmt::format("\n{}{}{}", makeIndent(indent + 1), group_left_or_right, joined_extra_labels);
    }
    str += fmt::format("\n{}", getLeftArgument()->dumpNode(tree, indent + 1));
    str += fmt::format("\n{}", getRightArgument()->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::AggregationOperator::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}AggregationOperator({})", makeIndent(indent), operator_name);
    if (by || without)
    {
        std::string_view by_or_without = by ? "by" : "without";
        String joined_labels;
        if (!labels.empty())
            joined_labels += fmt::format(" {}", fmt::join(labels, ", "));
        str += fmt::format("\n{}{}{}", makeIndent(indent + 1), by_or_without, joined_labels);
    }
    for (const auto * argument : getArguments())
        str += fmt::format("\n{}", argument->dumpNode(tree, indent + 1));
    return str;
}

String PrometheusQueryTree::StepInvariantWrapper::dumpNode(const PrometheusQueryTree & tree, size_t indent) const
{
    String str = fmt::format("{}StepInvariantWrapper", makeIndent(indent));
    str += fmt::format("\n{}", children.at(0)->dumpNode(tree, indent + 1));

    return str;
}

void PrometheusQueryTree::parse(std::string_view promql_query_, UInt32 time_scale_)
{
    String error_message;
    size_t error_pos = 0;
    if (PrometheusQueryParsingUtil::tryParseQuery(promql_query_, time_scale_, *this, &error_message, &error_pos))
        return;

    throw Exception(ErrorCodes::CANNOT_PARSE_PROMQL_QUERY, "{} at position {} while parsing PromQL query: {}",
                    error_message, error_pos, promql_query_);
}

bool PrometheusQueryTree::tryParse(std::string_view promql_query_, UInt32 time_scale_, String * error_message_, size_t * error_pos_)
{
    return PrometheusQueryParsingUtil::tryParseQuery(promql_query_, time_scale_, *this, error_message_, error_pos_);
}

void PrometheusQueryTree::addStepInvariantWrapper(const Node * node)
{
    /// The check is linear in the number of nodes, so only debug builds run it.
    chassert(isOurNode(node));

    /// The nodes in `node_list` are not const objects, so casting away the constness of a pointer to one of them,
    /// here and for the parent below, is defined behaviour.
    Node * wrapped_node = const_cast<Node *>(node);

    auto & wrapper = node_list.emplace_back(std::make_unique<StepInvariantWrapper>(node));

    wrapper->parent = wrapped_node->parent;

    if (Node * parent_node = const_cast<Node *>(wrapped_node->parent))
    {
        const auto child_it = std::find(parent_node->children.begin(), parent_node->children.end(), wrapped_node);
        chassert(child_it != parent_node->children.end());
        *child_it = wrapper.get();
    }
    else
    {
        root = wrapper.get();
    }

    wrapped_node->parent = wrapper.get();
}


String PrometheusQueryTree::Node::getTypeAndName() const
{
    return String{magic_enum::enum_name(node_type)};
}

String PrometheusQueryTree::Function::getTypeAndName() const
{
    return fmt::format("Function '{}'", function_name);
}

String PrometheusQueryTree::UnaryOperator::getTypeAndName() const
{
    return fmt::format("Unary operator '{}'", operator_name);
}

String PrometheusQueryTree::BinaryOperator::getTypeAndName() const
{
    return fmt::format("Binary operator '{}'", operator_name);
}

String PrometheusQueryTree::AggregationOperator::getTypeAndName() const
{
    return fmt::format("Aggregation operator '{}'", operator_name);
}

String PrometheusQueryTree::StepInvariantWrapper::getTypeAndName() const
{
    return children.at(0)->getTypeAndName();
}

String PrometheusQueryTree::Scalar::toString(const PrometheusQueryTree &) const
{
    if (std::isfinite(scalar))
    {
        /// Literal written with time units is printed in canonical spelling, or verbatim on overflow.
        if (is_duration)
        {
            if (duration_ms.has_value())
                return formatDuration(DurationType{*duration_ms}, 3);
            if (!duration_str.empty())
                return duration_str;
        }
        return ::DB::toString(scalar);
    }
    else if (std::isinf(scalar))
    {
        String str;
        if (scalar < 0)
            str += "-";
        str += "Inf";
        return str;
    }
    else
    {
        return "NaN";
    }
}

String PrometheusQueryTree::StringLiteral::toString(const PrometheusQueryTree &) const
{
    return PrometheusQueryParsingUtil::quoteStringLiteral(string);
}

String PrometheusQueryTree::InstantSelector::toString(const PrometheusQueryTree &) const
{
    size_t metric_name_matcher_count = 0;
    size_t metric_name_pos = static_cast<size_t>(-1);
    for (size_t i = 0; i != matchers.size(); ++i)
    {
        const auto & matcher = matchers[i];
        if (matcher.label_name == "__name__")
        {
            ++metric_name_matcher_count;
            if (matcher.matcher_type == MatcherType::EQ && metric_name_pos == static_cast<size_t>(-1))
                metric_name_pos = i;
        }
    }

    const bool can_hoist_metric_name
        = metric_name_matcher_count == 1
        && metric_name_pos != static_cast<size_t>(-1)
        && canPrintMetricNameUnquoted(matchers[metric_name_pos].label_value);

    String str;
    if (can_hoist_metric_name)
        str += formatMetricName(matchers[metric_name_pos].label_value);

    if (!can_hoist_metric_name || matchers.size() > 1)
    {
        str += "{";
        bool need_comma = false;
        for (size_t i = 0; i != matchers.size(); ++i)
        {
            if (i == metric_name_pos && can_hoist_metric_name)
                continue;
            const auto & matcher = matchers[i];
            if (need_comma)
                str += ",";

            const bool is_quoted_metric_name
                = matcher.label_name == "__name__"
                && matcher.matcher_type == MatcherType::EQ
                && !matcher.label_value.empty();
            if (is_quoted_metric_name)
            {
                str += PrometheusQueryParsingUtil::quoteStringLiteral(matcher.label_value);
            }
            else
            {
                str += formatLabelName(matcher.label_name);
            }
            std::string_view matcher_type_str;
            switch (matcher.matcher_type)
            {
                case MatcherType::EQ:  matcher_type_str = "=";  break;
                case MatcherType::NE:  matcher_type_str = "!="; break;
                case MatcherType::RE:  matcher_type_str = "=~"; break;
                case MatcherType::NRE: matcher_type_str = "!~"; break;
            }
            chassert(!matcher_type_str.empty());
            if (!is_quoted_metric_name)
            {
                str += matcher_type_str;
                str += PrometheusQueryParsingUtil::quoteStringLiteral(matcher.label_value);
            }
            need_comma = true;
        }
        str += "}";
    }

    return str;
}

String PrometheusQueryTree::RangeSelector::toString(const PrometheusQueryTree & tree) const
{
    String str = getInstantSelector()->toString(tree);
    str += "[";
    str += formatDuration(range, tree.time_scale);
    str += "]";
    return str;
}

String PrometheusQueryTree::Subquery::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    bool need_parentheses = (getPrecedence() <= getExpression()->getPrecedence());

    String str;
    if (need_parentheses)
        str += "(";
    str += getExpression()->toString(tree);
    if (need_parentheses)
        str += ")";

    str += "[";
    str += formatDuration(range, tree.time_scale);
    str += ":";
    if (step)
        str += formatDuration(*step, tree.time_scale);
    str += "]";

    return str;
}

String PrometheusQueryTree::Offset::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    String str = getExpression()->toString(tree);
    switch (at_modifier)
    {
        case AtModifier::None:
            break;
        case AtModifier::Timestamp:
            chassert(at_timestamp);
            str += " @ ";
            str += DB::toString(Decimal64{*at_timestamp}, tree.time_scale);
            break;
        case AtModifier::Start:
            str += " @ start()";
            break;
        case AtModifier::End:
            str += " @ end()";
            break;
    }
    if (offset_value)
    {
        str += " offset ";
        str += formatDuration(DurationType{*offset_value}, tree.time_scale);
    }
    return str;
}

String PrometheusQueryTree::Function::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    String str = function_name;
    str += "(";
    bool need_comma = false;
    for (const auto * arg : getArguments())
    {
        if (need_comma)
            str += ", ";
        str += arg->toString(tree);
        need_comma = true;
    }
    str += ")";
    return str;
}

String PrometheusQueryTree::UnaryOperator::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    bool need_parentheses = (getPrecedence() < getArgument()->getPrecedence());
    String str = operator_name;
    if (need_parentheses)
        str += "(";
    str += getArgument()->toString(tree);
    if (need_parentheses)
        str += ")";
    return str;
}

String PrometheusQueryTree::BinaryOperator::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    auto precedence = getPrecedence();
    auto left_arg_precedence = getLeftArgument()->getPrecedence();
    auto right_arg_precedence = getRightArgument()->getPrecedence();
    bool need_left_parentheses = (precedence < left_arg_precedence) || (precedence == left_arg_precedence && isRightAssociative());
    bool need_right_parentheses = (precedence <= right_arg_precedence);

    String str;
    if (need_left_parentheses)
        str += "(";
    str += getLeftArgument()->toString(tree);
    if (need_left_parentheses)
        str += ")";

    str += " ";
    str += operator_name;
    str += " ";

    if (bool_modifier)
        str += "bool ";

    if (on)
        str += "on(";
    else if (ignoring)
        str += "ignoring(";

    if (on || ignoring)
    {
        bool need_comma = false;
        for (const auto & label : labels)
        {
            if (need_comma)
                str += ", ";
            str += formatLabelName(label);
            need_comma = true;
        }
        str += ") ";
    }

    if (group_left)
        str += "group_left";
    else if (group_right)
        str += "group_right";

    if (group_left || group_right)
    {
        str += "(";
        bool need_comma = false;
        for (const auto & label : extra_labels)
        {
            if (need_comma)
                str += ", ";
            str += formatLabelName(label);
            need_comma = true;
        }
        str += ") ";
    }

    if (need_right_parentheses)
        str += "(";
    str += getRightArgument()->toString(tree);
    if (need_right_parentheses)
        str += ")";

    return str;
}

int PrometheusQueryTree::Scalar::getPrecedence() const
{
    if ((std::isfinite(scalar) || std::isinf(scalar)) && scalar < 0)
        return 3; /// same as unary operator '-'
    else
        return 0;
}

int PrometheusQueryTree::Subquery::getPrecedence() const
{
    return 1; /// before anything what have precedence (we need parentheses around `expr` in "(expr)[1d:1h]" if expr is any operator)
}

int PrometheusQueryTree::UnaryOperator::getPrecedence() const
{
    return 3; /// same as binary operator '*'
}

int PrometheusQueryTree::BinaryOperator::getPrecedence() const
{
    if (operator_name == "^")
        return 2;
    if ((operator_name == "*") || (operator_name == "/") || (operator_name == "%") || (operator_name == "atan2"))
        return 3;
    if ((operator_name == "+") || (operator_name == "-"))
        return 4;
    if ((operator_name == "==") || (operator_name == "!=") || (operator_name == "<") || (operator_name == ">") || (operator_name == "<=") || (operator_name == ">="))
        return 5;
    if ((operator_name == "and") || (operator_name == "unless"))
        return 6;
    if (operator_name == "or")
        return 7;
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not implemented", getTypeAndName());
}

bool PrometheusQueryTree::BinaryOperator::isRightAssociative() const
{
    return (operator_name == "^"); /// 2 ^ 3 ^ 2 is equivalent to 2 ^ (3 ^ 2)
}

String PrometheusQueryTree::AggregationOperator::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    String str = operator_name;

    if (by)
        str += " by (";
    else if (without)
        str += " without (";

    if (by || without)
    {
        bool need_comma = false;
        for (const auto & label : labels)
        {
            if (need_comma)
                str += ", ";
            str += formatLabelName(label);
            need_comma = true;
        }
        str += ") ";
    }

    str += "(";
    bool need_comma = false;
    for (const auto * arg : getArguments())
    {
        if (need_comma)
            str += ", ";
        str += arg->toString(tree);
        need_comma = true;
    }
    str += ")";

    return str;
}

String PrometheusQueryTree::StepInvariantWrapper::toString(const PrometheusQueryTree & tree) const
{
    checkStackSize();

    return children.at(0)->toString(tree);
}

String PrometheusQueryTree::toString() const
{
    if (empty())
        return "";
    return getRoot()->toString(*this);
}

}
