#include <array>
#include <charconv>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <span>

#include <base/scope_guard.h>

#include <Parsers/ExpressionListParsers.h>
#include <Parsers/LiteralTokenInfo.h>
#include <Parsers/ParserSetQuery.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserUnionQueryElement.h>
#include <Parsers/parseIntervalKind.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/StringUtils.h>

#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/ParserQueryWithOutput.h>

#include <Common/logger_useful.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionOperatorPrettyLookup.h>

#include <fmt/core.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

using namespace std::literals;


namespace DB
{

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
    extern const int TOO_DEEP_RECURSION;
}


bool ParserList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ASTs elements;

    auto parse_element = [&]
    {
        ASTPtr element;
        if (!elem_parser->parse(pos, element, expected))
            return false;

        elements.push_back(std::move(element));
        return true;
    };

    if (!parseUtil(pos, expected, parse_element, *separator_parser, allow_empty, allow_trailing_separator))
        return false;

    node = make_intrusive<ASTExpressionList>(result_separator);
    node->children = std::move(elements);

    return true;
}

bool ParserUnionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserUnionQueryElement elem_parser;
    ParserKeyword s_union_parser(Keyword::UNION);
    ParserKeyword s_all_parser(Keyword::ALL);
    ParserKeyword s_distinct_parser(Keyword::DISTINCT);
    ParserKeyword s_except_parser(Keyword::EXCEPT);
    ParserKeyword s_intersect_parser(Keyword::INTERSECT);
    ASTs elements;

    auto parse_element = [&]
    {
        ASTPtr element;
        if (!elem_parser.parse(pos, element, expected))
            return false;

        elements.push_back(std::move(element));
        return true;
    };

    /// Parse UNION / INTERSECT / EXCEPT mode
    /// The mode can be DEFAULT (unspecified) / DISTINCT / ALL
    auto parse_separator = [&]
    {
        if (s_union_parser.ignore(pos, expected))
        {
            if (s_all_parser.check(pos, expected))
                union_modes.push_back(SelectUnionMode::UNION_ALL);
            else if (s_distinct_parser.check(pos, expected))
                union_modes.push_back(SelectUnionMode::UNION_DISTINCT);
            else
                union_modes.push_back(SelectUnionMode::UNION_DEFAULT);
            return true;
        }
        if (s_except_parser.check(pos, expected))
        {
            if (s_all_parser.check(pos, expected))
                union_modes.push_back(SelectUnionMode::EXCEPT_ALL);
            else if (s_distinct_parser.check(pos, expected))
                union_modes.push_back(SelectUnionMode::EXCEPT_DISTINCT);
            else
                union_modes.push_back(SelectUnionMode::EXCEPT_DEFAULT);
            return true;
        }
        if (s_intersect_parser.check(pos, expected))
        {
            if (s_all_parser.check(pos, expected))
                union_modes.push_back(SelectUnionMode::INTERSECT_ALL);
            else if (s_distinct_parser.check(pos, expected))
                union_modes.push_back(SelectUnionMode::INTERSECT_DISTINCT);
            else
                union_modes.push_back(SelectUnionMode::INTERSECT_DEFAULT);
            return true;
        }
        return false;
    };

    if (!parseUtil(pos, parse_element, parse_separator))
        return false;

    node = make_intrusive<ASTExpressionList>();
    node->children = std::move(elements);
    return true;
}

static bool parseOperator(IParser::Pos & pos, std::string_view op, Expected & expected)
{
    if (!op.empty() && isWordCharASCII(op.front()))
    {
        return ParserKeyword::createDeprecated(op).ignore(pos, expected);
    }
    if (op.length() == pos->size() && 0 == memcmp(op.data(), pos->begin, pos->size()))
    {
        ++pos;
        return true;
    }

    return false;
}

enum class SubqueryFunctionType : uint8_t
{
    NONE,
    ANY,
    ALL
};

static bool modifyAST(ASTPtr ast, SubqueryFunctionType type)
{
    /* Rewrite in AST:
     *  = ANY --> IN
     * != ALL --> NOT IN
     *  = ALL --> IN (SELECT singleValueOrNull(*) FROM subquery)
     * != ANY --> NOT IN (SELECT singleValueOrNull(*) FROM subquery)
    **/

    auto * function = assert_cast<ASTFunction *>(ast.get());
    String operator_name = function->name;

    auto function_equals = operator_name == "equals";
    auto function_not_equals = operator_name == "notEquals";

    String aggregate_function_name;
    if (function_equals || function_not_equals)
    {
        if (operator_name == "notEquals")
            function->name = "notIn";
        else
            function->name = "in";

        if ((type == SubqueryFunctionType::ANY && function_equals)
            || (type == SubqueryFunctionType::ALL && function_not_equals))
        {
            return true;
        }

        aggregate_function_name = "singleValueOrNull";
    }
    else if (operator_name == "greaterOrEquals" || operator_name == "greater")
    {
        aggregate_function_name = (type == SubqueryFunctionType::ANY ? "min" : "max");
    }
    else if (operator_name == "lessOrEquals" || operator_name == "less")
    {
        aggregate_function_name = (type == SubqueryFunctionType::ANY ? "max" : "min");
    }
    else
        return false;

    /// subquery --> (SELECT aggregate_function(*) FROM subquery)
    auto aggregate_function = makeASTFunction(aggregate_function_name, make_intrusive<ASTAsterisk>());
    auto subquery_node = function->children[0]->children[1];

    auto table_expression = make_intrusive<ASTTableExpression>();
    table_expression->subquery = std::move(subquery_node);
    table_expression->children.push_back(table_expression->subquery);

    auto tables_in_select_element = make_intrusive<ASTTablesInSelectQueryElement>();
    tables_in_select_element->table_expression = std::move(table_expression);
    tables_in_select_element->children.push_back(tables_in_select_element->table_expression);

    auto tables_in_select = make_intrusive<ASTTablesInSelectQuery>();
    tables_in_select->children.push_back(std::move(tables_in_select_element));

    auto select_exp_list = make_intrusive<ASTExpressionList>();
    select_exp_list->children.push_back(aggregate_function);

    auto select_query = make_intrusive<ASTSelectQuery>();
    select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_exp_list);
    select_query->setExpression(ASTSelectQuery::Expression::TABLES, tables_in_select);

    auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    select_with_union_query->list_of_selects = make_intrusive<ASTExpressionList>();
    select_with_union_query->list_of_selects->children.push_back(std::move(select_query));
    select_with_union_query->children.push_back(select_with_union_query->list_of_selects);

    auto new_subquery = make_intrusive<ASTSubquery>(std::move(select_with_union_query));
    ast->children[0]->children.back() = std::move(new_subquery);

    return true;
}

bool ParserLeftAssociativeBinaryOperatorList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    bool first = true;

    auto current_depth = pos.depth;
    while (true)
    {
        if (first)
        {
            ASTPtr elem;
            if (!elem_parser->parse(pos, elem, expected))
                return false;

            node = std::move(elem);
            first = false;
        }
        else
        {
            /// try to find any of the valid operators
            const char ** it = nullptr;
            for (it = operators; *it; it += 2)
                if (parseOperator(pos, *it, expected))
                    break;

            if (!*it)
                break;

            ASTPtr elem;

            if (!elem_parser->parse(pos, elem, expected))
                return false;

            /// the first argument of the function is the previous element, the second is the next one
            auto function = makeASTOperator(it[1], node, elem);

            /** special exception for the access operator to the element of the array `x[y]`, which
              * contains the infix part '[' and the suffix ''] '(specified as' [')
              */
            if (it[0] == "["sv)
            {
                if (pos->type != TokenType::ClosingSquareBracket)
                    return false;
                ++pos;
            }

            /// Left associative operator chain is parsed as a tree: ((((1 + 1) + 1) + 1) + 1)...
            /// We must account it's depth - otherwise we may end up with stack overflow later - on destruction of AST.
            pos.increaseDepth();
            node = function;
        }
    }

    pos.depth = current_depth;
    return true;
}


static ASTPtr makeBetweenOperator(bool negative, ASTs arguments)
{
    // SUBJECT = arguments[0], LEFT = arguments[1], RIGHT = arguments[2]

    if (negative)
    {
        auto f_left_expr = makeASTOperator("less", arguments[0], arguments[1]);
        auto f_right_expr = makeASTOperator("greater", arguments[0], arguments[2]);
        return makeASTOperator("or", f_left_expr, f_right_expr);
    }

    auto f_left_expr = makeASTOperator("greaterOrEquals", arguments[0], arguments[1]);
    auto f_right_expr = makeASTOperator("lessOrEquals", arguments[0], arguments[2]);
    return makeASTOperator("and", f_left_expr, f_right_expr);
}

static ASTPtr makeTruthValuePredicateOperator(std::string_view predicate_name, const ASTPtr & argument)
{
    auto is_not_distinct_from_true = [&]
    {
        return makeASTOperator("isNotDistinctFrom", argument, make_intrusive<ASTLiteral>(true));
    };

    auto is_not_distinct_from_false = [&]
    {
        return makeASTOperator("isNotDistinctFrom", argument, make_intrusive<ASTLiteral>(false));
    };

    auto is_null = [&]
    {
        return makeASTOperator("isNull", argument);
    };

    auto is_not_null = [&]
    {
        return makeASTOperator("isNotNull", argument);
    };

    auto is_distinct_from_true = [&]
    {
        return makeASTOperator("isDistinctFrom", argument, make_intrusive<ASTLiteral>(true));
    };

    auto is_distinct_from_false = [&]
    {
        return makeASTOperator("isDistinctFrom", argument, make_intrusive<ASTLiteral>(false));
    };

    if (predicate_name == "isTruePredicate")
        return is_not_distinct_from_true();

    if (predicate_name == "isFalsePredicate")
        return is_not_distinct_from_false();

    if (predicate_name == "isUnknownPredicate")
        return is_null();

    if (predicate_name == "isNotTruePredicate")
        return is_distinct_from_true();

    if (predicate_name == "isNotFalsePredicate")
        return is_distinct_from_false();

    if (predicate_name == "isNotUnknownPredicate")
        return is_not_null();

    return {};
}

ParserExpressionWithOptionalAlias::ParserExpressionWithOptionalAlias(bool allow_alias_without_as_keyword, bool is_table_function, bool allow_trailing_commas)
    : impl(std::make_unique<ParserWithOptionalAlias>(
        is_table_function ? ParserPtr(std::make_unique<ParserTableFunctionExpression>()) : ParserPtr(std::make_unique<ParserExpression>(allow_trailing_commas)),
        allow_alias_without_as_keyword))
{
}


bool ParserExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(
        std::make_unique<ParserExpressionWithOptionalAlias>(allow_alias_without_as_keyword, is_table_function, allow_trailing_commas),
        std::make_unique<ParserToken>(TokenType::Comma),
        true,                  /// allow_empty
        ',',                   /// result_separator
        allow_trailing_commas) /// allow_trailing_separator: leave pos after ',' when element parse fails
        .parse(pos, node, expected);
}

bool ParserNotEmptyExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return nested_parser.parse(pos, node, expected) && !node->children.empty();
}

bool ParserStorageOrderByExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(std::make_unique<ParserStorageOrderByElement>(allow_order), std::make_unique<ParserToken>(TokenType::Comma), false)
        .parse(pos, node, expected);
}

bool ParserOrderByExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(std::make_unique<ParserOrderByElement>(), std::make_unique<ParserToken>(TokenType::Comma), false)
        .parse(pos, node, expected);
}

bool ParserAliasesExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(std::make_unique<ParserIdentifier>(), std::make_unique<ParserToken>(TokenType::Comma), false)
        .parse(pos, node, expected);
}

bool ParserGroupingSetsExpressionListElements::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto command_list = make_intrusive<ASTExpressionList>();
    node = command_list;

    ParserToken s_comma(TokenType::Comma);
    ParserToken s_open(TokenType::OpeningRoundBracket);
    ParserToken s_close(TokenType::ClosingRoundBracket);
    ParserExpressionWithOptionalAlias p_expression(false);
    ParserList p_command(std::make_unique<ParserExpressionWithOptionalAlias>(false),
                          std::make_unique<ParserToken>(TokenType::Comma), true);

    do
    {
        Pos begin = pos;
        ASTPtr command;
        if (!s_open.ignore(pos, expected))
        {
            pos = begin;
            if (!p_expression.parse(pos, command, expected))
            {
                return false;
            }
            auto list = make_intrusive<ASTExpressionList>(',');
            list->children.push_back(command);
            command = std::move(list);
        }
        else
        {
            if (!p_command.parse(pos, command, expected))
                return false;

            if (!s_close.ignore(pos, expected))
                break;
        }

        command_list->children.push_back(command);
    }
    while (s_comma.ignore(pos, expected));

    return true;
}

bool ParserGroupingSetsExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserGroupingSetsExpressionListElements grouping_sets_elements;
    return grouping_sets_elements.parse(pos, node, expected);

}

bool ParserInterpolateExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(std::make_unique<ParserInterpolateElement>(), std::make_unique<ParserToken>(TokenType::Comma), true)
        .parse(pos, node, expected);
}


bool ParserTTLExpressionList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    return ParserList(std::make_unique<ParserTTLElement>(), std::make_unique<ParserToken>(TokenType::Comma), /* allow_empty_ = */ false)
        .parse(pos, node, expected);
}


bool ParserKeyValuePair::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier id_parser;
    ParserLiteral literal_parser;

    ParserAllCollectionsOfLiterals collections_parser(/* allow_map_= */ false);
    ParserFunction func_parser;

    ASTPtr identifier;
    ASTPtr value;
    bool with_brackets = false;
    if (!id_parser.parse(pos, identifier, expected))
        return false;

    /// If it's neither literal (scalar or collection), nor identifier, nor function, then it's possibly a list of pairs
    if (!func_parser.parse(pos, value, expected) && !literal_parser.parse(pos, value, expected)
        && !(pos->type == TokenType::OpeningSquareBracket && collections_parser.parse(pos, value, expected))
        && !id_parser.parse(pos, value, expected))
    {
        ParserKeyValuePairsList kv_pairs_list;
        ParserToken open(TokenType::OpeningRoundBracket);
        ParserToken close(TokenType::ClosingRoundBracket);

        if (!open.ignore(pos, expected))
            return false;

        if (!kv_pairs_list.parse(pos, value, expected))
            return false;

        if (!close.ignore(pos, expected))
            return false;

        with_brackets = true;
    }

    auto pair = make_intrusive<ASTPair>(with_brackets);
    pair->first = Poco::toLower(identifier->as<ASTIdentifier>()->name());
    pair->set(pair->second, value);
    node = pair;
    return true;
}

bool ParserKeyValuePairsList::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserList parser(std::make_unique<ParserKeyValuePair>(), std::make_unique<ParserNothing>(), true, 0);
    return parser.parse(pos, node, expected);
}

namespace
{
    /// This wrapper is needed to highlight function names differently.
    class ParserFunctionName : public IParserBase
    {
    protected:
        [[nodiscard]] const char * getName() const override { return "function name"; }
        bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override
        {
            ParserCompoundIdentifier parser(false, true, Highlight::function);
            if (!parser.parse(pos, node, expected))
                return false;

            /// Function names containing query parameters (for example, `{x:Identifier}(...)`)
            /// are not supported.
            if (node->as<ASTIdentifier>()->isParam())
            {
                node = nullptr;
                return false;
            }

            return true;
        }
    };
}


enum class Action : uint8_t
{
    NONE,
    OPERAND,
    OPERATOR
};

/** Operator types are needed for special handling of certain operators.
  * Operators can be grouped into some type if they have similar behaviour.
  * Certain operators are unique in terms of their behaviour, so they are assigned a separate type.
  */
enum class OperatorType : uint8_t
{
    None,
    Comparison,
    Mergeable,
    ArrayElement,
    TupleElement,
    IsNull,
    IsTruthValue,
    StartBetween,
    StartNotBetween,
    FinishBetween,
    StartIf,
    FinishIf,
    Cast,
    Lambda,
    Not
};

/** Operator struct stores parameters of the operator:
  *  - function_name  name of the function that operator will create
  *  - priority       priority of the operator relative to the other operators
  *  - arity          the amount of arguments that operator will consume
  *  - type           type of the operator that defines its behaviour
  */
struct Operator
{
    Operator() = default;

    Operator(const std::string & function_name_,
             int priority_,
             int arity_,
             OperatorType type_ = OperatorType::None)
        : type(type_), priority(priority_), arity(arity_), function_name(function_name_) {}

    OperatorType type{};
    int priority{};
    int arity{};
    std::string function_name;
};

/// The starting part of `?:`, `BETWEEN ... AND` or `NOT BETWEEN ... AND`: only its own closing part completes it.
static bool isStartingPartOfOperator(OperatorType type)
{
    return type == OperatorType::StartIf || type == OperatorType::StartBetween || type == OperatorType::StartNotBetween;
}

template <typename... Args>
static boost::intrusive_ptr<ASTFunction> makeASTFunction(Operator & op, Args &&... args)
{
    auto ast_function = makeASTOperator(op.function_name, std::forward<Args>(args)...);

    if (op.type == OperatorType::Lambda)
    {
        ast_function->setIsLambdaFunction(true);
        ast_function->setKind(ASTFunction::Kind::LAMBDA_FUNCTION);
    }
    return ast_function;
}

enum class Checkpoint : uint8_t
{
    None,
    Interval,
    Case
};

/** Layer is a class that represents context for parsing certain element,
  *  that consists of other elements e.g. f(x1, x2, x3)
  *
  *  - Manages operands and operators for the future elements (arguments)
  *  - Combines operands and operator into one element
  *  - Parsers separators and endings
  *  - Combines resulting elements into a function
  */

class Layer
{
public:
    explicit Layer(bool allow_alias_ = true, bool allow_alias_without_as_keyword_ = false) :
        allow_alias(allow_alias_), allow_alias_without_as_keyword(allow_alias_without_as_keyword_) {}

    virtual ~Layer() = default;

    bool popOperator(Operator & op)
    {
        if (operators.empty())
            return false;

        op = std::move(operators.back());
        operators.pop_back();

        return true;
    }

    void pushOperator(Operator op)
    {
        operators.push_back(std::move(op));
    }

    bool popOperand(ASTPtr & op)
    {
        if (operands.empty())
            return false;

        op = std::move(operands.back());
        operands.pop_back();

        return true;
    }

    void pushOperand(ASTPtr op)
    {
        operands.push_back(std::move(op));
    }

    void pushResult(ASTPtr op)
    {
        elements.push_back(std::move(op));
    }

    virtual bool getResult(ASTPtr & node)
    {
        if (!finished)
            return false;

        return getResultImpl(node);
    }

    virtual bool parse(IParser::Pos & /*pos*/, Expected & /*expected*/, Action & /*action*/) = 0;

    [[nodiscard]] bool isFinished() const
    {
        return finished;
    }

    [[nodiscard]] int previousPriority() const
    {
        if (operators.empty())
            return 0;

        return operators.back().priority;
    }

    [[nodiscard]] OperatorType previousType() const
    {
        if (operators.empty())
            return OperatorType::None;

        return operators.back().type;
    }

    [[nodiscard]] const Operator * previousOperator() const
    {
        if (operators.empty())
            return nullptr;

        return &operators.back();
    }

    /// True when any operator of the given type is pending anywhere on the
    /// operators stack of the current element. Used to detect a pending lambda
    /// in `SubstringLayer` / `PositionLayer` state-0 closing-bracket handling:
    /// a lambda body can leave higher-priority binary operators on top of the
    /// lambda operator (e.g. `[..., Lambda, Plus]` for `x -> x + 1`), so
    /// inspecting only the stack top via `previousType` would miss the lambda.
    [[nodiscard]] bool hasPendingOperator(OperatorType type) const
    {
        for (const auto & op : operators)
            if (op.type == type)
                return true;
        return false;
    }

    [[nodiscard]] int isCurrentElementEmpty() const
    {
        return operators.empty() && operands.empty();
    }

    bool popLastNOperands(ASTs & asts, size_t n)
    {
        if (n > operands.size())
            return false;

        asts.reserve(asts.size() + n);

        auto start = operands.begin() + operands.size() - n;
        asts.insert(asts.end(), std::make_move_iterator(start), std::make_move_iterator(operands.end()));
        operands.erase(start, operands.end());

        return true;
    }

    /// Merge operators and operands into a single element (column), then push it to 'elements' vector.
    ///  Operators are previously sorted in ascending order of priority
    ///  (operator with priority 1 has higher priority than operator with priority 2),
    ///  so we can just merge them with operands starting from the end.
    ///
    /// If we fail here it means that the query was incorrect and we should return an error.
    ///
    bool mergeElement(bool push_to_elements = true)
    {
        parsed_alias = false;

        Operator cur_op;
        while (popOperator(cur_op))
        {
            ASTPtr function;

            // We should not meet the starting part of the operator while finishing an element
            if (isStartingPartOfOperator(cur_op.type))
                return false;

            if (cur_op.type == OperatorType::FinishIf)
            {
                Operator tmp;
                if (!popOperator(tmp) || tmp.type != OperatorType::StartIf)
                    return false;
            }

            if (cur_op.type == OperatorType::FinishBetween)
            {
                Operator tmp_op;
                if (!popOperator(tmp_op))
                    return false;

                if (tmp_op.type != OperatorType::StartBetween && tmp_op.type != OperatorType::StartNotBetween)
                    return false;

                bool negative = tmp_op.type == OperatorType::StartNotBetween;

                ASTs arguments;
                if (!popLastNOperands(arguments, 3))
                    return false;

                function = makeBetweenOperator(negative, arguments);
            }
            else
            {
                function = makeASTFunction(cur_op);

                if (!popLastNOperands(function->children[0]->children, cur_op.arity))
                    return false;
            }

            pushOperand(function);
        }

        ASTPtr node;
        if (!popOperand(node))
            return false;

        bool res = isCurrentElementEmpty();

        if (push_to_elements)
            pushResult(node);
        else
            pushOperand(node);

        return res;
    }

    bool parseLambda()
    {
        // 1. If empty - create function tuple with 0 args
        if (isCurrentElementEmpty())
        {
            auto function = makeASTOperator("tuple");
            pushOperand(function);
            return true;
        }

        if (operands.size() != 1 || !operators.empty() || !mergeElement())
            return false;

        /// 2. If there is already tuple do nothing
        if (tryGetFunctionName(elements.back()) == "tuple")
        {
            pushOperand(std::move(elements.back()));
            elements.pop_back();
        }
        /// 3. Put all elements in a single tuple
        else
        {
            auto function = makeASTOperator("tuple", std::move(elements));
            elements.clear();
            pushOperand(function);
        }

        /// We must check that tuple arguments are identifiers
        auto * func_ptr = operands.back()->as<ASTFunction>();
        auto * args_ptr = func_ptr->arguments->as<ASTExpressionList>();

        for (const auto & child : args_ptr->children)
        {
            if (typeid_cast<ASTIdentifier *>(child.get()))
                continue;

            return false;
        }

        return true;
    }

    /// Put 'node' identifier into the last operand as its alias
    bool insertAlias(ASTPtr node)
    {
        if (!mergeElement(false))
            return false;

        if (operands.empty())
            return false;

        if (auto * ast_with_alias = dynamic_cast<ASTWithAlias *>(operands.back().get()))
        {
            setParsedAlias(*ast_with_alias, node);
            return true;
        }

        return false;
    }

    bool is_table_function = false;

    /// 'AND' in operator '... BETWEEN ... AND ...'  mirrors logical operator 'AND'.
    ///  In order to distinguish them we keep a counter of BETWEENs without matching ANDs.
    int between_counter = 0;

    /// Flag we set when we parsed alias to avoid parsing next element as alias
    bool parsed_alias = false;

    bool allow_alias = true;
    bool allow_alias_without_as_keyword = true;

    std::optional<std::pair<IParser::Pos, Checkpoint>> saved_checkpoint;
    Checkpoint current_checkpoint = Checkpoint::None;

protected:
    virtual bool getResultImpl(ASTPtr & node)
    {
        if (elements.size() == 1)
        {
            node = std::move(elements[0]);
            return true;
        }

        return false;
    }

    VectorWithMemoryTracking<Operator> operators;
    ASTs operands;
    ASTs elements;
    bool finished = false;
    int state = 0;
};

/// Tweaks for better highlighting of LIKE, SIMILAR TO and REGEXP functions.
static void highlightRegexps(const ASTPtr & node, Expected & expected, size_t depth)
{
    static constexpr size_t max_depth = 1000;
    if (depth > max_depth)
        return;

    if (!expected.enable_highlighting)
        return;

    ASTFunction * func = node->as<ASTFunction>();
    if (!func)
        return;

    if (func->parameters)
        return;

    ASTExpressionList * args = func->arguments->as<ASTExpressionList>();
    if (!args)
        return;

    bool is_like = false;
    bool is_similar_to = false;
    bool is_regexp = false;
    if (func->name == "like" || func->name == "notLike"
        || func->name == "ilike" || func->name == "notILike")
    {
        is_like = true;
    }
    else if (func->name == "similarTo" || func->name == "notSimilarTo")
    {
        is_similar_to = true;
    }
    else if (func->name == "match" || func->name == "notMatch"
             || func->name == "matchCaseInsensitive" || func->name == "notMatchCaseInsensitive"
             || func->name == "extract" || func->name == "extractAll"
             || func->name == "extractGroups" || func->name == "extractAllGroups"
             || func->name == "replaceRegexpOne" || func->name == "replaceRegexpAll"
             || func->name == "countMatches" || func->name == "splitByRegexp"
             || func->name == "regexp_replace" || func->name == "REGEXP_REPLACE")
    {
        is_regexp = true;  /// NOLINT(clang-analyzer-deadcode.DeadStores)
    }
    else
    {
        for (const auto & arg : args->children)
            highlightRegexps(arg, expected, depth + 1);
        return;
    }

    if (args->children.size() < 2)
        return;

    auto * literal = args->children[1]->as<ASTLiteral>();

    if (!literal || literal->value.getType() != Field::Types::String)
        return;

    /// Only literals actually tokenized from the query carry valid token info; a synthesized
    /// literal may have inherited a stale map entry from a freed literal that reused its address.
    if (!literal->hasTokenInfo())
        return;

    /// Look up token position from the map stored in Expected
    if (!expected.literal_token_map)
        return;

    const auto * token_info = expected.literal_token_map->find(literal);
    if (!token_info)
        return;

    chassert(is_like || is_similar_to || is_regexp);
    expected.highlight({
       .begin = token_info->begin,
       .end = token_info->end,
       .highlight = is_like ? Highlight::string_like : (is_similar_to ? Highlight::string_similar_to : Highlight::string_regexp)});
}

struct ParserExpressionImpl
{
    static const VectorWithMemoryTracking<std::pair<std::string_view, Operator>> operators_table;
    static const VectorWithMemoryTracking<std::pair<std::string_view, Operator>> unary_operators_table;

    static const Operator finish_between_operator;

    ParserFunctionName function_name_parser;
    ParserCompoundIdentifier identifier_parser{false, true};
    ParserNumber number_parser;
    ParserAsterisk asterisk_parser;
    ParserLiteral literal_parser;
    ParserTupleOfLiterals tuple_literal_parser;
    ParserArrayOfLiterals array_literal_parser;
    ParserSubstitution substitution_parser;
    ParserMySQLGlobalVariable mysql_global_variable_parser;

    ParserKeyword any_parser{Keyword::ANY};
    ParserKeyword all_parser{Keyword::ALL};
    ParserKeyword some_parser{Keyword::SOME};

    // Recursion
    ParserQualifiedAsterisk qualified_asterisk_parser;
    ParserColumnsMatcher columns_matcher_parser;
    ParserQualifiedColumnsMatcher qualified_columns_matcher_parser;
    ParserSubquery subquery_parser;

    bool parse(std::unique_ptr<Layer> start, IParser::Pos & pos, ASTPtr & node, Expected & expected);

    using Layers = VectorWithMemoryTracking<std::unique_ptr<Layer>>;

    Action tryParseOperand(Layers & layers, IParser::Pos & pos, Expected & expected);
    Action tryParseOperator(Layers & layers, IParser::Pos & pos, Expected & expected);
};

/// Given test_pos already advanced past a `FROM` keyword, returns true if that
/// FROM was a column identifier rather than the start of a FROM clause.
/// Used by ExpressionLayer to distinguish trailing commas from column lists.
static bool fromTokenIsColumnName(IParser::Pos test_pos, Expected test_expected)
{
    if (!test_pos.isValid() || test_pos->type == TokenType::Semicolon)
        return false;

    /// Comma after FROM → FROM is a column name (e.g. `SELECT from, FROM t`)
    if (test_pos->type == TokenType::Comma)
        return true;

    /// Second FROM → first FROM is a column name (e.g. `SELECT from FROM t`)
    if (ParserKeyword(Keyword::FROM).ignore(test_pos, test_expected))
        return true;

    /// Explicit alias after FROM not followed by a table-ref token
    /// → FROM is a column name (e.g. `SELECT from AS x FROM t`, but not
    ///   `SELECT a, FROM alias_func(...)`)
    {
        auto alias_pos = test_pos;
        Expected alias_expected;
        if (ParserAlias(false).ignore(alias_pos, alias_expected))
        {
            const auto next = alias_pos->type;
            if (next != TokenType::OpeningRoundBracket && next != TokenType::Dot)
                return true;
        }
    }

    /// Operator after FROM → FROM is a column name in an expression
    /// (e.g. `SELECT from + 1, FROM t`)
    for (const auto & [op_str, _] : ParserExpressionImpl::operators_table)
        if (parseOperator(test_pos, op_str, test_expected))
            return true;

    return false;
}

class ExpressionLayer : public Layer
{
public:

    explicit ExpressionLayer(bool is_table_function_, bool allow_trailing_commas_ = false)
        : Layer(false, false)
    {
        is_table_function = is_table_function_;
        allow_trailing_commas = allow_trailing_commas_;
    }

    bool getResult(ASTPtr & node) override
    {
        /// We can exit the main cycle outside the parse() function,
        ///  so we need to merge the element here.
        /// Because of this 'finished' flag can also not be set.
        if (!mergeElement())
            return false;

        return Layer::getResultImpl(node);
    }

    bool parse(IParser::Pos & pos, Expected & /*expected*/, Action & /*action*/) override
    {
        /// Aliased-column trailing-comma detection.
        ///
        /// When an aliased expression like `1 AS a` precedes a trailing comma,
        /// `ParserList::parseUtil` consumes the comma as a separator and then calls
        /// `parse_element()` starting at `FROM`.  The non-aliased path is handled
        /// below (ExpressionLayer sees the comma itself), but for the aliased path
        /// we must detect the pattern here — at the very first token of the new
        /// element — and return false so that `parseUtil` treats the comma as
        /// trailing.  This must only run when we were actually re-entered right
        /// after such a separator (i.e. the previous token is a comma); otherwise
        /// this is simply the first element of the whole list, where a leading
        /// `from` is just an ordinary identifier (e.g. `WITH 1 AS from SELECT from`).
        if (allow_trailing_commas && isCurrentElementEmpty() && elements.empty() && !pos.atBegin())
        {
            auto prev_pos = pos;
            --prev_pos;
            if (prev_pos->type == TokenType::Comma)
            {
                auto test_pos = pos;
                Expected test_expected;
                if (ParserKeyword(Keyword::FROM).ignore(test_pos, test_expected))
                    if (!fromTokenIsColumnName(test_pos, test_expected))
                        return false;
            }
        }

        if (pos->type == TokenType::Comma)
        {
            finished = true;

            if (!allow_trailing_commas)
                return true;

            /// We support trailing commas at the end of the column declaration:
            ///  - SELECT a, b, c, FROM table
            ///  - SELECT 1,
            ///  - FROM table |> SELECT a, b, c, |> LIMIT 1

            /// For this purpose we need to eliminate the following cases:
            ///  1. WITH 1 AS from SELECT 2, from
            ///  2. SELECT to, from FROM table
            ///  3. SELECT to, from AS alias FROM table
            ///  4. SELECT to, from + to, from IN [1,2,3], FROM table

            Expected test_expected;
            auto test_pos = pos;
            ++test_pos;

            /// End of query, or the end of a pipe operator: the `|>` token cannot continue an expression list,
            /// so a comma in front of it is unambiguously a trailing comma.
            if (test_pos.isValid() && test_pos->type != TokenType::Semicolon && test_pos->type != TokenType::PipeOperator)
            {
                if (!ParserKeyword(Keyword::FROM).ignore(test_pos, test_expected))
                    return true;

                if (fromTokenIsColumnName(test_pos, test_expected))
                    return true;
            }

            ++pos;
            return true;
        }

        return true;
    }

private:
    bool allow_trailing_commas;
};

/// Basic layer for a function with certain separator and end tokens:
///  1. If we parse a separator we should merge current operands and operators
///     into one element and push in to 'elements' vector.
///  2. If we parse an ending token, we should merge everything as in (1) and
///     also set 'finished' flag.
template <TokenType separator, TokenType end>
class LayerWithSeparator : public Layer
{
public:
    explicit LayerWithSeparator(bool allow_alias_ = true, bool allow_alias_without_as_keyword_ = false) :
        Layer(allow_alias_, allow_alias_without_as_keyword_) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        if (ParserToken(separator).ignore(pos, expected))
        {
            action = Action::OPERAND;
            return mergeElement();
        }

        if (ParserToken(end).ignore(pos, expected))
        {
            action = Action::OPERATOR;

            if (!isCurrentElementEmpty() || !elements.empty())
                if (!mergeElement())
                    return false;

            finished = true;
        }

        return true;
    }
};

/// Layer for regular and aggregate functions without syntax sugar
class FunctionLayer : public Layer
{
public:
    explicit FunctionLayer(String function_name_, bool allow_function_parameters_ = true, bool is_compound_name_ = false, bool is_operator_ = false)
        : function_name(std::move(function_name_)), allow_function_parameters(allow_function_parameters_), is_compound_name(is_compound_name_), is_operator(is_operator_) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        ///   | 0 |      1      |     2    |
        ///  f(ALL ...)(ALL ...) FILTER ...
        ///
        /// 0. Parse ALL and DISTINCT qualifiers (-> 1)
        /// 1. Parse all the arguments and ending token (-> 2), possibly with parameters list (-> 1)
        /// 2. Create function, possibly parse FILTER and OVER window definitions (finished)

        if (state == 0)
        {
            state = 1;

            auto pos_after_bracket = pos;
            auto old_expected = expected.save();

            ParserKeyword all(Keyword::ALL);
            ParserKeyword distinct(Keyword::DISTINCT);

            if (all.ignore(pos, expected))
                has_all = true;

            if (distinct.ignore(pos, expected))
                has_distinct = true;

            if (!has_all && all.ignore(pos, expected))
                has_all = true;

            if (has_all && has_distinct)
                return false;

            if (has_all || has_distinct)
            {
                /// case f(ALL), f(ALL, x), f(DISTINCT), f(DISTINCT, x), ALL and DISTINCT should be treat as identifier
                if (pos->type == TokenType::Comma || pos->type == TokenType::ClosingRoundBracket)
                {
                    pos = pos_after_bracket;
                    expected.restore(old_expected);
                    has_all = false;
                    has_distinct = false;
                }
            }

            contents_begin = pos->begin;
        }

        if (state == 1)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;
                return mergeElement();
            }

            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                action = Action::OPERATOR;

                if (!isCurrentElementEmpty() || !elements.empty())
                    if (!mergeElement())
                        return false;

                contents_end = pos->begin;

                /** Check for a common error case - often due to the complexity of quoting command-line arguments,
                 *  an expression of the form toDate(2014-01-01) appears in the query instead of toDate('2014-01-01').
                 * If you do not report that the first option is an error, then the argument will be interpreted as 2014 - 01 - 01 - some number,
                 *  and the query silently returns an unexpected elements.
                 */
                if (function_name == "toDate"
                    && contents_end - contents_begin == strlen("2014-01-01")
                    && contents_begin[0] >= '2' && contents_begin[0] <= '3'
                    && contents_begin[1] >= '0' && contents_begin[1] <= '9'
                    && contents_begin[2] >= '0' && contents_begin[2] <= '9'
                    && contents_begin[3] >= '0' && contents_begin[3] <= '9'
                    && contents_begin[4] == '-'
                    && contents_begin[5] >= '0' && contents_begin[5] <= '9'
                    && contents_begin[6] >= '0' && contents_begin[6] <= '9'
                    && contents_begin[7] == '-'
                    && contents_begin[8] >= '0' && contents_begin[8] <= '9'
                    && contents_begin[9] >= '0' && contents_begin[9] <= '9')
                {
                    std::string contents_str(contents_begin, contents_end - contents_begin);
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "Argument of function toDate is unquoted: "
                        "toDate({}), must be: toDate('{}')" , contents_str, contents_str);
                }

                if (allow_function_parameters && !parameters && ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected))
                {
                    parameters = make_intrusive<ASTExpressionList>();
                    std::swap(parameters->children, elements);
                    action = Action::OPERAND;

                    /// Parametric aggregate functions cannot have DISTINCT in parameters list.
                    if (has_distinct)
                        return false;

                    auto pos_after_bracket = pos;
                    auto old_expected = expected.save();

                    ParserKeyword all(Keyword::ALL);
                    ParserKeyword distinct(Keyword::DISTINCT);

                    if (all.ignore(pos, expected))
                        has_all = true;

                    if (distinct.ignore(pos, expected))
                        has_distinct = true;

                    if (!has_all && all.ignore(pos, expected))
                        has_all = true;

                    if (has_all && has_distinct)
                        return false;

                    if (has_all || has_distinct)
                    {
                        /// case f(ALL), f(ALL, x), f(DISTINCT), f(DISTINCT, x), ALL and DISTINCT should be treat as identifier
                        if (pos->type == TokenType::Comma || pos->type == TokenType::ClosingRoundBracket)
                        {
                            pos = pos_after_bracket;
                            expected.restore(old_expected);
                            has_distinct = false;
                        }
                    }
                }
                else
                {
                    state = 2;
                }
            }
        }

        if (state == 2)
        {
            if (has_distinct)
                function_name += "Distinct";

            auto function_node = makeASTFunction(function_name, std::move(elements));
            function_node->setIsCompoundName(is_compound_name);
            function_node->setIsOperator(is_operator);

            if (parameters)
            {
                function_node->parameters = std::move(parameters);
                function_node->children.push_back(function_node->parameters);
            }

            ParserKeyword filter(Keyword::FILTER);
            ParserKeyword over(Keyword::OVER);
            ParserKeyword respect_nulls(Keyword::RESPECT_NULLS);
            ParserKeyword ignore_nulls(Keyword::IGNORE_NULLS);

            if (filter.ignore(pos, expected))
            {
                // We are slightly breaking the parser interface by parsing the window
                // definition into an existing ASTFunction. Normally it would take a
                // reference to ASTPtr and assign it the new node. We only have a pointer
                // of a different type, hence this workaround with a temporary pointer.
                ASTPtr function_node_as_iast = function_node;

                // Recursion
                ParserFilterClause filter_parser;
                if (!filter_parser.parse(pos, function_node_as_iast, expected))
                    return false;
            }

            if (respect_nulls.ignore(pos, expected))
                function_node->setNullsAction(NullsAction::RESPECT_NULLS);
            else if (ignore_nulls.ignore(pos, expected))
                function_node->setNullsAction(NullsAction::IGNORE_NULLS);

            if (over.ignore(pos, expected))
            {
                function_node->setIsWindowFunction(true);
                function_node->setKind(ASTFunction::Kind::WINDOW_FUNCTION);

                ASTPtr function_node_as_iast = function_node;

                // Recursion
                ParserWindowReference window_reference;
                if (!window_reference.parse(pos, function_node_as_iast, expected))
                    return false;
            }

            elements = {std::move(function_node)};
            finished = true;
        }

        return true;
    }

private:
    bool has_all = false;
    bool has_distinct = false;

    const char * contents_begin{};
    const char * contents_end{};

    String function_name;
    ASTPtr parameters;

    bool allow_function_parameters;
    bool is_compound_name;
    bool is_operator;
};

/// The value of a literal element that is folded into an enclosing literal. Moved when nothing else holds the element:
/// copying a nested collection at every level made folding deeply nested literals quadratic in their depth.
static Field takeLiteralValue(const ASTPtr & element)
{
    auto & value = element->as<ASTLiteral &>().value;
    if (element->use_count() == 1)
        return std::move(value);
    return value;
}

/// Check if all elements are ASTLiteral nodes without aliases, and their field types
/// are either scalar or match `allowed_compound_type`. This mirrors the cases that
/// ParserCollectionOfLiterals handles: same-bracket nesting only (arrays inside arrays,
/// tuples inside tuples) with scalar leaf literals and no aliases.
static bool allElementsAreCompatibleLiterals(const ASTs & elements, Field::Types::Which allowed_compound_type)
{
    for (const auto & elem : elements)
    {
        const auto * literal = elem->as<ASTLiteral>();
        if (!literal)
            return false;
        if (!elem->tryGetAlias().empty())
            return false;
        auto field_type = literal->value.getType();
        if (field_type == Field::Types::Array || field_type == Field::Types::Tuple)
            if (field_type != allowed_compound_type)
                return false;
    }
    return true;
}

/// Layer for priority brackets and the tuple function
class RoundBracketsLayer : public Layer
{
public:
    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        if (ParserToken(TokenType::Comma).ignore(pos, expected))
        {
            action = Action::OPERAND;
            is_tuple = true;
            if (!mergeElement())
                return false;
        }

        if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
        {
            action = Action::OPERATOR;

            if (!isCurrentElementEmpty())
                if (!mergeElement())
                    return false;

            if (!is_tuple && elements.size() == 1)
            {
                /// Special case for (('a', 'b')) = tuple(('a', 'b'))
                /// When a single element is an ASTLiteral(Tuple), unwrap it into
                /// individual elements so that getResultImpl re-converts them to
                /// a single ASTLiteral(Tuple) — preserving the same AST shape as
                /// the original inner parse, without an extra tuple() wrapper.
                /// This keeps `1 IN (((1), (2)))` equivalent to `1 IN (1, 2)`.
                if (auto * literal = elements[0]->as<ASTLiteral>())
                {
                    if (literal->value.getType() == Field::Types::Tuple && !elements[0]->hasAlias())
                    {
                        /// Take the tuple value before clearing elements,
                        /// because elements.clear() destroys the ASTLiteral
                        /// that owns it.
                        Tuple tup = takeLiteralValue(elements[0]).safeGet<Tuple>();
                        elements.clear();
                        is_tuple = true;

                        /// When the elements would fold back into a literal, fold the tuple as it is: splitting
                        /// it at every grouping bracket made deep grouping of a wide tuple quadratic.
                        auto is_array = [](const Field & elem) { return elem.getType() == Field::Types::Array; };
                        if (tup.size() >= 2 && std::ranges::none_of(tup, is_array))
                        {
                            elements.push_back(make_intrusive<ASTLiteral>(std::move(tup)));
                            folded_grouped_tuple = true;
                        }
                        else
                        {
                            elements.reserve(tup.size());
                            for (auto & elem : tup)
                                elements.push_back(make_intrusive<ASTLiteral>(std::move(elem)));
                        }
                        /// Outer parens were grouping (single inner literal-tuple), not tuple delimiters,
                        /// so the resulting literal is parenthesized and must round-trip back to `((1, 2))`.
                        outer_paren_was_grouping = true;
                    }
                }

                // Special case for f(x, (y) -> z) = f(x, tuple(y) -> z)
                if (pos->type == TokenType::Arrow)
                    is_tuple = true;
            }

            finished = true;
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (folded_grouped_tuple)
        {
            node = std::move(elements[0]);
            node->setParenthesized(true);
        }
        // Round brackets can mean priority operator as well as function tuple
        else if (!is_tuple && elements.size() == 1)
        {
            node = std::move(elements[0]);
            node->setParenthesized(true);
        }
        else if (elements.size() >= 2 && allElementsAreCompatibleLiterals(elements, Field::Types::Tuple))
        {
            /// Produce ASTLiteral(Tuple) to be consistent with the fast-path
            /// ParserCollectionOfLiterals result (which requires >= 2 elements
            /// for tuples and accepts same-bracket nesting only).
            Tuple tup;
            tup.reserve(elements.size());
            for (auto & elem : elements)
                tup.push_back(takeLiteralValue(elem));
            node = make_intrusive<ASTLiteral>(std::move(tup));
            if (outer_paren_was_grouping)
                node->setParenthesized(true);
        }
        else
        {
            node = makeASTOperator("tuple", std::move(elements));
            if (outer_paren_was_grouping)
                node->setParenthesized(true);
        }

        return true;
    }

private:
    bool is_tuple = false;
    bool outer_paren_was_grouping = false;
    /// `elements` holds the folded literal of a tuple in grouping brackets.
    bool folded_grouped_tuple = false;
};

/// Layer for array square brackets operator
class ArrayLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingSquareBracket>
{
public:
    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        return LayerWithSeparator::parse(pos, expected, action);
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (allElementsAreCompatibleLiterals(elements, Field::Types::Array))
        {
            /// Produce ASTLiteral(Array) to be consistent with the fast-path
            /// ParserCollectionOfLiterals result (which accepts same-bracket nesting only).
            Array arr;
            arr.reserve(elements.size());
            for (auto & elem : elements)
                arr.push_back(takeLiteralValue(elem));
            node = make_intrusive<ASTLiteral>(std::move(arr));
        }
        else
        {
            node = makeASTOperator("array", std::move(elements));
        }
        return true;
    }
};

/// The list of subscripts of `arr[i, j]` or the empty subscript of `arr[]` is marked by an `ASTExpressionList`
/// in place of the subscript, see `expandSubscripts`. The parser does not produce an `ASTExpressionList` as an operand
/// otherwise, so the marker cannot be confused with an expression written in the query, e.g. a function call.
static bool isSubscriptsMarker(const IAST * node)
{
    return node && node->as<ASTExpressionList>();
}

/// Layer for arrayElement square brackets operator
///  This layer does not create a function, it is only needed to parse closing token
///  and return the subscript. Several subscripts `arr[i, j]` and no subscripts `arr[]`
///  are returned in a marker function, which is expanded after the whole expression is parsed.
class ArrayElementLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingSquareBracket>
{
public:
    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        return LayerWithSeparator::parse(pos, expected, action);
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (elements.size() == 1)
        {
            node = std::move(elements[0]);
            return true;
        }

        auto marker = make_intrusive<ASTExpressionList>();
        marker->children = std::move(elements);
        node = std::move(marker);
        return true;
    }
};

/** Expands the chains of subscripts with the marker of several or no subscripts:
  *  arr[i, j] -> arr[i][j]
  *  arr[][j] -> arrayMap(x -> x[j], arr)
  *  arr[i][][][j, k] -> arrayMap(x -> arrayMap(y -> y[j][k], x), arr[i])
  * An empty subscript means the same subscripts applied to every element of the array,
  * and it does nothing if there are no subscripts after it.
  *
  * It runs after the whole expression is parsed, but before the depth of the query is checked, so the recursive
  * traversal enforces the same limit as the parser: `max_depth` (`max_parser_depth`, 0 is unlimited) and the stack size.
  */
static void expandSubscripts(ASTPtr & node, size_t depth, size_t max_depth);

static void checkSubscriptsExpansionDepth(size_t depth, size_t max_depth)
{
    if (max_depth > 0 && depth > max_depth)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "Maximum parse depth ({}) exceeded. "
            "Consider rising max_parser_depth parameter.", max_depth);
    checkStackSize();
}

static void collectIdentifierNames(const IAST * node, UnorderedSetWithMemoryTracking<String> & names, size_t depth, size_t max_depth)
{
    checkSubscriptsExpansionDepth(depth, max_depth);

    /// An alias is a name in the scope of the lambda function as well, so the parameter must not clash with it.
    if (auto alias = node->tryGetAlias(); !alias.empty())
        names.insert(alias);

    if (const auto * identifier = node->as<ASTIdentifier>())
    {
        names.insert(identifier->name());
        for (const auto & part : identifier->name_parts)
            names.insert(part);
    }
    for (const auto & child : node->children)
        collectIdentifierNames(child.get(), names, depth + 1, max_depth);
}

/// `subscripts` are in the order of application, `nullptr` stands for the empty subscript.
/// `depth` is the number of enclosing lambdas created here, so that their parameters have different names.
static ASTPtr applySubscripts(ASTPtr base, std::span<const ASTPtr> subscripts, size_t max_depth, size_t depth = 0)
{
    checkSubscriptsExpansionDepth(depth, max_depth);

    for (size_t i = 0; i < subscripts.size(); ++i)
    {
        if (subscripts[i])
        {
            base = makeASTOperator("arrayElement", std::move(base), subscripts[i]);
            continue;
        }

        auto rest = subscripts.subspan(i + 1);
        if (std::all_of(rest.begin(), rest.end(), [](const ASTPtr & subscript) { return !subscript; }))
            return base;

        /// The parameter of the lambda must not shadow identifiers in the remaining subscripts.
        UnorderedSetWithMemoryTracking<String> used_names;
        for (const auto & subscript : rest)
            if (subscript)
                collectIdentifierNames(subscript.get(), used_names, 0, max_depth);

        static constexpr std::array<std::string_view, 4> names{"x", "y", "z", "w"};
        String prefix(names[depth % names.size()]);
        String name = depth < names.size() ? prefix : prefix + std::to_string(depth / names.size());
        for (size_t suffix = 1; used_names.contains(name); ++suffix)
            name = prefix + std::to_string(suffix);

        auto body = applySubscripts(make_intrusive<ASTIdentifier>(name), rest, max_depth, depth + 1);
        auto lambda = makeASTLambda({name}, std::move(body));
        lambda->setIsOperator(true);
        lambda->setIsLambdaFunction(true);
        lambda->setKind(ASTFunction::Kind::LAMBDA_FUNCTION);
        return makeASTFunction("arrayMap", std::move(lambda), std::move(base));
    }
    return base;
}

/// Whether the subscript can have a free name that is not visible in its syntax: a call of a function can be a call
/// of a lambda function, like `f` in `WITH y -> y + x AS f`, whose expression is resolved where it is called,
/// and a query parameter, like `{idx:Identifier}`, is substituted after parsing.
static bool containsFunction(const IAST * node, size_t depth, size_t max_depth)
{
    checkSubscriptsExpansionDepth(depth, max_depth);

    if (node->as<ASTFunction>() || node->as<ASTSubquery>() || node->as<ASTQueryParameter>())
        return true;
    for (const auto & child : node->children)
        if (containsFunction(child.get(), depth + 1, max_depth))
            return true;
    return false;
}

/// `[element]`, made like `ArrayLayer` makes it, so that the result is the same after formatting and parsing back:
/// an array of a literal without an alias is a literal.
static ASTPtr makeSingleElementArray(ASTPtr element)
{
    ASTs elements{std::move(element)};
    if (allElementsAreCompatibleLiterals(elements, Field::Types::Array))
        return make_intrusive<ASTLiteral>(Array{elements[0]->as<ASTLiteral &>().value});
    return makeASTOperator("array", std::move(elements));
}

/** Like `applySubscripts`, but the subscripts after the first empty subscript that are not literals are calculated outside
  * of the generated lambda functions, if one of them contains a function, so that a generated parameter cannot capture a free name:
  *   arr[][f(0)] -> arrayMap((b, s1) -> arrayMap(x -> x[s1], b), [arr], [f(0)])[1]
  * Then the generated lambda functions contain only the generated names.
  */
static ASTPtr applySubscriptsWithoutCapture(ASTPtr base, std::span<const ASTPtr> subscripts, size_t max_depth)
{
    auto first_empty = std::find(subscripts.begin(), subscripts.end(), nullptr);
    bool has_function = std::any_of(first_empty, subscripts.end(),
        [&](const ASTPtr & subscript) { return subscript && containsFunction(subscript.get(), 0, max_depth); });
    if (!has_function)
        return applySubscripts(std::move(base), subscripts, max_depth);

    base = applySubscripts(std::move(base), subscripts.first(first_empty - subscripts.begin()), max_depth);

    Strings names{"b"};
    ASTs arrays{makeSingleElementArray(std::move(base))};
    ASTs rest;
    for (auto it = first_empty; it != subscripts.end(); ++it)
    {
        if (!*it || (*it)->as<ASTLiteral>())
        {
            rest.push_back(*it);
            continue;
        }
        names.push_back("s" + std::to_string(names.size()));
        arrays.push_back(makeSingleElementArray(*it));
        rest.push_back(make_intrusive<ASTIdentifier>(names.back()));
    }

    auto body = applySubscripts(make_intrusive<ASTIdentifier>("b"), rest, max_depth);
    auto lambda = makeASTLambda(names, std::move(body));
    lambda->setIsOperator(true);
    lambda->setIsLambdaFunction(true);
    lambda->setKind(ASTFunction::Kind::LAMBDA_FUNCTION);
    /// The parameters are formatted as `(b, s1)`, like they are parsed.
    lambda->arguments->children[0]->as<ASTFunction &>().setIsOperator(true);

    auto map = makeASTFunction("arrayMap", std::move(lambda));
    for (auto & array : arrays)
        map->arguments->children.push_back(std::move(array));
    return makeASTOperator("arrayElement", std::move(map), make_intrusive<ASTLiteral>(UInt64(1)));
}

/// The operand of `expression.*` and `expression.COLUMNS(...)`, which the parser keeps outside of `children`.
static ASTPtr * getMatcherExpression(IAST & node)
{
    if (auto * asterisk = node.as<ASTAsterisk>())
        return &asterisk->expression;
    if (auto * list_matcher = node.as<ASTColumnsListMatcher>())
        return &list_matcher->expression;
    if (auto * regexp_matcher = node.as<ASTColumnsRegexpMatcher>())
        return &regexp_matcher->expression;
    return nullptr;
}

/// Only the square brackets operator makes a chain of subscripts: an explicit call `arrayElement(arr[], 1)` is a separate expression.
static bool isSubscriptOperator(const IAST & node)
{
    const auto * function = node.as<ASTFunction>();
    return function && function->isOperator() && function->name == "arrayElement" && function->arguments
        && function->arguments->children.size() == 2;
}

static void expandSubscripts(ASTPtr & node, size_t depth, size_t max_depth)
{
    checkSubscriptsExpansionDepth(depth, max_depth);

    if (!isSubscriptOperator(*node))
    {
        ASTPtr expanded_expression;
        if (auto * expression = getMatcherExpression(*node); expression && *expression)
        {
            /// A cloned matcher has the operand in `children` as well, so it is replaced there too.
            ASTPtr original = *expression;
            expandSubscripts(*expression, depth + 1, max_depth);
            expanded_expression = *expression;
            for (auto & child : node->children)
                if (child == original)
                    child = expanded_expression;
        }

        for (auto & child : node->children)
            if (!expanded_expression || child != expanded_expression)
                expandSubscripts(child, depth + 1, max_depth);

        /// Square brackets of literals are a literal, see `ArrayLayer`. An element can become a literal only now, like `[1, 2]`
        /// in `[[1, 2][]]`, so the array is folded here as well, to be the same after formatting and parsing back.
        if (const auto * function = node->as<ASTFunction>(); function && function->isOperator() && function->name == "array"
            && function->arguments && allElementsAreCompatibleLiterals(function->arguments->children, Field::Types::Array))
        {
            Array array;
            array.reserve(function->arguments->children.size());
            for (const auto & element : function->arguments->children)
                array.push_back(element->as<const ASTLiteral &>().value);
            auto literal = make_intrusive<ASTLiteral>(std::move(array));
            literal->setAlias(node->tryGetAlias());
            literal->setParenthesized(node->isParenthesized());
            node = std::move(literal);
        }
        /// The same for round brackets, like `(1[], 2)`, see `RoundBracketsLayer`: a tuple of at least two literals is a literal.
        else if (function && function->isOperator() && function->name == "tuple" && function->arguments
            && function->arguments->children.size() >= 2
            && allElementsAreCompatibleLiterals(function->arguments->children, Field::Types::Tuple))
        {
            Tuple tuple;
            tuple.reserve(function->arguments->children.size());
            for (const auto & element : function->arguments->children)
                tuple.push_back(element->as<const ASTLiteral &>().value);
            auto literal = make_intrusive<ASTLiteral>(std::move(tuple));
            literal->setAlias(node->tryGetAlias());
            literal->setParenthesized(node->isParenthesized());
            node = std::move(literal);
        }
        return;
    }

    /// Collect the whole chain base[s1][s2]...[sn], so that an empty subscript can apply the rest of it to every element.
    /// An intermediate element with an alias, like in `(arr[1] AS r)[]`, is a separate expression: it ends the chain
    /// and becomes its base, so that the alias refers to the same value as without the subsequent subscripts.
    ASTs chain;
    /// The depth of each subscript of `chain` in the parsed tree.
    VectorWithMemoryTracking<size_t> subscript_depths;
    bool has_marker = false;
    ASTPtr base = node;
    /// Each element of the chain is a function with the arguments, so it accounts for two levels of depth.
    size_t element_depth = depth;
    while (isSubscriptOperator(*base))
    {
        if (base != node && !base->tryGetAlias().empty())
            break;

        const auto & element = base->as<ASTFunction &>();
        const auto & subscript = element.arguments->children[1];
        if (isSubscriptsMarker(subscript.get()))
        {
            has_marker = true;
            const auto & subscripts = subscript->children;
            if (subscripts.empty())
            {
                chain.push_back(nullptr);
                subscript_depths.push_back(element_depth + 2);
            }
            else
            {
                chain.insert(chain.end(), subscripts.rbegin(), subscripts.rend());
                subscript_depths.insert(subscript_depths.end(), subscripts.size(), element_depth + 3);
            }
        }
        else
        {
            chain.push_back(subscript);
            subscript_depths.push_back(element_depth + 2);
        }

        base = element.arguments->children[0];
        element_depth += 2;
    }

    expandSubscripts(base, element_depth, max_depth);
    for (size_t i = 0; i < chain.size(); ++i)
        if (chain[i])
            expandSubscripts(chain[i], subscript_depths[i], max_depth);

    if (!has_marker)
    {
        /// Put the expanded subexpressions back into the unchanged chain.
        ASTPtr * current = &node;
        for (const auto & subscript : chain)
        {
            auto & arguments = (*current)->as<ASTFunction &>().arguments->children;
            arguments[1] = subscript;
            current = arguments.data();
        }
        *current = base;
        return;
    }

    std::reverse(chain.begin(), chain.end());
    auto alias = node->tryGetAlias();
    node = applySubscriptsWithoutCapture(base, chain, max_depth);
    if (!alias.empty())
        node->setAlias(alias);
}

class CastLayer : public Layer
{
public:
    /// `is_try` is for `TRY_CAST`, which returns NULL instead of throwing when the value cannot be converted.
    explicit CastLayer(bool is_try_ = false)
        : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true)
        , is_try(is_try_)
    {
    }

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// CAST(x [AS alias1], T [AS alias2]) or CAST(x [AS alias1] AS T)
        /// TRY_CAST takes the same forms.
        ///
        /// 0. Parse all the cases (-> 1)
        /// 1. Parse closing token (finished)

        ParserKeyword as_keyword_parser(Keyword::AS);
        ASTPtr alias;

        /// expr AS type
        if (state == 0)
        {
            rememberLiteralArgument(pos);

            std::optional<String> type_text;

            if (as_keyword_parser.ignore(pos, expected))
            {
                auto old_pos = pos;

                if (ParserIdentifier(/*allow_query_parameter=*/ true).parse(pos, alias, expected) &&
                    as_keyword_parser.ignore(pos, expected))
                {
                    type_text = parseDataTypeAsText(pos, expected);
                    if (type_text &&
                        ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
                    {
                        if (!insertAlias(alias))
                            return false;

                        if (!mergeElement())
                            return false;

                        elements = {makeCast(elements[0], std::move(*type_text), pos)};
                        finished = true;
                        return true;
                    }
                }

                pos = old_pos;

                if (ParserIdentifier(/*allow_query_parameter=*/ true).parse(pos, alias, expected) &&
                    ParserToken(TokenType::Comma).ignore(pos, expected))
                {
                    action = Action::OPERAND;
                    if (!insertAlias(alias))
                        return false;

                    if (!mergeElement())
                        return false;

                    state = 1;
                    return true;
                }

                pos = old_pos;

                type_text = parseDataTypeAsText(pos, expected);
                if (type_text &&
                    ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
                {
                    if (!mergeElement())
                        return false;

                    elements = {makeCast(elements[0], std::move(*type_text), pos)};
                    finished = true;
                    return true;
                }

                return false;
            }

            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 1;
                return true;
            }
        }
        if (state == 1)
        {
            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                if (elements.size() != 2)
                    return false;

                ASTPtr argument = elements[0];

                /// The functional form carries the type as an ordinary argument, so the type is only
                /// known here when it is spelled out as a string.
                if (const auto * type_literal = elements[1]->as<ASTLiteral>();
                    type_literal && type_literal->value.getType() == Field::Types::String)
                    argument = exactArgument(argument, type_literal->value.safeGet<String>(), pos);

                const String function_name = is_try ? "accurateCastOrNull" : toString(toStringView(Keyword::CAST));
                elements = {makeASTFunction(function_name, std::move(argument), elements[1])};
                finished = true;
                return true;
            }
        }

        return true;
    }

private:
    /// The first argument, when it is a literal, kept as text. `CAST(0.1 AS Decimal256(76))` is exact
    /// because the `Decimal` reads those digits itself, instead of `0.1` being read as a `Float64`
    /// and rounded on the way. Which types read the text this way is only known once the type has
    /// been parsed, which is after the argument - hence keeping the text around.
    std::optional<LiteralAsText> literal_argument;

    /// Peeks at the first argument, without consuming it, before it is parsed as an expression. Only
    /// a whole argument can be replaced by its text, so the literal has to be followed by the end of
    /// the argument - the `AS` of `CAST(x AS T)` or of an alias, or the comma of `CAST(x, T)`.
    void rememberLiteralArgument(IParser::Pos pos)
    {
        if (!elements.empty() || !isCurrentElementEmpty())
            return;

        LiteralAsText literal;
        if (!parseLiteralAsText(pos, literal))
            return;

        /// The text keeps every round bracket inside it, while the expression parser reads a round bracket around a
        /// single element as a parenthesized expression: `[(1)]` and `((1))` are `[1]` and `1`. None of the types that
        /// read the text reads a tuple, so the text is taken from the parsed literal instead, as for `(0.1)` - see
        /// `exactCastArgument`.
        if (literal.has_round_bracket)
            return;

        /// An `Expected` of its own: this only looks ahead, and what it finds is not what the query
        /// is expected to hold at that position.
        Expected lookahead;
        if (pos->type != TokenType::Comma && !ParserKeyword(Keyword::AS).checkWithoutMoving(pos, lookahead))
            return;

        literal_argument = std::move(literal);
    }

    /// `argument` put back as text, when it is a literal and the target type reads the text more
    /// precisely - see `exactCastArgument`.
    [[nodiscard]] ASTPtr exactArgument(const ASTPtr & argument, const String & type_text, const IParser::Pos & pos) const
    {
        return exactCastArgument(argument, literal_argument, type_text, pos);
    }

    /// `TRY_CAST(x AS T)` is `accurateCastOrNull(x, 'T')`. It reads a literal argument as exactly as `CAST` does.
    [[nodiscard]] ASTPtr makeCast(const ASTPtr & argument, String type_text, const IParser::Pos & pos) const
    {
        auto exact_argument = exactArgument(argument, type_text, pos);
        if (is_try)
            return makeASTFunction("accurateCastOrNull", std::move(exact_argument), make_intrusive<ASTLiteral>(std::move(type_text)));
        return createFunctionCast(exact_argument, std::move(type_text));
    }

    const bool is_try;
};

enum class ExtractUnit : uint8_t
{
    None,
    Epoch,
    Dow,
    Doy,
    Isodow,
    Isoyear,
    Century,
    Decade,
    Millennium,
    TimezoneHour,
    TimezoneMinute,
};

/// Builds the AST corresponding to `EXTRACT(unit FROM expr)` /
/// `date_part('unit', expr)`. Exactly one of `interval_kind` (when
/// `extract_unit == ExtractUnit::None`) and `extract_unit` describes the unit.
static ASTPtr buildExtractTimePartAST(IntervalKind interval_kind, ExtractUnit extract_unit, const ASTPtr & expr)
{
    if (extract_unit == ExtractUnit::None)
        return makeASTFunction(interval_kind.toNameOfFunctionExtractTimePart(), expr);

    switch (extract_unit)
    {
        case ExtractUnit::Epoch:
            return makeASTFunction("toUnixTimestamp", expr);
        case ExtractUnit::Dow:
            /// PostgreSQL DOW: 0 = Sunday, 6 = Saturday (toDayOfWeek mode 2)
            return makeASTFunction("toDayOfWeek", expr, make_intrusive<ASTLiteral>(UInt64(2)));
        case ExtractUnit::Doy:
            return makeASTFunction("toDayOfYear", expr);
        case ExtractUnit::Isodow:
            /// ISO day of week: 1 = Monday, 7 = Sunday
            return makeASTFunction("toDayOfWeek", expr);
        case ExtractUnit::Isoyear:
            return makeASTFunction("toISOYear", expr);
        case ExtractUnit::Century:
            /// century = (year - 1) / 100 + 1
            /// `__toYearCalendarOnly` rejects `Interval` operands; the plain `toYear`
            /// accepts `IntervalYear` (used by `EXTRACT(YEAR FROM INTERVAL ...)`),
            /// which would otherwise let `EXTRACT(CENTURY FROM INTERVAL 5 YEAR)` slip
            /// through the same-kind contract and silently compute `(5-1)/100+1 = 1`.
            return makeASTFunction("plus",
                makeASTFunction("intDiv",
                    makeASTFunction("minus", makeASTFunction("__toYearCalendarOnly", expr), make_intrusive<ASTLiteral>(UInt64(1))),
                    make_intrusive<ASTLiteral>(UInt64(100))),
                make_intrusive<ASTLiteral>(UInt64(1)));
        case ExtractUnit::Decade:
            /// decade = year / 10
            return makeASTFunction("intDiv",
                makeASTFunction("__toYearCalendarOnly", expr),
                make_intrusive<ASTLiteral>(UInt64(10)));
        case ExtractUnit::Millennium:
            /// millennium = (year - 1) / 1000 + 1
            return makeASTFunction("plus",
                makeASTFunction("intDiv",
                    makeASTFunction("minus", makeASTFunction("__toYearCalendarOnly", expr), make_intrusive<ASTLiteral>(UInt64(1))),
                    make_intrusive<ASTLiteral>(UInt64(1000))),
                make_intrusive<ASTLiteral>(UInt64(1)));
        case ExtractUnit::TimezoneHour:
            /// `toInt64(...)` keeps the divisor signed without using a bare `Int64` literal,
            /// which would format as plain "3600" and re-parse as UInt64, breaking the AST
            /// roundtrip check.
            return makeASTFunction("intDiv",
                makeASTFunction("timezoneOffset", expr),
                makeASTFunction("toInt64", make_intrusive<ASTLiteral>(UInt64(3600))));
        case ExtractUnit::TimezoneMinute:
            return makeASTFunction("intDiv",
                makeASTFunction("modulo",
                    makeASTFunction("timezoneOffset", expr),
                    makeASTFunction("toInt64", make_intrusive<ASTLiteral>(UInt64(3600)))),
                makeASTFunction("toInt64", make_intrusive<ASTLiteral>(UInt64(60))));
        case ExtractUnit::None:
            UNREACHABLE();
    }
}

/// Maps a lowercased unit string to an `IntervalKind`, accepting the same
/// aliases that `parseIntervalKind` accepts as keywords for `EXTRACT`
/// (plurals like `years`, `SQL_TSI_*` forms, and short forms like `yy`, `mm`,
/// `ns`). Keep in sync with `parseIntervalKind.cpp`.
static bool tryParseIntervalKindFromLowerString(const std::string & unit_lower, IntervalKind & result)
{
    if (IntervalKind::tryParseString(unit_lower, result))
        return true;

    if (unit_lower == "nanoseconds" || unit_lower == "sql_tsi_nanosecond" || unit_lower == "ns")
    {
        result = IntervalKind::Kind::Nanosecond;
        return true;
    }
    if (unit_lower == "microseconds" || unit_lower == "sql_tsi_microsecond")
    {
        result = IntervalKind::Kind::Microsecond;
        return true;
    }
    if (unit_lower == "milliseconds" || unit_lower == "sql_tsi_millisecond" || unit_lower == "ms")
    {
        result = IntervalKind::Kind::Millisecond;
        return true;
    }
    if (unit_lower == "seconds" || unit_lower == "sql_tsi_second" || unit_lower == "ss" || unit_lower == "s")
    {
        result = IntervalKind::Kind::Second;
        return true;
    }
    if (unit_lower == "minutes" || unit_lower == "sql_tsi_minute" || unit_lower == "mi" || unit_lower == "n")
    {
        result = IntervalKind::Kind::Minute;
        return true;
    }
    if (unit_lower == "hours" || unit_lower == "sql_tsi_hour" || unit_lower == "hh" || unit_lower == "h")
    {
        result = IntervalKind::Kind::Hour;
        return true;
    }
    if (unit_lower == "days" || unit_lower == "sql_tsi_day" || unit_lower == "dd" || unit_lower == "d")
    {
        result = IntervalKind::Kind::Day;
        return true;
    }
    if (unit_lower == "weeks" || unit_lower == "sql_tsi_week" || unit_lower == "wk" || unit_lower == "ww")
    {
        result = IntervalKind::Kind::Week;
        return true;
    }
    if (unit_lower == "months" || unit_lower == "sql_tsi_month" || unit_lower == "mm" || unit_lower == "m")
    {
        result = IntervalKind::Kind::Month;
        return true;
    }
    if (unit_lower == "quarters" || unit_lower == "sql_tsi_quarter" || unit_lower == "qq" || unit_lower == "q")
    {
        result = IntervalKind::Kind::Quarter;
        return true;
    }
    if (unit_lower == "years" || unit_lower == "sql_tsi_year" || unit_lower == "yyyy" || unit_lower == "yy")
    {
        result = IntervalKind::Kind::Year;
        return true;
    }
    return false;
}

/// Parses a unit string (lowercased) like 'year' or 'epoch' into either an
/// IntervalKind (standard units) or an ExtractUnit (PostgreSQL-specific extra
/// units). Returns false if the string does not name a known unit.
static bool tryParseExtractUnitFromString(const std::string & unit_lower, IntervalKind & interval_kind, ExtractUnit & extract_unit)
{
    extract_unit = ExtractUnit::None;
    if (tryParseIntervalKindFromLowerString(unit_lower, interval_kind))
        return true;

    if (unit_lower == "epoch")
        extract_unit = ExtractUnit::Epoch;
    else if (unit_lower == "dow")
        extract_unit = ExtractUnit::Dow;
    else if (unit_lower == "doy")
        extract_unit = ExtractUnit::Doy;
    else if (unit_lower == "isodow")
        extract_unit = ExtractUnit::Isodow;
    else if (unit_lower == "isoyear")
        extract_unit = ExtractUnit::Isoyear;
    else if (unit_lower == "century")
        extract_unit = ExtractUnit::Century;
    else if (unit_lower == "decade")
        extract_unit = ExtractUnit::Decade;
    else if (unit_lower == "millennium")
        extract_unit = ExtractUnit::Millennium;
    else if (unit_lower == "timezone_hour")
        extract_unit = ExtractUnit::TimezoneHour;
    else if (unit_lower == "timezone_minute")
        extract_unit = ExtractUnit::TimezoneMinute;
    else
        return false;

    return true;
}

class ExtractLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingRoundBracket>
{
public:
    ExtractLayer() : LayerWithSeparator(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// extract(haystack, pattern) or EXTRACT(DAY FROM Date)
        ///
        /// Supports both standard interval kinds (YEAR, MONTH, DAY, etc.)
        /// and PostgreSQL-compatible extract-only units (EPOCH, DOW, DOY, ISODOW, ISOYEAR, CENTURY, DECADE, MILLENNIUM).
        ///
        /// 0. If we parse an extract unit and 'FROM' keyword (-> 2), otherwise (-> 1)
        /// 1. Basic parser
        /// 2. Parse closing bracket (finished)

        if (state == 0)
        {
            IParser::Pos begin = pos;
            ParserKeyword s_from(Keyword::FROM);

            if ((parseIntervalKind(pos, expected, interval_kind) || parseExtractOnlyUnit(pos, expected))
                && s_from.ignore(pos, expected))
            {
                state = 2;
                return true;
            }

            state = 1;
            pos = begin;
        }

        if (state == 1)
        {
            return LayerWithSeparator::parse(pos, expected, action);
        }

        if (state == 2)
        {
            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                finished = true;
                return true;
            }
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (state == 2)
        {
            if (elements.empty())
                return false;

            node = buildExtractTimePartAST(interval_kind, extract_unit, elements[0]);
        }
        else
        {
            node = makeASTFunction("extract", std::move(elements));
        }

        return true;
    }

private:
    IntervalKind interval_kind;
    ExtractUnit extract_unit = ExtractUnit::None;

    bool parseExtractOnlyUnit(IParser::Pos & pos, Expected & expected)
    {
        if (ParserKeyword(Keyword::EPOCH).ignore(pos, expected))
            extract_unit = ExtractUnit::Epoch;
        else if (ParserKeyword(Keyword::DOW).ignore(pos, expected))
            extract_unit = ExtractUnit::Dow;
        else if (ParserKeyword(Keyword::DOY).ignore(pos, expected))
            extract_unit = ExtractUnit::Doy;
        else if (ParserKeyword(Keyword::ISODOW).ignore(pos, expected))
            extract_unit = ExtractUnit::Isodow;
        else if (ParserKeyword(Keyword::ISOYEAR).ignore(pos, expected))
            extract_unit = ExtractUnit::Isoyear;
        else if (ParserKeyword(Keyword::CENTURY).ignore(pos, expected))
            extract_unit = ExtractUnit::Century;
        else if (ParserKeyword(Keyword::DECADE).ignore(pos, expected))
            extract_unit = ExtractUnit::Decade;
        else if (ParserKeyword(Keyword::MILLENNIUM).ignore(pos, expected))
            extract_unit = ExtractUnit::Millennium;
        else if (ParserKeyword(Keyword::TIMEZONE_HOUR).ignore(pos, expected))
            extract_unit = ExtractUnit::TimezoneHour;
        else if (ParserKeyword(Keyword::TIMEZONE_MINUTE).ignore(pos, expected))
            extract_unit = ExtractUnit::TimezoneMinute;
        else
            return false;

        return true;
    }
};

/// PostgreSQL-style `date_part('unit', expr)` is syntactic sugar for
/// `EXTRACT(unit FROM expr)`. The unit must be a constant string and is
/// recognised at parse time, producing the same AST as the `EXTRACT` form.
class DatePartLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingRoundBracket>
{
public:
    DatePartLayer() : LayerWithSeparator(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (elements.size() != 2)
            return false;

        const auto * literal = elements[0]->as<ASTLiteral>();
        if (!literal || literal->value.getType() != Field::Types::String)
            return false;

        const String unit_lower = Poco::toLower(literal->value.safeGet<String>());

        IntervalKind interval_kind;
        ExtractUnit extract_unit = ExtractUnit::None;
        if (!tryParseExtractUnitFromString(unit_lower, interval_kind, extract_unit))
            return false;

        node = buildExtractTimePartAST(interval_kind, extract_unit, elements[1]);
        return true;
    }
};

class SubstringLayer : public Layer
{
    bool comma_mode = false; /// true when the first separator was a comma
    bool second_separator_was_comma = false; /// true when the second separator was a comma
public:
    SubstringLayer() : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// Either SUBSTRING(expr FROM start [FOR length]) or SUBSTRING(expr, start, length, ...)
        ///
        /// 0: Parse first separator: FROM or comma (-> 1), or closing bracket
        ///    when a lambda is pending (round-trip for the merged-tuple lambda
        ///    sugar, see issue #104605)
        /// 1: Parse second separator: FOR or comma (-> 2)
        /// 2: Parse further commas, but only when every separator so far was a
        ///    comma, i.e. in the purely functional form (stays at 2)
        /// 1 or 2: Parse closing bracket (finished)

        if (state == 0)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                comma_mode = true;
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 1;
            }
            else if (action == Action::OPERATOR && ParserKeyword(Keyword::FROM).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 1;
            }
            /// Accept the one-argument form ONLY when a lambda operator is
            /// pending anywhere on the operators stack. This is the AST shape
            /// produced by the documented lambda-merging sugar (`mapApply`,
            /// `arrayFold`, …): the formatter emits `substring((x, y) -> z)`
            /// for `substring(lambda(tuple(x, y), z))` and the re-parser must
            /// accept that exact form to keep the AST format/re-parse
            /// round-trip invariant in `executeQueryImpl`. We must scan the
            /// whole stack — and not just the top via `previousType` — because
            /// a lambda body can leave higher-priority binary operators above
            /// the `lambda` operator (e.g. `[..., Lambda, Plus]` for
            /// `(x) -> x + 1`); `mergeElement` below drains them in priority
            /// order before combining the lambda. Bare `substring(x)`
            /// continues to fail with `SYNTAX_ERROR` at parse time —
            /// `02154_parser_backtracking` depends on this for
            /// exponential-backtracking protection. See issue #104605.
            else if (hasPendingOperator(OperatorType::Lambda)
                && ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                finished = true;
            }
        }

        if (state == 1)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                second_separator_was_comma = true;
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 2;
            }
            else if (action == Action::OPERATOR && ParserKeyword(Keyword::FOR).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 2;
            }
        }
        /// In the purely functional form, accept further arguments so that a too-long call is
        /// reported by the function as `NUMBER_OF_ARGUMENTS_DOESNT_MATCH` rather than as a
        /// syntax error. `substr`/`mid`/`byteSlice` go through the generic `FunctionLayer` and
        /// already accept any argument count, so a definition that was persisted after DDL
        /// normalization rewrote one of them to `substring` (see `canonicalNameCanReparseShape`
        /// in `FunctionNameNormalizer.cpp`, which now prevents that rewrite) would otherwise
        /// not re-parse.
        /// Both flags are required: a further comma is accepted only when EVERY separator so
        /// far was a comma, so a form that used the SQL-standard FROM or FOR keyword anywhere
        /// keeps its fixed shape and stays a syntax error, exactly as before this change.
        else if (comma_mode && second_separator_was_comma && state == 2)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;
            }
        }

        if (state == 1 || state == 2)
        {
            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                finished = true;
            }
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        node = makeASTFunction("substring", std::move(elements));
        return true;
    }
};

class OverlayLayer : public Layer
{
    String function_name;
    bool keyword_mode = false; /// true after seeing PLACING, locks to SQL standard syntax
    bool comma_mode = false;   /// true after seeing a comma, locks to functional syntax
public:
    explicit OverlayLayer(String function_name_)
        : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true)
        , function_name(std::move(function_name_))
    {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// Two mutually exclusive forms, locked by the first separator:
        ///   Keyword mode:  OVERLAY(string PLACING replacement FROM start [FOR length])
        ///   Comma mode:    overlay(string, replacement, start[, length])

        if (state == 0)
        {
            if (!keyword_mode && ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                comma_mode = true;
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 1;
            }
            else if (!comma_mode && action == Action::OPERATOR && ParserKeyword(Keyword::PLACING).ignore(pos, expected))
            {
                keyword_mode = true;
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 1;
            }
        }

        if (state == 1)
        {
            if (comma_mode && ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 2;
            }
            else if (keyword_mode && action == Action::OPERATOR && ParserKeyword(Keyword::FROM).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 2;
            }
        }

        if (state == 2)
        {
            if (comma_mode && ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 3;
            }
            else if (keyword_mode && action == Action::OPERATOR && ParserKeyword(Keyword::FOR).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 3;
            }
        }

        /// In comma mode, accept extra arguments so the function itself
        /// can report NUMBER_OF_ARGUMENTS_DOESNT_MATCH instead of a syntax error.
        if (comma_mode && state == 3)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;
            }
        }

        /// In comma mode, allow closing bracket in any state so that calls with
        /// too few arguments are rejected by the function, not the parser.
        /// In keyword mode, require at least FROM (state >= 2) before closing.
        if (!finished
            && ((comma_mode && state >= 0) || (keyword_mode && state >= 2) || state == 0)
            && ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
        {
            if (!mergeElement())
                return false;

            finished = true;
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        node = makeASTFunction(function_name, std::move(elements));
        return true;
    }
};

class PositionLayer : public Layer
{
public:
    PositionLayer() : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// position(haystack, needle[, start_pos]) or position(needle IN haystack)
        ///
        /// 0: Parse separator: comma (-> 1) or IN (-> 2), or closing bracket
        ///    when a lambda is pending (round-trip for the merged-tuple lambda
        ///    sugar, see issue #104605)
        /// 1: Parse second separator: comma
        /// 1 or 2: Parse closing bracket (finished)

        if (state == 0)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 1;
            }
            else if (action == Action::OPERATOR && ParserKeyword(Keyword::IN).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                state = 2;
            }
            /// Accept the one-argument form ONLY when a lambda operator is
            /// pending anywhere on the operators stack. This is the AST shape
            /// produced by the documented lambda-merging sugar: the formatter
            /// emits `position((x, y) -> z)` for `position(lambda(tuple(x, y), z))`
            /// and the re-parser must accept that exact form to keep the
            /// round-trip invariant. We must scan the whole stack — and not
            /// just the top via `previousType` — because a lambda body can
            /// leave higher-priority binary operators above the `lambda`
            /// operator (e.g. `[..., Lambda, Plus]` for `(x) -> x + 1`);
            /// `mergeElement` drains them in priority order before combining
            /// the lambda. Bare `position(x)` continues to fail with
            /// `SYNTAX_ERROR` — `02154_parser_backtracking` depends on this.
            /// See issue #104605.
            else if (hasPendingOperator(OperatorType::Lambda)
                && ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                finished = true;
            }
        }

        if (state == 1)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;
            }
        }

        if (state == 1 || state == 2)
        {
            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                finished = true;
            }
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (state == 2 && elements.size() == 2)
            std::swap(elements[1], elements[0]);

        node = makeASTFunction("position", std::move(elements));
        return true;
    }
};

class ExistsLayer : public Layer
{
public:
    ExistsLayer() : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & /*action*/) override
    {
        ASTPtr node;

        // Recursion
        if (!ParserSelectWithUnionQuery().parse(pos, node, expected))
            return false;

        if (!ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            return false;

        auto subquery = make_intrusive<ASTSubquery>(std::move(node));
        elements = {makeASTOperator("exists", subquery)};

        finished = true;

        return true;
    }
};

class TrimLayer : public Layer
{
public:
    TrimLayer(bool trim_left_, bool trim_right_)
        : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true)
        , trim_left(trim_left_)
        , trim_right(trim_right_)
    {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// Handles all possible TRIM/LTRIM/RTRIM call variants
        ///
        /// 0: If flags 'trim_left' and 'trim_right' are set (-> 2).
        ///    If not, try to parse 'BOTH', 'LEADING', 'TRAILING' keywords,
        ///    then if char_override (-> 1), else (-> 2)
        /// 1. Parse 'FROM' keyword (-> 2)
        /// 2. Parse closing token, choose name, add arguments (finished)

        if (state == 0)
        {
            if (!trim_left && !trim_right)
            {
                if (ParserKeyword(Keyword::BOTH).ignore(pos, expected))
                {
                    trim_left = true;
                    trim_right = true;
                    char_override = true;
                }
                else if (ParserKeyword(Keyword::LEADING).ignore(pos, expected))
                {
                    trim_left = true;
                    char_override = true;
                }
                else if (ParserKeyword(Keyword::TRAILING).ignore(pos, expected))
                {
                    trim_right = true;
                    char_override = true;
                }
                else
                {
                    trim_left = true;
                    trim_right = true;
                }

                if (char_override)
                    state = 1;
                else
                    state = 2;
            }
            else
            {
                state = 2;
            }
        }

        if (state == 1)
        {
            if (ParserKeyword(Keyword::FROM).ignore(pos, expected))
            {
                action = Action::OPERAND;

                if (!mergeElement())
                    return false;

                to_remove = std::move(elements[0]);
                elements.clear();

                state = 2;
            }
        }

        if (state == 2)
        {
            if (ParserToken(TokenType::Comma).ignore(pos, expected))
            {
                action = Action::OPERAND;
                return mergeElement();
            }

            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                if (trim_left && trim_right)
                    function_name = "trimBoth";
                else if (trim_left)
                    function_name = "trimLeft";
                else
                    function_name = "trimRight";

                if (char_override && to_remove)
                {
                    elements.push_back(std::move(to_remove));
                }
                finished = true;
            }
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        node = makeASTFunction(function_name, std::move(elements));
        return true;
    }

private:
    bool trim_left;
    bool trim_right;
    bool char_override = false;

    ASTPtr to_remove;
    String function_name;
};

/// The unit of `dateAdd(second, 1, d)` and `dateDiff(second, a, b)` is a bare interval kind followed by a comma.
/// Otherwise the first argument is an ordinary expression, such as the column `d.x` of the table `d` or `s + 1`.
static bool parseIntervalKindArgument(IParser::Pos & pos, Expected & expected, IntervalKind & interval_kind)
{
    IParser::Pos begin = pos;
    if (parseIntervalKind(pos, expected, interval_kind) && ParserToken(TokenType::Comma).ignore(pos, expected))
        return true;

    pos = begin;
    return false;
}

class DateAddLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingRoundBracket>
{
public:
    explicit DateAddLayer(const char * function_name_)
        : LayerWithSeparator(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true), function_name(function_name_) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// DATEADD(YEAR, 1, date) or DATEADD(INTERVAL 1 YEAR, date);
        ///
        /// 0. Try to parse interval_kind (-> 1)
        /// 1. Basic parser

        if (state == 0)
        {
            if (parseIntervalKindArgument(pos, expected, interval_kind))
            {
                action = Action::OPERAND;
                parsed_interval_kind = true;
            }

            state = 1;
        }

        if (state == 1)
        {
            return LayerWithSeparator::parse(pos, expected, action);
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (parsed_interval_kind)
        {
            if (elements.size() != 2)
                return false;

            elements[0] = makeASTFunction(interval_kind.toNameOfFunctionToIntervalDataType(), elements[0]);
            node = makeASTFunction(function_name, elements[1], elements[0]);
        }
        else
            node = makeASTFunction(function_name, std::move(elements));

        return true;
    }

private:
    IntervalKind interval_kind;
    const char * function_name;
    bool parsed_interval_kind = false;
};

bool isDateDiffFunctionName(std::string_view name)
{
    return equalsCaseInsensitive(name, "datediff") || equalsCaseInsensitive(name, "date_diff")
        || equalsCaseInsensitive(name, "timestampdiff") || equalsCaseInsensitive(name, "timestamp_diff");
}

class DateDiffLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingRoundBracket>
{
public:
    DateDiffLayer() : LayerWithSeparator(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// 0. Try to parse interval_kind (-> 1)
        /// 1. Basic parser

        if (state == 0)
        {
            parsed_interval_kind = parseIntervalKindArgument(pos, expected, interval_kind);
            state = 1;
        }

        if (state == 1)
        {
            return LayerWithSeparator::parse(pos, expected, action);
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (parsed_interval_kind)
        {
            if (elements.size() == 2)
                node = makeASTFunction("dateDiff", make_intrusive<ASTLiteral>(interval_kind.toDateDiffUnit()), elements[0], elements[1]);
            else if (elements.size() == 3)
                node = makeASTFunction("dateDiff", make_intrusive<ASTLiteral>(interval_kind.toDateDiffUnit()), elements[0], elements[1], elements[2]);
            else
                return false;
        }
        else
        {
            node = makeASTFunction("dateDiff", std::move(elements));
        }
        return true;
    }

private:
    IntervalKind interval_kind;
    bool parsed_interval_kind = false;
};

class TupleLayer : public LayerWithSeparator<TokenType::Comma, TokenType::ClosingRoundBracket>
{
public:
    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        bool result = LayerWithSeparator::parse(pos, expected, action);

        /// Check that after the tuple(...) function there is no lambdas operator
        if (finished && pos->type == TokenType::Arrow)
            return false;

        return result;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        node = makeASTFunction("tuple", std::move(elements));
        return true;
    }
};


/// Parses a compound interval literal string according to the SQL-standard
/// field separators. See IntervalLayer::parse for the full list of supported
/// combinations. Returns nullopt on failure.
struct ParsedCompoundInterval
{
    VectorWithMemoryTracking<std::pair<UInt64, IntervalKind>> parts;
    /// Sign of the whole compound expression (from an optional leading +/- sign).
    bool is_negative = false;
};

static std::optional<ParsedCompoundInterval> parseCompoundIntervalString(
    const String & literal,
    IntervalKind from_kind,
    IntervalKind to_kind)
{
    using Kind = IntervalKind::Kind;

    /// Each entry describes an interval kind and the separator character that precedes it
    /// (0 means no separator — it is the first field in its group).
    struct KindWithSeparator
    {
        Kind kind;
        char separator_before;
    };

    static const VectorWithMemoryTracking<KindWithSeparator> year_month_group = {
        {Kind::Year, 0},
        {Kind::Month, '-'},
    };

    static const VectorWithMemoryTracking<KindWithSeparator> day_time_group = {
        {Kind::Day, 0},
        {Kind::Hour, ' '},
        {Kind::Minute, ':'},
        {Kind::Second, ':'},
    };

    /// Extract the sub-range [from_kind .. to_kind] from a group.
    auto extract_range = [](const VectorWithMemoryTracking<KindWithSeparator> & group, Kind from, Kind to)
        -> VectorWithMemoryTracking<KindWithSeparator>
    {
        size_t from_idx = group.size();
        size_t to_idx = group.size();
        for (size_t i = 0; i < group.size(); ++i)
        {
            if (group[i].kind == from)
                from_idx = i;
            if (group[i].kind == to)
                to_idx = i;
        }
        if (from_idx >= group.size() || to_idx >= group.size() || from_idx >= to_idx)
            return {};
        return {group.begin() + from_idx, group.begin() + to_idx + 1};
    };

    auto range = extract_range(year_month_group, from_kind, to_kind);
    if (range.empty())
        range = extract_range(day_time_group, from_kind, to_kind);
    if (range.empty())
        return {};

    /// Parse the string according to the expected separators.
    /// Per SQL standard, the sign on the leading field applies to the whole literal.
    /// All component values are stored as UInt64; the caller applies negate() to the
    /// whole toInterval*() AST node when is_negative is set.  This ensures the AST
    /// round-trips correctly (negative Int64 literals format as -N which re-parses
    /// as negate(N), causing an AST inconsistency check failure).
    ParsedCompoundInterval parsed;
    size_t str_pos = 0;

    for (size_t i = 0; i < range.size(); ++i)
    {
        /// Expect separator before every field except the first.
        if (i > 0)
        {
            if (str_pos >= literal.size() || literal[str_pos] != range[i].separator_before)
                return {};
            ++str_pos;
        }

        /// Parse digits; an optional +/- sign is allowed only on the leading field
        /// and applies to all components of the compound literal.
        if (i == 0 && str_pos < literal.size() && (literal[str_pos] == '+' || literal[str_pos] == '-'))
        {
            parsed.is_negative = (literal[str_pos] == '-');
            ++str_pos;
        }
        size_t digits_start = str_pos;
        while (str_pos < literal.size() && literal[str_pos] >= '0' && literal[str_pos] <= '9')
            ++str_pos;

        if (str_pos == digits_start) /// no digits found
            return {};

        UInt64 uvalue = 0;
        auto [ptr, ec] = std::from_chars(literal.data() + digits_start, literal.data() + str_pos, uvalue);
        if (ec != std::errc() || ptr != literal.data() + str_pos)
            return {};

        if (i == 0)
        {
            /// Leading field: limited to Int64 range to avoid sign-flip.
            if (uvalue > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                return {};
        }
        else
        {
            /// Non-leading fields: constrained per SQL standard.
            /// MONTH 0-11, HOUR 0-23, MINUTE 0-59, SECOND 0-59.
            UInt64 max_value = 0;
            switch (range[i].kind)
            {
                case Kind::Month: max_value = 11; break;
                case Kind::Hour: max_value = 23; break;
                case Kind::Minute: max_value = 59; break;
                case Kind::Second: max_value = 59; break;
                default: max_value = 59; break;
            }
            if (uvalue > max_value)
                return {};
        }

        parsed.parts.emplace_back(uvalue, IntervalKind{range[i].kind});
    }

    /// The entire string must be consumed.
    if (str_pos != literal.size())
        return {};

    return parsed;
}


class IntervalLayer : public Layer
{
public:
    IntervalLayer() : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// Supported INTERVAL syntax variants:
        ///
        ///   (a) INTERVAL <expr> <kind>
        ///       A single expression followed by an interval kind keyword.
        ///       Example: INTERVAL 1 HOUR, INTERVAL (1 + 2) DAY
        ///
        ///   (b) INTERVAL '<number> <kind> [<number> <kind> ...]'
        ///       A string literal containing one or more <number> <kind> pairs.
        ///       Example: INTERVAL '1 HOUR', INTERVAL '1 HOUR 30 MINUTE'
        ///
        ///   (c) INTERVAL '<compound>' <from_kind> TO <to_kind>
        ///       A string literal in compound format with a range of interval kinds.
        ///       The string is parsed according to the SQL-standard field separators:
        ///         Year-Month group: YEAR TO MONTH         format: Y-M
        ///         Day-Time group:   DAY TO HOUR           format: D H
        ///                           DAY TO MINUTE          format: D H:M
        ///                           DAY TO SECOND          format: D H:M:S
        ///                           HOUR TO MINUTE         format: H:M
        ///                           HOUR TO SECOND         format: H:M:S
        ///                           MINUTE TO SECOND       format: M:S
        ///       An optional leading +/- sign applies to all components.
        ///       Example: INTERVAL '1:30' HOUR TO MINUTE
        ///                INTERVAL '-2-6' YEAR TO MONTH
        ///                INTERVAL '5 12:30:45' DAY TO SECOND
        ///
        /// Parse states:
        /// 0. Try to parse a string literal for cases (b) and (c) (-> 1)
        /// 1. Fall back: parse <expr> <kind> for case (a)

        if (state == 0)
        {
            state = 1;

            auto begin = pos;
            auto init_expected = expected.save();
            ASTPtr string_literal;
            String literal;

            /// A string literal after the INTERVAL keyword:
            /// the literal can be a part of an expression or
            /// include Number and INTERVAL TYPE at the same time.
            if (ParserStringLiteral{}.parse(pos, string_literal, expected)
                && string_literal->as<ASTLiteral &>().value.tryGet(literal))
            {
                Tokens tokens(literal.data(), literal.data() + literal.size());
                IParser::Pos token_pos(tokens, pos.max_depth, pos.max_backtracks);
                Expected token_expected;
                ASTPtr expr;

                if (!ParserNumber{}.parse(token_pos, expr, token_expected))
                {
                    /// Case (c) when ParserNumber fails:
                    /// Strings like '-1:30' cause the tokenizer to split '-' as a separate
                    /// token, so ParserNumber does not consume the whole literal.
                    /// Try compound TO syntax directly.
                    if (!tryParseCompoundIntervalTO(literal, pos, expected))
                        return false;
                    return true;
                }

                /// Case (b): INTERVAL '1' HOUR — single number, no interval kind inside.
                /// Back to begin so the number is re-parsed as a regular expression.
                if (!token_pos.isValid())
                {
                    pos = begin;
                    expected.restore(init_expected);
                    return true;
                }

                /// Case (b): INTERVAL '1 HOUR' or INTERVAL '1 HOUR 30 MINUTE'
                if (!parseIntervalKind(token_pos, token_expected, interval_kind))
                {
                    /// Case (c) when ParserNumber succeeds partially:
                    /// For '1:30', ParserNumber parses '1' but ':30' is not an interval
                    /// kind. Fall back to compound TO syntax.
                    if (!tryParseCompoundIntervalTO(literal, pos, expected))
                        return false;
                    return true;
                }

                pushResult(makeASTFunction(interval_kind.toNameOfFunctionToIntervalDataType(), expr));

                /// Continue parsing remaining <number> <kind> pairs inside the string.
                while (token_pos.isValid())
                {
                    if (!ParserNumber{}.parse(token_pos, expr, token_expected) ||
                        !parseIntervalKind(token_pos, token_expected, interval_kind))
                        return false;

                    pushResult(makeASTFunction(interval_kind.toNameOfFunctionToIntervalDataType(), expr));
                }

                finished = true;
            }
            return true;
        }

        /// Case (a): INTERVAL <expr> <kind>
        if (state == 1)
        {
            if (action == Action::OPERATOR && parseIntervalKind(pos, expected, interval_kind))
            {
                if (!mergeElement())
                    return false;

                elements = {makeASTFunction(interval_kind.toNameOfFunctionToIntervalDataType(), elements)};
                finished = true;
            }
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (elements.size() == 1)
            node = elements[0];
        else
            node = makeASTOperator("tuple", std::move(elements));

        return true;
    }

private:
    IntervalKind interval_kind;

    /// Try to parse INTERVAL '<compound>' <from_kind> TO <to_kind>.
    /// On success, pushes toInterval*() nodes (wrapped with negate() if needed)
    /// and sets finished = true. Returns false on parse failure.
    bool tryParseCompoundIntervalTO(const String & literal, IParser::Pos & pos, Expected & expected)
    {
        IntervalKind from_kind;
        IntervalKind to_kind;
        if (!parseIntervalKind(pos, expected, from_kind)
            || !ParserKeyword(Keyword::TO).ignore(pos, expected)
            || !parseIntervalKind(pos, expected, to_kind))
            return false;

        auto compound = parseCompoundIntervalString(literal, from_kind, to_kind);
        if (!compound)
            return false;

        for (const auto & [value, kind] : compound->parts)
        {
            auto interval_node = makeASTFunction(
                kind.toNameOfFunctionToIntervalDataType(),
                make_intrusive<ASTLiteral>(Field(value)));
            pushResult(compound->is_negative
                ? makeASTFunction("negate", std::move(interval_node))
                : std::move(interval_node));
        }

        finished = true;
        return true;
    }
};

class CaseLayer : public Layer
{
public:
    CaseLayer() : Layer(/*allow_alias*/ true, /*allow_alias_without_as_keyword*/ true) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        /// CASE [x] WHEN expr THEN expr [WHEN expr THEN expr [...]] [ELSE expr] END
        ///
        /// 0. Check if we have case expression [x] (-> 1)
        /// 1. Parse keywords: WHEN (-> 2), ELSE (-> 3), END (finished)
        /// 2. Parse THEN keyword (-> 1)
        /// 3. Parse END keyword (finished)

        if (state == 0)
        {
            auto old_pos = pos;
            has_case_expr = !ParserKeyword(Keyword::WHEN).ignore(pos, expected);
            pos = old_pos;

            state = 1;
        }

        if (state == 1)
        {
            if (ParserKeyword(Keyword::WHEN).ignore(pos, expected))
            {
                if ((has_case_expr || !elements.empty()) && !mergeElement())
                    return false;

                action = Action::OPERAND;
                state = 2;
            }
            else if (ParserKeyword(Keyword::ELSE).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                action = Action::OPERAND;
                state = 3;
            }
            else if (ParserKeyword(Keyword::END).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                Field field_with_null;
                ASTLiteral null_literal(field_with_null);
                elements.push_back(make_intrusive<ASTLiteral>(null_literal));

                if (has_case_expr)
                    elements = {makeASTFunction("caseWithExpression", elements)};
                else
                    elements = {makeASTFunction("multiIf", elements)};
                finished = true;
            }
        }

        if (state == 2)
        {
            if (ParserKeyword(Keyword::THEN).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                action = Action::OPERAND;
                state = 1;
            }
        }

        if (state == 3)
        {
            if (ParserKeyword(Keyword::END).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                if (has_case_expr)
                    elements = {makeASTFunction("caseWithExpression", elements)};
                else
                    elements = {makeASTFunction("multiIf", elements)};

                finished = true;
            }
        }

        return true;
    }

private:
    bool has_case_expr{};
};

/// Layer for table function 'obfuscate'
class ObfuscateLayer : public Layer
{
public:
    bool getResult(ASTPtr & node) override
    {
        node = makeASTFunction("obfuscate", std::move(elements));
        return true;
    }

    bool parse(IParser::Pos & pos, Expected & expected, Action & /*action*/) override
    {
        /// obfuscate(SELECT ...)
        ///
        /// 0. Parse the SELECT query (finished)

        ASTPtr query;

        bool maybe_an_subquery = pos->type == TokenType::OpeningRoundBracket;

        if (!ParserSelectWithUnionQuery().parse(pos, query, expected))
            return false;

        auto & select_ast = query->as<ASTSelectWithUnionQuery &>();
        if (select_ast.list_of_selects->children.size() == 1 && maybe_an_subquery)
        {
            // It's an subquery. Bail out.
            return false;
        }

        pushResult(query);

        if (!ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            return false;

        finished = true;
        return true;
    }
};

/// Layer for table function 'view' and 'viewIfPermitted'
class ViewLayer : public Layer
{
public:
    explicit ViewLayer(bool if_permitted_) : if_permitted(if_permitted_) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & /*action*/) override
    {
        /// view(SELECT ...)
        /// viewIfPermitted(SELECT ... ELSE func(...))
        ///
        /// 0. Parse the SELECT query and if 'if_permitted' parse 'ELSE' keyword (-> 1) else (finished)
        /// 1. Parse closing token

        if (state == 0)
        {
            ASTPtr query;

            bool maybe_an_subquery = pos->type == TokenType::OpeningRoundBracket;

            if (!ParserSelectWithUnionQuery().parse(pos, query, expected))
                return false;

            auto & select_ast = query->as<ASTSelectWithUnionQuery &>();
            if (select_ast.list_of_selects->children.size() == 1 && maybe_an_subquery)
            {
                // It's an subquery. Bail out.
                return false;
            }

            pushResult(query);

            if (!if_permitted)
            {
                if (!ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
                    return false;

                finished = true;
                return true;
            }

            if (!ParserKeyword{Keyword::ELSE}.ignore(pos, expected))
                return false;

            state = 1;
            return true;
        }

        if (state == 1)
        {
            if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            {
                if (!mergeElement())
                    return false;

                finished = true;
            }
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        if (if_permitted)
        {
            /// The `ELSE` branch is a table function.
            if (elements.size() == 2)
                if (auto * else_function = elements[1]->as<ASTFunction>())
                    else_function->setKind(ASTFunction::Kind::TABLE_FUNCTION);
            node = makeASTFunction("viewIfPermitted", std::move(elements));
        }
        else
            node = makeASTFunction("view", std::move(elements));

        return true;
    }

private:
    bool if_permitted;
};

struct FailedEvalQueryReadings
{
    UnorderedSetWithMemoryTracking<const char *> positions;
};

/// Layer for table function `eval`, which accepts either a usual expression argument
/// or a bare `SELECT` query argument. The query argument is wrapped into a subquery,
/// so `eval(SELECT ...)` is just syntactic sugar for `eval((SELECT ...))`.
class EvalLayer : public Layer
{
public:
    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        if (state == 0)
        {
            state = 1;

            /// The reading as a query depends only on where the argument starts, and a failed one changes neither `pos` nor `expected`.
            if (!expected.failed_eval_query_readings)
                expected.failed_eval_query_readings = std::make_shared<FailedEvalQueryReadings>();
            const auto failed_readings = expected.failed_eval_query_readings;

            if (!failed_readings->positions.contains(pos->begin))
            {
                ASTPtr query;
                auto select_pos = pos;
                auto select_expected = expected;
                /// The speculation keeps its failed keyword readings to itself, as its variants may be discarded.
                select_expected.failed_keyword_readings = nullptr;
                select_expected.failed_subquery_readings = nullptr;
                select_expected.failed_literal_readings = nullptr;
                select_expected.failed_data_type_readings = nullptr;

                if (ParserSelectWithUnionQuery().parse(select_pos, query, select_expected)
                    && ParserToken(TokenType::ClosingRoundBracket).ignore(select_pos, select_expected))
                {
                    pos = select_pos;
                    select_expected.failed_keyword_readings = expected.failed_keyword_readings;
                    select_expected.failed_subquery_readings = expected.failed_subquery_readings;
                    select_expected.failed_literal_readings = expected.failed_literal_readings;
                    select_expected.failed_data_type_readings = expected.failed_data_type_readings;
                    expected = select_expected;
                    elements = {make_intrusive<ASTSubquery>(std::move(query))};
                    finished = true;
                    return true;
                }
                failed_readings->positions.insert(pos->begin);
            }
        }

        if (ParserToken(TokenType::Comma).ignore(pos, expected))
        {
            action = Action::OPERAND;
            return mergeElement();
        }

        if (ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
        {
            action = Action::OPERATOR;

            if (!isCurrentElementEmpty() || !elements.empty())
                if (!mergeElement())
                    return false;

            finished = true;
        }

        return true;
    }

protected:
    bool getResultImpl(ASTPtr & node) override
    {
        node = makeASTFunction("eval", std::move(elements));
        return true;
    }
};

/// Layer for the function `body`, which is the request body argument of the `url` table function.
/// In addition to the usual function arguments, it accepts a `SELECT` query with output options, as `ParserQueryWithOutput`
/// parses them, either bare or in parentheses: `body(SELECT ... FORMAT f)` and `body((SELECT ... FORMAT f))` are
/// syntactic sugar for `body((SELECT ...), 'f')`, and `body(SELECT ...)` for `body((SELECT ...))`.
/// `SETTINGS` after `FORMAT` are moved into the query, because a subquery has no output options.
/// `INTO OUTFILE` is not supported.
class BodyLayer : public FunctionLayer
{
public:
    explicit BodyLayer(bool allow_function_parameters_) : FunctionLayer("body", allow_function_parameters_) {}

    bool parse(IParser::Pos & pos, Expected & expected, Action & action) override
    {
        if (state == 0 && !tried_query)
        {
            tried_query = true;

            /// The query is parsed at `pos` itself, and not at its copy, so that the backtracks of an unsuccessful
            /// attempt are counted against `max_parser_backtracks` when the position is restored.
            const auto begin = pos;
            auto query_expected = expected;
            ASTs arguments;

            switch (parseQueryArgument(pos, query_expected, arguments))
            {
                case QueryArgument::None:
                {
                    pos = begin;
                    break;
                }
                case QueryArgument::Operand:
                {
                    /// The subquery is already parsed: continue with the usual parsing right after it instead of
                    /// parsing it again. Otherwise every level of nested `body((SELECT ...))` doubles the work.
                    expected = query_expected;
                    pushOperand(std::move(arguments.front()));
                    action = Action::OPERATOR;
                    state = 1;
                    break;
                }
                case QueryArgument::AllArguments:
                {
                    expected = query_expected;
                    elements = std::move(arguments);
                    /// Arguments are parsed, create the function.
                    state = 2;
                    break;
                }
            }
        }

        return FunctionLayer::parse(pos, expected, action);
    }

private:
    enum class QueryArgument : uint8_t
    {
        /// It is not a query: use the usual parsing of the function arguments.
        None,
        /// A parenthesized query without output options: it is a usual subquery operand,
        /// and the position is right after its closing bracket.
        Operand,
        /// The query is the complete list of arguments, and the closing bracket of the function is parsed.
        AllArguments,
    };

    static QueryArgument parseQueryArgument(IParser::Pos & pos, Expected & expected, ASTs & arguments)
    {
        const bool in_parentheses = ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected);

        /// A query in parentheses can itself start with a parenthesized operand of a set operation. This is how a query
        /// with the settings of the whole query is formatted: `body(((SELECT 1) UNION ALL (SELECT 2 UNION ALL SELECT 3) SETTINGS ...))`.
        if (!ParserKeyword(Keyword::SELECT).checkWithoutMoving(pos, expected) && !ParserKeyword(Keyword::WITH).checkWithoutMoving(pos, expected)
            && !(in_parentheses && pos->type == TokenType::OpeningRoundBracket))
            return QueryArgument::None;

        ASTPtr query;
        if (!ParserQueryWithOutput(pos->end).parse(pos, query, expected))
            return QueryArgument::None;

        if (in_parentheses && !ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            return QueryArgument::None;

        auto * select = query->as<ASTSelectWithUnionQuery>();
        if (!select || select->out_file)
            return QueryArgument::None;

        /// Without output options, a parenthesized query is a usual subquery argument.
        if (in_parentheses && !select->format_ast && !select->settings_ast)
        {
            arguments = {make_intrusive<ASTSubquery>(std::move(query))};
            return QueryArgument::Operand;
        }

        ASTPtr format;
        if (select->format_ast)
        {
            format = make_intrusive<ASTLiteral>(getIdentifierName(select->format_ast));
        }
        else if (in_parentheses && ParserToken(TokenType::Comma).ignore(pos, expected))
        {
            /// `body((SELECT ... SETTINGS ...), 'format')` is how the settings of the whole query are formatted
            /// when they cannot be moved into its last `SELECT`, see `moveSettingsIntoQuery`.
            if (!ParserStringLiteral().parse(pos, format, expected))
                return QueryArgument::None;
        }

        if (!ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            return QueryArgument::None;

        ASTPtr settings = select->settings_ast;
        ASTQueryWithOutput::resetOutputASTIfExist(*select);

        if (settings)
            moveSettingsIntoQuery(query, std::move(settings));

        arguments = {make_intrusive<ASTSubquery>(std::move(query))};
        if (format)
            arguments.push_back(std::move(format));
        return QueryArgument::AllArguments;
    }

    /// Makes `settings`, which are the output option of `query`, a part of the query, keeping them at the scope of the whole query.
    static void moveSettingsIntoQuery(ASTPtr & query, ASTPtr settings)
    {
        /// Parentheses around the whole query do not change the scope.
        while (true)
        {
            const auto & selects = query->as<ASTSelectWithUnionQuery &>().list_of_selects->children;
            if (selects.size() != 1 || !selects.front()->as<ASTSelectWithUnionQuery>())
                break;
            query = ASTPtr(selects.front());
        }

        auto & select_with_union = query->as<ASTSelectWithUnionQuery &>();

        /// The query tree applies the `SETTINGS` clause of the last `SELECT` to the whole query, also to a `UNION`.
        if (auto * last_select = select_with_union.list_of_selects->children.back()->as<ASTSelectQuery>())
        {
            if (auto own_settings = last_select->settings())
            {
                auto & target = own_settings->as<ASTSetQuery &>();
                const auto & source = settings->as<const ASTSetQuery &>();
                target.changes.insert(target.changes.end(), source.changes.begin(), source.changes.end());
                target.default_settings.insert(target.default_settings.end(), source.default_settings.begin(), source.default_settings.end());
                target.query_parameters.insert(target.query_parameters.end(), source.query_parameters.begin(), source.query_parameters.end());
            }
            else
            {
                last_select->setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings));
            }
            return;
        }

        /// The last operand is a set operation in parentheses, e.g. `SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT 3)`.
        /// Its own `SETTINGS` clause would apply to that operand only, so the settings stay at the whole query,
        /// which the query tree applies to every operand.
        select_with_union.settings_ast = std::move(settings);
        select_with_union.children.push_back(select_with_union.settings_ast);
    }

    bool tried_query = false;
};

/// We use Layers to parse elements consisting of other elements.
/// In some cases, we are interested in the first element that is an identifier
/// e.g. for a table function it would be the name of the function
static bool isFirstIdentifier(ParserExpressionImpl::Layers & layers)
{
    return layers.size() == 1 && dynamic_cast<ExpressionLayer *>(layers.front().get()) != nullptr;
}

static std::unique_ptr<Layer> getFunctionLayer(ASTPtr identifier, bool is_table_function, bool is_first_identifier, bool allow_function_parameters_ = true)
{
    /// Special cases for expressions that look like functions but contain some syntax sugar:

    /// CAST, EXTRACT, POSITION, EXISTS
    /// DATE_ADD, DATEADD, TIMESTAMPADD, DATE_SUB, DATESUB, TIMESTAMPSUB,
    /// DATE_DIFF, DATEDIFF, TIMESTAMPDIFF, TIMESTAMP_DIFF,
    /// SUBSTRING, TRIM, LTRIM, RTRIM, POSITION

    /// Can be parsed as a composition of functions, but the contents must be unwrapped:
    /// POSITION(x IN y) -> POSITION(in(x, y)) -> POSITION(y, x)

    /// Can be parsed as a function, but not always:
    /// CAST(x AS type) - alias has to be unwrapped
    /// CAST(x AS type(params))

    /// Can be parsed as a function, but some identifier arguments have special meanings.
    /// DATE_ADD(MINUTE, x, y) -> addMinutes(x, y)
    /// DATE_DIFF(MINUTE, x, y)

    /// Have keywords that have to processed explicitly:
    /// EXTRACT(x FROM y)
    /// TRIM(BOTH|LEADING|TRAILING x FROM y)
    /// SUBSTRING(x FROM a)
    /// SUBSTRING(x FROM a FOR b)
    /// OVERLAY(x PLACING y FROM a)
    /// OVERLAY(x PLACING y FROM a FOR b)

    String function_name = getIdentifierName(identifier);
    chassert(!function_name.empty());
    String function_name_lowercase = Poco::toLower(function_name);

    if (is_table_function)
    {
        if (function_name_lowercase == "view")
            return std::make_unique<ViewLayer>(false);
        if (function_name_lowercase == "viewifpermitted")
            return std::make_unique<ViewLayer>(true);
        if (function_name_lowercase == "obfuscate")
            return std::make_unique<ObfuscateLayer>();
        if (function_name_lowercase == "eval")
            return std::make_unique<EvalLayer>();
    }

    if (function_name == "tuple")
        return std::make_unique<TupleLayer>();

    if (function_name == "body" && !identifier->as<ASTIdentifier>()->compound())
        return std::make_unique<BodyLayer>(allow_function_parameters_);

    if (function_name_lowercase == "cast")
        return std::make_unique<CastLayer>();
    if (function_name_lowercase == "try_cast")
        return std::make_unique<CastLayer>(/*is_try*/ true);
    if (function_name_lowercase == "extract")
        return std::make_unique<ExtractLayer>();
    if (function_name_lowercase == "date_part" || function_name_lowercase == "datepart")
        return std::make_unique<DatePartLayer>();
    if (function_name_lowercase == "substring")
        return std::make_unique<SubstringLayer>();
    if (function_name_lowercase == "overlay")
        return std::make_unique<OverlayLayer>("overlay");
    if (function_name_lowercase == "overlayutf8")
        return std::make_unique<OverlayLayer>("overlayUTF8");
    if (function_name_lowercase == "position")
        return std::make_unique<PositionLayer>();
    if (function_name_lowercase == "exists")
        return std::make_unique<ExistsLayer>();
    if (function_name_lowercase == "trim")
        return std::make_unique<TrimLayer>(false, false);
    if (function_name_lowercase == "ltrim")
        return std::make_unique<TrimLayer>(true, false);
    if (function_name_lowercase == "rtrim")
        return std::make_unique<TrimLayer>(false, true);
    if (function_name_lowercase == "dateadd" || function_name_lowercase == "date_add" || function_name_lowercase == "timestampadd"
        || function_name_lowercase == "timestamp_add")
        return std::make_unique<DateAddLayer>("plus");
    if (function_name_lowercase == "datesub" || function_name_lowercase == "date_sub" || function_name_lowercase == "timestampsub"
        || function_name_lowercase == "timestamp_sub")
        return std::make_unique<DateAddLayer>("minus");
    if (isDateDiffFunctionName(function_name_lowercase))
        return std::make_unique<DateDiffLayer>();
    if (function_name_lowercase == "grouping")
        return std::make_unique<FunctionLayer>(function_name_lowercase, allow_function_parameters_);

    /// NOT is parsed as an operator because there is no difference between
    /// the operator form: NOT (1 + 2), and the functional form: not(1 + 2), when the operand has to be in parentheses.
    /// If it's in a table function and it's the first identifier in the Layer we are constructing,
    /// it means `not` represents name of the table function and we should parse it as a function.
    /// This is the only case where we cannot parse it as operator.
    if (function_name_lowercase == "not" && (!is_table_function || !is_first_identifier))
        return std::make_unique<FunctionLayer>(function_name_lowercase, allow_function_parameters_, false, true);

    return std::make_unique<FunctionLayer>(function_name, allow_function_parameters_, identifier->as<ASTIdentifier>()->compound());
}


/// Checks whether the tokens are `ARRAY[]` or `ARRAY[x, y, ...]` - the array constructor of the SQL standard,
/// PostgreSQL and Trino. A single element `ARRAY[x]` is not accepted here, because it cannot be distinguished
/// from subscripting a column named `ARRAY`: it is parsed as a subscript, and the analyzer turns it into the
/// array constructor if there is no such column.
static bool isArrayConstructorWithKeyword(IParser::Pos pos)
{
    if (pos->type != TokenType::BareWord || !equalsCaseInsensitive(std::string_view(pos->begin, pos->size()), "array"))
        return false;
    ++pos;
    if (pos->type != TokenType::OpeningSquareBracket)
        return false;
    ++pos;
    if (pos->type == TokenType::ClosingSquareBracket)
        return true;

    /// Look for a comma between the elements, skipping the commas nested in brackets.
    size_t depth = 0;
    for (; pos.isValid(); ++pos)
    {
        switch (pos->type)
        {
            case TokenType::OpeningRoundBracket:
            case TokenType::OpeningSquareBracket:
            case TokenType::OpeningCurlyBrace:
                ++depth;
                break;
            case TokenType::ClosingRoundBracket:
            case TokenType::ClosingSquareBracket:
            case TokenType::ClosingCurlyBrace:
                if (depth == 0)
                    return false;
                --depth;
                break;
            case TokenType::Comma:
                if (depth == 0)
                    return true;
                break;
            /// The statement ends before the bracket is closed.
            case TokenType::Semicolon:
                return false;
            default:
                break;
        }
    }
    return false;
}

static bool ParseCastExpression(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    IParser::Pos begin = pos;

    if (ParserCastOperator().parse(pos, node, expected))
        return true;

    pos = begin;

    /// As an exception, negative numbers should be parsed as literals, and not as an application of the operator.
    if (pos->type == TokenType::Minus)
    {
        if (ParserLiteral().parse(pos, node, expected))
            return true;
    }
    return false;
}

static bool ParseDateOperatorExpression(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    auto begin = pos;

    /// If no DATE keyword, go to the nested parser.
    if (!ParserKeyword(Keyword::DATE).ignore(pos, expected))
        return false;

    ASTPtr expr;
    if (!ParserStringLiteral().parse(pos, expr, expected))
    {
        pos = begin;
        return false;
    }

    node = makeASTFunction("toDate", expr);
    return true;
}

static bool ParseTimestampOperatorExpression(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    auto begin = pos;

    /// If no TIMESTAMP keyword, go to the nested parser.
    if (!ParserKeyword(Keyword::TIMESTAMP).ignore(pos, expected))
        return false;

    ASTPtr expr;
    if (!ParserStringLiteral().parse(pos, expr, expected))
    {
        pos = begin;
        return false;
    }

    node = makeASTFunction("toDateTime", expr);

    return true;
}

bool ParserExpression::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    /// Set up map to capture literal token positions for regex highlighting.
    /// Only needed when highlighting is enabled and no map is already set.
    LiteralTokenMap local_token_map;
    SCOPE_EXIT({ expected.literal_token_map = nullptr; });
    if (expected.enable_highlighting && !expected.literal_token_map)
        expected.literal_token_map = &local_token_map;

    auto start = std::make_unique<ExpressionLayer>(false, allow_trailing_commas);
    if (ParserExpressionImpl().parse(std::move(start), pos, node, expected))
    {
        highlightRegexps(node, expected, 0);
        return true;
    }
    return false;
}

bool ParserTableFunctionExpression::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto start = std::make_unique<ExpressionLayer>(true);
    return ParserExpressionImpl().parse(std::move(start), pos, node, expected);
}

bool ParserArray::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto start = std::make_unique<ArrayLayer>();
    return ParserToken(TokenType::OpeningSquareBracket).ignore(pos, expected)
        && ParserExpressionImpl().parse(std::move(start), pos, node, expected);
}

bool ParserFunction::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    /// Callers downcast the result without checking, so a layer must build a function, never reduce to an operand.
    ASTPtr identifier;

    if (ParserFunctionName().parse(pos, identifier, expected)
        && ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected))
    {
        auto start = getFunctionLayer(identifier, is_table_function, /*is_first_identifier=*/true, allow_function_parameters);
        start->is_table_function = is_table_function;
        if (ParserExpressionImpl().parse(std::move(start), pos, node, expected))
        {
            if (is_table_function)
                node->as<ASTFunction &>().setKind(ASTFunction::Kind::TABLE_FUNCTION);
            return true;
        }
    }

    return false;
}

bool ParserExpressionWithOptionalArguments::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier id_p;
    ParserFunction func_p;

    if (ParserFunction(false, false).parse(pos, node, expected))
        return true;

    if (ParserIdentifier().parse(pos, node, expected))
    {
        node = makeASTFunction(node->as<ASTIdentifier>()->name());
        node->as<ASTFunction &>().setNoEmptyArgs(true);
        return true;
    }

    return false;
}

[[clang::no_destroy]] const VectorWithMemoryTracking<std::pair<std::string_view, Operator>> ParserExpressionImpl::operators_table
{
    {"->",            Operator("lambda",          1,  2, OperatorType::Lambda)},
    {"?",             Operator("",                2,  0, OperatorType::StartIf)},
    {":",             Operator("if",              3,  3, OperatorType::FinishIf)},
    {toStringView(Keyword::OR),            Operator("or",              3,  2, OperatorType::Mergeable)},
    {toStringView(Keyword::AND),           Operator("and",             4,  2, OperatorType::Mergeable)},
    {toStringView(Keyword::IS_NOT_DISTINCT_FROM), Operator("isNotDistinctFrom", 6, 2)},
    {toStringView(Keyword::IS_DISTINCT_FROM), Operator("isDistinctFrom", 6, 2)},
    {toStringView(Keyword::IS_NOT_UNKNOWN), Operator("isNotUnknownPredicate", 6, 1, OperatorType::IsTruthValue)},
    {toStringView(Keyword::IS_UNKNOWN),    Operator("isUnknownPredicate", 6, 1, OperatorType::IsTruthValue)},
    {toStringView(Keyword::IS_NOT_FALSE),  Operator("isNotFalsePredicate", 6, 1, OperatorType::IsTruthValue)},
    {toStringView(Keyword::IS_FALSE),      Operator("isFalsePredicate", 6, 1, OperatorType::IsTruthValue)},
    {toStringView(Keyword::IS_NOT_TRUE),   Operator("isNotTruePredicate", 6, 1, OperatorType::IsTruthValue)},
    {toStringView(Keyword::IS_TRUE),       Operator("isTruePredicate", 6, 1, OperatorType::IsTruthValue)},
    {toStringView(Keyword::IS_NULL),       Operator("isNull",          6,  1, OperatorType::IsNull)},
    {toStringView(Keyword::IS_NOT_NULL),   Operator("isNotNull",       6,  1, OperatorType::IsNull)},
    {toStringView(Keyword::BETWEEN),       Operator("",                7,  0, OperatorType::StartBetween)},
    {toStringView(Keyword::NOT_BETWEEN),   Operator("",                7,  0, OperatorType::StartNotBetween)},
    /// Function composition: `f | g` applies `f` and then `g`, and is resolved as a lambda
    /// where a higher-order function expects one. The single `|` is not bitwise OR (`bitOr`).
    /// The internal name keeps the operator from stealing the public name `compose`; it must
    /// stay in sync with `function_composition_name` in `FunctionCompositionRewrite.h`.
    {"|",             Operator("__compose",       8,  2)},
    {"==",            Operator("equals",          9,  2, OperatorType::Comparison)},
    {"!=",            Operator("notEquals",       9,  2, OperatorType::Comparison)},
    {"<=>",           Operator("isNotDistinctFrom", 9, 2, OperatorType::Comparison)},
    {"<>",            Operator("notEquals",       9,  2, OperatorType::Comparison)},
    {"<=",            Operator("lessOrEquals",    9,  2, OperatorType::Comparison)},
    {">=",            Operator("greaterOrEquals", 9,  2, OperatorType::Comparison)},
    {"<",             Operator("less",            9,  2, OperatorType::Comparison)},
    {">",             Operator("greater",         9,  2, OperatorType::Comparison)},
    {"=",             Operator("equals",          9,  2, OperatorType::Comparison)},
    {toStringView(Keyword::LIKE),          Operator("like",            9,  2)},
    {toStringView(Keyword::ILIKE),         Operator("ilike",           9,  2)},
    {toStringView(Keyword::NOT_LIKE),      Operator("notLike",         9,  2)},
    {toStringView(Keyword::NOT_ILIKE),     Operator("notILike",        9,  2)},
    {toStringView(Keyword::REGEXP),        Operator("match",           9,  2)},
    {"~",              Operator("match",                    9, 2)},
    {"~*",             Operator("matchCaseInsensitive",     9, 2)},
    {"!~",             Operator("notMatch",                 9, 2)},
    {"!~*",            Operator("notMatchCaseInsensitive",  9, 2)},
    {toStringView(Keyword::IN),            Operator("in",              9,  2)},
    {toStringView(Keyword::NOT_IN),        Operator("notIn",           9,  2)},
    {toStringView(Keyword::GLOBAL_IN),     Operator("globalIn",        9,  2)},
    {toStringView(Keyword::GLOBAL_NOT_IN), Operator("globalNotIn",     9,  2)},
    {toStringView(Keyword::SIMILAR_TO),    Operator("similarTo",       9,  2)},
    {toStringView(Keyword::NOT_SIMILAR_TO),Operator("notSimilarTo",    9,  2)},
    {"||",            Operator("concat",          10, 2, OperatorType::Mergeable)},
    {toStringView(Keyword::AT_TIME_ZONE),        Operator("toTimeZone",      13, 2)},
    {"+",             Operator("plus",            11, 2)},
    {"-",             Operator("minus",           11, 2)},
    {"−",             Operator("minus",           11, 2)},
    {"*",             Operator("multiply",        12, 2)},
    {"/",             Operator("divide",          12, 2)},
    {"%",             Operator("modulo",          12, 2)},
    {toStringView(Keyword::MOD),           Operator("modulo",          12, 2)},
    {toStringView(Keyword::DIV),           Operator("intDiv",          12, 2)},
    {".",             Operator("tupleElement",    14, 2, OperatorType::TupleElement)},
    {"[",             Operator("arrayElement",    14, 2, OperatorType::ArrayElement)},
    {"::",            Operator(toString(toStringView(Keyword::CAST)),            14, 2, OperatorType::Cast)},
};

[[clang::no_destroy]] const VectorWithMemoryTracking<std::pair<std::string_view, Operator>> ParserExpressionImpl::unary_operators_table
{
    {toStringView(Keyword::NOT), Operator("not", 5, 1, OperatorType::Not)},
    {"-", Operator("negate", 13, 1)},
    {"−", Operator("negate", 13, 1)},
};

const Operator ParserExpressionImpl::finish_between_operator("", 8, 0, OperatorType::FinishBetween);

std::optional<ExpressionOperatorPrettyInfo> tryGetExpressionOperatorPrettyInfo(std::string_view function_name)
{
    static const UnorderedMapWithMemoryTracking<std::string, ExpressionOperatorPrettyInfo> map = []
    {
        UnorderedMapWithMemoryTracking<std::string, ExpressionOperatorPrettyInfo> result;

        auto consider = [&](std::string_view lexeme, const Operator & op)
        {
            if (op.function_name.empty())
                return;
            if (op.type == OperatorType::Lambda
                || op.type == OperatorType::StartIf
                || op.type == OperatorType::FinishIf
                || op.type == OperatorType::StartBetween
                || op.type == OperatorType::StartNotBetween
                || op.type == OperatorType::Cast)
                return;
            if (op.function_name == "match" || op.function_name == "matchCaseInsensitive"
                || op.function_name == "notMatch" || op.function_name == "notMatchCaseInsensitive")
                return;
            /// AT TIME ZONE desugars to toTimeZone at parse time; do not register toTimeZone as a
            /// pretty-printer infix symbol — any toTimezone() node in the ActionsDAG may have been
            /// written directly by the user, not via AT TIME ZONE.
            if (op.function_name == "toTimeZone")
                return;

            result.insert_or_assign(op.function_name, ExpressionOperatorPrettyInfo{lexeme, op.priority});
        };

        for (const auto & [lexeme, op] : ParserExpressionImpl::operators_table)
            consider(lexeme, op);
        for (const auto & [lexeme, op] : ParserExpressionImpl::unary_operators_table)
            consider(lexeme, op);

        /// Canonical spellings / precedence not achieved by last-wins alone (e.g. `<>` follows `!=` in the table).
        result.insert_or_assign("equals", ExpressionOperatorPrettyInfo{"=", 9});
        result.insert_or_assign("notEquals", ExpressionOperatorPrettyInfo{"!=", 9});
        result.insert_or_assign("isNotDistinctFrom", ExpressionOperatorPrettyInfo{"<=>", 6});

        for (const char * name : {"not", "isNull", "isNotNull", "negate", "tupleElement", "arrayElement"})
            if (auto it = result.find(name); it != result.end())
                it->second.symbol = {};

        result.insert_or_assign("nullIn", ExpressionOperatorPrettyInfo{"IN", 9});
        result.insert_or_assign("globalNullIn", ExpressionOperatorPrettyInfo{"IN", 9});
        result.insert_or_assign("notNullIn", ExpressionOperatorPrettyInfo{"NOT IN", 9});
        result.insert_or_assign("globalNotNullIn", ExpressionOperatorPrettyInfo{"NOT IN", 9});

        return result;
    }();

    if (auto it = map.find(std::string{function_name}); it != map.end())
        return it->second;
    return std::nullopt;
}

struct FailedKeywordReadings
{
    /// Indexed by `is_table_function` of the start layer, which changes how the keyword's operands are parsed.
    /// The brackets after `SOME`/`ALL` are in the `false` set: `ParserExpression` always reads their contents.
    std::array<UnorderedSetWithMemoryTracking<const char *>, 2> positions;
};

static void addFailedKeywordReading(Expected & expected, bool is_table_function, const char * position)
{
    if (!expected.failed_keyword_readings)
        expected.failed_keyword_readings = std::make_shared<FailedKeywordReadings>();
    expected.failed_keyword_readings->positions[is_table_function].insert(position);
}

static bool hasFailedKeywordReading(const Expected & expected, bool is_table_function, const char * position)
{
    return expected.failed_keyword_readings && expected.failed_keyword_readings->positions[is_table_function].contains(position);
}

bool ParserExpressionImpl::parse(std::unique_ptr<Layer> start, IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    Action next = Action::OPERAND;

    Layers layers;
    layers.push_back(std::move(start));

    /// Whether `arr[i, j]` or `arr[]` were parsed, see `expandSubscripts`.
    bool has_subscripts_markers = false;

    while (true)
    {
        while (pos.isValid())
        {
            if (!layers.back()->parse(pos, expected, next))
                break;

            if (layers.back()->isFinished())
            {
                if (layers.size() == 1)
                    break;

                next = Action::OPERATOR;

                ASTPtr res;
                if (!layers.back()->getResult(res))
                    break;

                has_subscripts_markers |= typeid_cast<ArrayElementLayer *>(layers.back().get()) && isSubscriptsMarker(res.get());

                /// Bracket layers can fold into one `ASTLiteral`, which `max_ast_depth` does not see,
                /// so they count towards the parse depth from push to pop.
                if (typeid_cast<ArrayLayer *>(layers.back().get()) || typeid_cast<RoundBracketsLayer *>(layers.back().get()))
                    pos.decreaseDepth();
                const bool finished_keyword_layer
                    = dynamic_cast<IntervalLayer *>(layers.back().get()) || dynamic_cast<CaseLayer *>(layers.back().get());
                layers.pop_back();
                /// A keyword reading's checkpoint is valid only until its layer finishes.
                if (finished_keyword_layer)
                    layers.back()->saved_checkpoint.reset();
                layers.back()->pushOperand(res);
                continue;
            }

            if (next == Action::OPERAND)
                next = tryParseOperand(layers, pos, expected);
            else
                next = tryParseOperator(layers, pos, expected);

            if (next == Action::NONE)
                break;
        }

        /// When we exit the loop we should be on the 1st level
        if (layers.size() == 1 && layers.back()->getResult(node))
        {
            if (has_subscripts_markers)
                expandSubscripts(node, 0, pos.max_depth);
            return true;
        }

        /// We try to check whether there was a checkpoint
        bool popped_keyword_layer = false;
        do
        {
            popped_keyword_layer = dynamic_cast<IntervalLayer *>(layers.back().get()) || dynamic_cast<CaseLayer *>(layers.back().get());
            layers.pop_back();
        } while (!layers.empty() && !layers.back()->saved_checkpoint);

        if (layers.empty())
            return false;

        /// Currently all checkpoints are located in operand section
        next = Action::OPERAND;

        auto saved_checkpoint = layers.back()->saved_checkpoint.value();
        layers.back()->saved_checkpoint.reset();

        /// A keyword layer reads nothing below itself, so if it failed unfinished it fails wherever this position is reached.
        if (popped_keyword_layer)
            addFailedKeywordReading(expected, layers.front()->is_table_function, saved_checkpoint.first->begin);

        pos = saved_checkpoint.first;
        layers.back()->current_checkpoint = saved_checkpoint.second;
    }
}

/// Comparison and string-search predicates that are valid on the left of `SOME`/`ALL` for
/// the array (non-subquery) right-hand side, but are not tagged `OperatorType::Comparison`
/// in `operators_table` (the keyword and string-search forms have the default
/// `OperatorType::None`). These are routed only through the `arrayExists`/`arrayAll` lambda
/// form, never the subquery -> `IN` rewrite, which has no meaning for them.
///
/// The string-search predicates (`LIKE`, `ILIKE`, `NOT LIKE`, `NOT ILIKE`, `REGEXP`,
/// `SIMILAR TO`, `NOT SIMILAR TO`) are included: `MatchImpl` supports a constant haystack with a
/// non-constant needle (`constantVector`), so `'abc' LIKE SOME(['a%', 'b%'])` rewrites to
/// `arrayExists(_a -> 'abc' LIKE _a, ['a%', 'b%'])` and evaluates without throwing. Keep this in
/// sync with the operator documentation for the array quantifier.
static bool isArrayQuantifierPredicate(std::string_view function_name)
{
    static const UnorderedSetWithMemoryTracking<std::string_view> predicates
    {
        "isDistinctFrom", "isNotDistinctFrom",
        "like", "ilike", "notLike", "notILike",
        "match", "matchCaseInsensitive", "notMatch", "notMatchCaseInsensitive",
        "similarTo", "notSimilarTo"
    };
    return predicates.contains(function_name);
}

/// Predicates that accept a trailing `ESCAPE 'char'` clause: `LIKE` and `SIMILAR TO`
/// with their case-insensitive and negated variants.
static bool isEscapeSupportingPredicate(std::string_view function_name)
{
    return function_name == "like" || function_name == "ilike"
        || function_name == "notLike" || function_name == "notILike"
        || function_name == "similarTo" || function_name == "notSimilarTo";
}

/// See the declaration for the ambiguity this resolves. The word is read as a column only when an
/// operator follows it, because otherwise it is the clause keyword in front of a table expression and
/// the subquery reading is the only one: `(FROM t)`, `(FROM numbers(10) |> LIMIT 1)`,
/// `(FROM (SELECT 1))`. Even then the reading is taken only if the parentheses really do hold an
/// expression, which keeps a relation named after an operator readable as one: `1 IN (FROM in)`.
bool parenthesesHoldExpressionOverColumnNamedFrom(IParser::Pos & pos)
{
    if (pos.in_column_named_from_lookahead)
        return false;

    auto token_pos = pos;
    if (token_pos->type != TokenType::OpeningRoundBracket)
        return false;
    ++token_pos;

    /// A clause keyword is always a BareWord token, so a quoted `` `from` `` never starts a FROM clause.
    auto contents_pos = token_pos;
    if (token_pos->type != TokenType::BareWord || !equalsCaseInsensitive(std::string_view(token_pos->begin, token_pos->size()), "from"))
        return false;
    ++token_pos;

    Expected expected;
    bool operator_follows = false;
    for (const auto & [lexeme, unused_operator] : ParserExpressionImpl::operators_table)
    {
        auto operator_pos = token_pos;
        if (parseOperator(operator_pos, lexeme, expected))
        {
            operator_follows = true;
            break;
        }
    }

    if (!operator_follows)
        return false;

    /// The contents can also be a tuple or carry an alias, so parse them the way RoundBracketsLayer does.
    ASTPtr contents;
    ParserExpressionList contents_parser(/*allow_alias_without_as_keyword*/ false);
    contents_pos.in_column_named_from_lookahead = true;
    const bool parsed = contents_parser.parse(contents_pos, contents, expected);
    pos.backtracks = std::max(pos.backtracks, contents_pos.backtracks);
    return parsed && contents_pos->type == TokenType::ClosingRoundBracket;
}

Action ParserExpressionImpl::tryParseOperand(Layers & layers, IParser::Pos & pos, Expected & expected)
{
    ASTPtr tmp;

    if (layers.front()->is_table_function)
    {
        if (typeid_cast<ViewLayer *>(layers.back().get()))
        {
            if (function_name_parser.parse(pos, tmp, expected)
                && ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected))
            {
                layers.push_back(getFunctionLayer(tmp, layers.front()->is_table_function, isFirstIdentifier(layers)));
                return Action::OPERAND;
            }
            return Action::NONE;
        }

        /// Current element should be empty (there should be no other operands or operators)
        /// to parse SETTINGS in table function
        if (layers.back()->isCurrentElementEmpty())
        {
            auto old_pos = pos;
            ParserKeyword s_settings(Keyword::SETTINGS);
            if (s_settings.ignore(pos, expected))
            {
                ParserSetQuery parser_settings(true);
                if (parser_settings.parse(pos, tmp, expected))
                {
                    layers.back()->pushOperand(tmp);
                    return Action::OPERAND;
                }

                pos = old_pos;
            }
        }
    }

    /// Special case for cast expression
    if (layers.back()->previousType() != OperatorType::TupleElement &&
        ParseCastExpression(pos, tmp, expected))
    {
        layers.back()->pushOperand(std::move(tmp));
        return Action::OPERATOR;
    }

    const auto * prev_operator = layers.back()->previousOperator();
    const bool prev_is_comparison = prev_operator && prev_operator->type == OperatorType::Comparison;
    /// The keyword comparison predicates `IS DISTINCT FROM` / `IS NOT DISTINCT FROM` and the
    /// string-search predicates `LIKE` / `ILIKE` / `NOT LIKE` / `NOT ILIKE` / `REGEXP` /
    /// `SIMILAR TO` / `NOT SIMILAR TO` are not tagged `OperatorType::Comparison`. They are valid
    /// on the left of the array form of `SOME`/`ALL`, but not of the subquery form (lowered to
    /// `IN`/`NOT IN`).
    const bool prev_is_array_predicate
        = prev_operator && !prev_is_comparison && isArrayQuantifierPredicate(prev_operator->function_name);

    if (prev_is_comparison || prev_is_array_predicate)
    {
        auto old_pos = pos;
        SubqueryFunctionType subquery_function_type = SubqueryFunctionType::NONE;
        bool is_subquery = true;

        /// `ANY`/`SOME`/`ALL` with a subquery right-hand side is the existing
        /// quantifier syntax, rewritten to `IN`/`NOT IN` via `modifyAST`. This form is
        /// only valid after a symbolic comparison operator (`=`, `<>`, `<`, ...).
        ///
        /// `SOME`/`ALL` (but deliberately not `ANY`) additionally accept a
        /// non-subquery array expression (PostgreSQL-style), rewritten here to
        /// `has`/`NOT has` for the `=`/`<>` special cases that have an optimized
        /// implementation, or to `arrayExists`/`arrayAll` lambdas otherwise. The array
        /// form also supports the keyword comparison predicates `IS DISTINCT FROM` and
        /// `IS NOT DISTINCT FROM`, and the string-search predicates `LIKE`, `ILIKE`,
        /// `NOT LIKE`, `NOT ILIKE`, `REGEXP`, `SIMILAR TO`, and `NOT SIMILAR TO`, which only go
        /// through the lambda form.
        /// `ANY` is excluded from the array form because `any` is also an aggregate
        /// function, so `expr = any(x)` must keep its function-call meaning.
        const bool any_kw = any_parser.ignore(pos, expected);
        const bool some_kw = !any_kw && some_parser.ignore(pos, expected);
        const bool all_kw = !any_kw && !some_kw && all_parser.ignore(pos, expected);

        if (any_kw || some_kw || all_kw)
        {
            subquery_function_type = all_kw ? SubqueryFunctionType::ALL : SubqueryFunctionType::ANY;

            if (prev_is_comparison && subquery_parser.parse(pos, tmp, expected))
            {
                /// Existing subquery path: leave `is_subquery = true`.
            }
            else if ((some_kw || all_kw) && pos->type == TokenType::OpeningRoundBracket
                && !hasFailedKeywordReading(expected, /*is_table_function=*/ false, pos->begin))
            {
                auto pos_at_open = pos;
                ++pos;
                ParserExpression expr_parser;
                if (expr_parser.parse(pos, tmp, expected) && pos->type == TokenType::ClosingRoundBracket)
                {
                    ++pos;
                    is_subquery = false;
                }
                else
                {
                    addFailedKeywordReading(expected, /*is_table_function=*/ false, pos_at_open->begin);
                    pos = pos_at_open;
                    subquery_function_type = SubqueryFunctionType::NONE;
                }
            }
            else
            {
                /// `ANY(<non-subquery>)` is not a quantifier, and neither is `SOME(...)`/`ALL(...)` that does not
                /// hold one expression; rewind (below) so the function call is parsed normally.
                subquery_function_type = SubqueryFunctionType::NONE;
            }
        }

        if (subquery_function_type != SubqueryFunctionType::NONE)
        {
            Operator prev_op;
            ASTPtr argument;

            if (!layers.back()->popOperator(prev_op))
                return Action::NONE;
            if (!layers.back()->popOperand(argument))
                return Action::NONE;

            ASTPtr function;
            if (is_subquery)
            {
                function = makeASTFunction(prev_op, argument, tmp);

                if (!modifyAST(function, subquery_function_type))
                    return Action::NONE;
            }
            else
            {
                /// `expr = SOME(arr)` and `expr <> ALL(arr)` map to the optimized
                /// `has`/`NOT has` (this is what `IN`/`NOT IN` already lowers to
                /// for non-subquery RHS, but spelled directly here so we don't
                /// depend on the analyzer recognising the lambda form).
                const bool is_equals = prev_op.function_name == "equals";
                const bool is_not_equals = prev_op.function_name == "notEquals";

                if (some_kw && is_equals)
                {
                    function = makeASTFunction("has", tmp, argument);
                }
                else if (all_kw && is_not_equals)
                {
                    function = makeASTOperator("not", makeASTFunction("has", tmp, argument));
                }
                else
                {
                    /// General form: lambda `_a -> argument OP _a` wrapped in
                    /// `arrayExists` (for `SOME`) or `arrayAll` (for `ALL`). Walk
                    /// `argument` to find a lambda variable name that does not
                    /// collide with any identifier it references or alias it defines
                    /// (otherwise the lambda parameter would shadow the identifier
                    /// or conflict with the alias).
                    UnorderedSetWithMemoryTracking<String> used_identifiers;
                    std::function<void(const IAST *)> collect_identifiers = [&](const IAST * node)
                    {
                        if (!node)
                            return;
                        /// The operand can be as deep as a chain of operators in it.
                        checkStackSize();
                        if (auto alias = node->tryGetAlias(); !alias.empty())
                            used_identifiers.insert(alias);
                        if (const auto * ident = node->as<ASTIdentifier>())
                        {
                            /// Record the full name and every part. A compound identifier
                            /// such as `_a.x` binds its first part (`_a`) during analysis,
                            /// so the lambda variable must avoid colliding with `_a`, not
                            /// just with the whole `_a.x`.
                            used_identifiers.insert(ident->name());
                            for (const auto & part : ident->name_parts)
                                used_identifiers.insert(part);
                        }
                        for (const auto & child : node->children)
                            collect_identifiers(child.get());
                    };
                    collect_identifiers(argument.get());

                    String lambda_var = "_a";
                    for (size_t suffix = 1; used_identifiers.contains(lambda_var); ++suffix)
                        lambda_var = "_a" + std::to_string(suffix);

                    /// `LIKE` / `SIMILAR TO` (and their variants) accept a trailing `ESCAPE 'char'`
                    /// clause after the array quantifier: `expr SIMILAR TO SOME(arr) ESCAPE '#'`.
                    /// It must be consumed here, before the predicate is lowered into the lambda,
                    /// because afterwards no `LIKE`-family operator remains on the operator stack
                    /// for the `ESCAPE` handler in `tryParseOperator` to attach to. The escape
                    /// literal becomes the third argument of the lambda body, mirroring the direct
                    /// (non-quantified) form.
                    ASTPtr escape_ast;
                    if (isEscapeSupportingPredicate(prev_op.function_name))
                    {
                        Expected escape_stub;
                        if (ParserKeyword(Keyword::ESCAPE).checkWithoutMoving(pos, escape_stub))
                        {
                            auto escape_pos = pos;
                            ParserKeyword(Keyword::ESCAPE).ignore(pos, expected);
                            if (!ParserStringLiteral().parse(pos, escape_ast, expected))
                                pos = escape_pos;
                        }
                    }

                    auto body = escape_ast
                        ? makeASTOperator(prev_op.function_name, argument, make_intrusive<ASTIdentifier>(lambda_var), escape_ast)
                        : makeASTOperator(prev_op.function_name, argument, make_intrusive<ASTIdentifier>(lambda_var));
                    auto lambda = makeASTLambda({lambda_var}, std::move(body));
                    const char * fn_name = some_kw ? "arrayExists" : "arrayAll";
                    function = makeASTFunction(fn_name, std::move(lambda), tmp);
                }
            }

            layers.back()->pushOperand(std::move(function));
            return Action::OPERATOR;
        }

        pos = old_pos;
    }

    /// ignore all leading plus
    while (pos->type == TokenType::Plus)
    {
        ++pos;
    }

    /// Try to find any unary operators
    auto cur_op = unary_operators_table.begin();
    for (; cur_op != unary_operators_table.end(); ++cur_op)
    {
        if (parseOperator(pos, cur_op->first, expected))
            break;
    }

    if (cur_op != unary_operators_table.end())
    {
        layers.back()->pushOperator(cur_op->second);
        return Action::OPERAND;
    }

    auto old_pos = pos;
    auto current_checkpoint = layers.back()->current_checkpoint;
    layers.back()->current_checkpoint = Checkpoint::None;

    /// Skipping a failed keyword reading leaves no checkpoint, as trying it again and restoring would.
    const bool keyword_reading_failed = hasFailedKeywordReading(expected, layers.front()->is_table_function, old_pos->begin);
    if (keyword_reading_failed)
        layers.back()->saved_checkpoint.reset();

    if (current_checkpoint != Checkpoint::Interval && !keyword_reading_failed
        && parseOperator(pos, toStringView(Keyword::INTERVAL), expected))
    {
        layers.back()->saved_checkpoint = {old_pos, Checkpoint::Interval};
        layers.push_back(std::make_unique<IntervalLayer>());
        return Action::OPERAND;
    }
    if (current_checkpoint != Checkpoint::Case && !keyword_reading_failed
        && parseOperator(pos, toStringView(Keyword::CASE), expected))
    {
        layers.back()->saved_checkpoint = {old_pos, Checkpoint::Case};
        layers.push_back(std::make_unique<CaseLayer>());
        return Action::OPERAND;
    }

    const bool is_array_constructor = isArrayConstructorWithKeyword(pos);

    /// A qualified matcher needs a dot after the first identifier, a function name a dot or `(`. A bare word is one
    /// identifier, so the next token decides, except in `ARRAY[...]`: only the qualified readings highlight its `ARRAY`.
    bool maybe_qualified = true;
    bool maybe_function = true;
    if (pos->type == TokenType::BareWord && !is_array_constructor)
    {
        auto next = pos;
        ++next;
        maybe_qualified = next->type == TokenType::Dot;
        maybe_function = maybe_qualified || next->type == TokenType::OpeningRoundBracket;
    }

    if (ParseDateOperatorExpression(pos, tmp, expected) ||
        ParseTimestampOperatorExpression(pos, tmp, expected) ||
        tuple_literal_parser.parse(pos, tmp, expected) ||
        array_literal_parser.parse(pos, tmp, expected) ||
        number_parser.parse(pos, tmp, expected) ||
        literal_parser.parse(pos, tmp, expected) ||
        asterisk_parser.parse(pos, tmp, expected) ||
        (maybe_qualified && qualified_asterisk_parser.parse(pos, tmp, expected)) ||
        columns_matcher_parser.parse(pos, tmp, expected) ||
        (maybe_qualified && qualified_columns_matcher_parser.parse(pos, tmp, expected)))
    {
        layers.back()->pushOperand(std::move(tmp));
    }
    else
    {
        if (is_array_constructor)
        {
            ++pos;
            ++pos;
            layers.push_back(std::make_unique<ArrayLayer>());
            pos.increaseDepth();
            return Action::OPERAND;
        }

        old_pos = pos;
        if (maybe_function && function_name_parser.parse(pos, tmp, expected) && pos->type == TokenType::OpeningRoundBracket)
        {
            ++pos;
            layers.push_back(getFunctionLayer(tmp, layers.front()->is_table_function, isFirstIdentifier(layers)));
            return Action::OPERAND;
        }
        pos = old_pos;

        if (identifier_parser.parse(pos, tmp, expected))
        {
            layers.back()->pushOperand(std::move(tmp));
        }
        else if (substitution_parser.parse(pos, tmp, expected))
        {
            layers.back()->pushOperand(std::move(tmp));
        }
        else if (pos->type == TokenType::OpeningRoundBracket)
        {
            if (subquery_parser.parse(pos, tmp, expected))
            {
                layers.back()->pushOperand(std::move(tmp));
                return Action::OPERATOR;
            }

            /// If subquery starts with a valid "SELECT" or "EXPLAIN", but failed later. It means there is a syntax error.
            if (subquery_parser.startsWithValidSelectOrExplain())
                return Action::NONE;

            ++pos;
            layers.push_back(std::make_unique<RoundBracketsLayer>());
            pos.increaseDepth();
            return Action::OPERAND;
        }
        else if (pos->type == TokenType::OpeningSquareBracket)
        {
            ++pos;
            layers.push_back(std::make_unique<ArrayLayer>());
            pos.increaseDepth();
            return Action::OPERAND;
        }
        else if (mysql_global_variable_parser.parse(pos, tmp, expected))
        {
            layers.back()->pushOperand(std::move(tmp));
        }
        else
        {
            return Action::NONE;
        }
    }

    return Action::OPERATOR;
}

Action ParserExpressionImpl::tryParseOperator(Layers & layers, IParser::Pos & pos, Expected & expected)
{
    /// ParserExpression can be called in this part of the query:
    ///  ALTER TABLE partition_all2 CLEAR INDEX [ p ] IN PARTITION ALL
    ///
    /// 'IN PARTITION' here is not an 'IN' operator, so we should stop parsing immediately
    Expected stub;
    if (ParserKeyword(Keyword::IN_PARTITION).checkWithoutMoving(pos, stub))
        return Action::NONE;

    /// 'ESCAPE' can follow a LIKE or SIMILAR TO expression: expr LIKE pattern ESCAPE char
    if (ParserKeyword(Keyword::ESCAPE).checkWithoutMoving(pos, stub))
    {
        /// The pattern may use operators with priority strictly higher than `LIKE` (e.g.
        /// `LIKE 'a' || 'b' ESCAPE '#'`). Fold those first so the top of the operator
        /// stack becomes the `LIKE`/`ILIKE`/`NOT LIKE`/`NOT ILIKE`/`SIMILAR TO`/`NOT SIMILAR TO` itself.
        constexpr int like_priority = 9;
        while (layers.back()->previousPriority() > like_priority)
        {
            Operator higher_op;
            if (!layers.back()->popOperator(higher_op))
                break;

            auto function = makeASTFunction(higher_op);
            if (!layers.back()->popLastNOperands(function->children[0]->children, higher_op.arity))
            {
                layers.back()->pushOperator(higher_op);
                break;
            }
            layers.back()->pushOperand(function);
        }

        Operator top_op;
        bool popped = layers.back()->popOperator(top_op);

        /// LIKE and SIMILAR TO both accept a trailing `ESCAPE 'char'` clause.
        bool supports_escape = popped && isEscapeSupportingPredicate(top_op.function_name);

        if (supports_escape)
        {
            auto saved_pos = pos;

            /// Consume the ESCAPE keyword
            ParserKeyword(Keyword::ESCAPE).ignore(pos, expected);

            ASTPtr escape_ast;
            if (ParserStringLiteral().parse(pos, escape_ast, expected))
            {
                ASTs arguments;
                if (layers.back()->popLastNOperands(arguments, 2))
                {
                    auto function = makeASTFunction(top_op.function_name, arguments[0], arguments[1], escape_ast);
                    function->setIsOperator(true);

                    layers.back()->pushOperand(std::move(function));
                    return Action::OPERATOR;
                }
            }

            /// Parsing ESCAPE clause failed — restore operator stack and position
            pos = saved_pos;
            layers.back()->pushOperator(top_op);
            return Action::NONE;
        }

        /// Not a LIKE operator on top, push the popped operator back and fall through
        if (popped)
            layers.back()->pushOperator(top_op);
    }

    /// 'expr AT LOCAL' → toTimeZone(expr, timeZone()). Must be checked before the
    /// operators_table loop so it takes precedence over any 'AT ...' entry there.
    if (ParserKeyword(Keyword::AT).checkWithoutMoving(pos, stub))
    {
        auto at_local_pos = pos;
        ParserKeyword(Keyword::AT).ignore(at_local_pos, expected);
        if (ParserKeyword(Keyword::LOCAL).ignore(at_local_pos, expected))
        {
            /// Fold pending operators with priority >= 13 (AT TIME ZONE priority) so that
            /// e.g. 'a * ts AT LOCAL' gives a * toTimeZone(ts, ...), matching PostgreSQL.
            constexpr int at_local_priority = 13;
            while (layers.back()->previousPriority() >= at_local_priority)
            {
                Operator prev_op;
                layers.back()->popOperator(prev_op);
                ASTPtr function = makeASTFunction(prev_op);
                if (!layers.back()->popLastNOperands(function->children[0]->children, prev_op.arity))
                    return Action::NONE;
                layers.back()->pushOperand(std::move(function));
            }

            ASTPtr operand;
            if (layers.back()->popOperand(operand))
            {
                pos = at_local_pos;
                auto tz_func = makeASTFunction("timeZone");
                auto function = makeASTFunction("toTimeZone", std::move(operand), std::move(tz_func));
                function->setIsOperator(true);
                layers.back()->pushOperand(std::move(function));
                return Action::OPERATOR;
            }
        }
    }

    /// Try to find operators from 'operators_table'
    auto saved_pos = pos;
    auto cur_op = operators_table.begin();
    for (; cur_op != operators_table.end(); ++cur_op)
    {
        if (parseOperator(pos, cur_op->first, expected))
            break;
    }

    if (cur_op == operators_table.end())
    {
        if (!layers.back()->allow_alias || layers.back()->parsed_alias)
            return Action::NONE;

        ASTPtr alias;
        ParserAlias alias_parser(layers.back()->allow_alias_without_as_keyword);

        if (!alias_parser.parse(pos, alias, expected) || !layers.back()->insertAlias(alias))
            return Action::NONE;

        layers.back()->parsed_alias = true;
        return Action::OPERATOR;
    }

    auto op = cur_op->second;

    if (op.type == OperatorType::Lambda)
    {
        if (!layers.back()->parseLambda())
        {
            /// Restore the position: parseOperator already advanced past '->',
            /// but parseLambda failed, so we must not consume the token.
            pos = saved_pos;
            return Action::NONE;
        }

        layers.back()->pushOperator(op);
        return Action::OPERAND;
    }

    /// 'AND' can be both boolean function and part of the '... BETWEEN ... AND ...' operator
    if (op.function_name == "and" && layers.back()->between_counter)
    {
        --layers.back()->between_counter;
        op = finish_between_operator;
    }

    while (layers.back()->previousPriority() >= op.priority)
    {
        if (isStartingPartOfOperator(layers.back()->previousType()))
            return Action::NONE;

        ASTPtr function;
        Operator prev_op;
        layers.back()->popOperator(prev_op);

        /// Mergeable operators are operators that are merged into one function:
        /// For example: 'a OR b OR c' -> 'or(a, b, c)' and not 'or(or(a,b), c)'
        if (prev_op.type == OperatorType::Mergeable && op.function_name == prev_op.function_name)
        {
            op.arity += prev_op.arity - 1;
            break;
        }

        if (prev_op.type == OperatorType::FinishBetween)
        {
            Operator tmp_op;
            if (!layers.back()->popOperator(tmp_op))
                return Action::NONE;

            if (tmp_op.type != OperatorType::StartBetween && tmp_op.type != OperatorType::StartNotBetween)
                return Action::NONE;

            bool negative = tmp_op.type == OperatorType::StartNotBetween;

            ASTs arguments;
            if (!layers.back()->popLastNOperands(arguments, 3))
                return Action::NONE;

            function = makeBetweenOperator(negative, arguments);
        }
        else
        {
            function = makeASTFunction(prev_op);

            if (!layers.back()->popLastNOperands(function->children[0]->children, prev_op.arity))
                return Action::NONE;
        }

        layers.back()->pushOperand(function);
    }

    /// Dot (TupleElement operator) can be a beginning of a .* or .COLUMNS expressions
    if (op.type == OperatorType::TupleElement)
    {
        ASTPtr tmp;
        if (asterisk_parser.parse(pos, tmp, expected)
            || columns_matcher_parser.parse(pos, tmp, expected))
        {
            if (auto * asterisk = tmp->as<ASTAsterisk>())
            {
                if (!layers.back()->popOperand(asterisk->expression))
                    return Action::NONE;
            }
            else if (auto * columns_list_matcher = tmp->as<ASTColumnsListMatcher>())
            {
                if (!layers.back()->popOperand(columns_list_matcher->expression))
                    return Action::NONE;
            }
            else if (auto * columns_regexp_matcher = tmp->as<ASTColumnsRegexpMatcher>())
            {
                if (!layers.back()->popOperand(columns_regexp_matcher->expression))
                    return Action::NONE;
            }

            layers.back()->pushOperand(std::move(tmp));
            return Action::OPERATOR;
        }

        /// If it is an identifier,
        /// replace it with literal, because an expression `expr().elem`
        /// should be transformed to `tupleElement(expr(), 'elem')` for query analysis,
        /// otherwise the identifier `elem` will not be found.
        if (ParserIdentifier().parse(pos, tmp, expected))
        {
            layers.back()->pushOperator(op);
            layers.back()->pushOperand(make_intrusive<ASTLiteral>(tmp->as<ASTIdentifier>()->name()));
            return Action::OPERATOR;
        }
    }

    /// isNull & isNotNull are postfix unary operators
    if (op.type == OperatorType::IsNull)
    {
        ASTPtr function = makeASTFunction(op);

        if (!layers.back()->popLastNOperands(function->children[0]->children, 1))
            return Action::NONE;

        layers.back()->pushOperand(std::move(function));
        return Action::OPERATOR;
    }
    if (op.type == OperatorType::IsTruthValue)
    {
        ASTPtr argument;
        if (!layers.back()->popOperand(argument))
            return Action::NONE;

        ASTPtr function = makeTruthValuePredicateOperator(op.function_name, argument);
        if (!function)
            return Action::NONE;

        layers.back()->pushOperand(std::move(function));
        return Action::OPERATOR;
    }
    layers.back()->pushOperator(op);

    if (op.type == OperatorType::Cast)
    {
        std::optional<String> type_text = parseDataTypeAsText(pos, expected);
        if (!type_text)
            return Action::NONE;

        /// Nothing binds tighter than `::`, so its operand is complete: when it is a literal the
        /// type reads more precisely as text - `(0.1)::Decimal256(76)`, `0xFF::UInt128` - it goes
        /// as text, the way `ParserCastOperator` sends a literal written plainly.
        ASTPtr argument;
        if (!layers.back()->popOperand(argument))
            return Action::NONE;
        layers.back()->pushOperand(exactCastArgument(argument, std::nullopt, *type_text, pos));

        layers.back()->pushOperand(make_intrusive<ASTLiteral>(std::move(*type_text)));
        return Action::OPERATOR;
    }

    if (op.type == OperatorType::ArrayElement)
        layers.push_back(std::make_unique<ArrayElementLayer>());

    if (op.type == OperatorType::StartBetween || op.type == OperatorType::StartNotBetween)
    {
        /// The subject of `BETWEEN` is in the AST twice, and the AST is walked as a tree, so nested `BETWEEN` double its size.
        ASTPtr subject;
        if (!layers.back()->popOperand(subject))
            return Action::NONE;
        pos.addBacktracks(subject->checkSize(std::numeric_limits<size_t>::max()));
        layers.back()->pushOperand(std::move(subject));

        ++layers.back()->between_counter;
    }

    return Action::OPERAND;
}

MapWithMemoryTracking<String, Documentation> ParserExpression::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["IN"] =
    {
        .description = R"DOCS_MD(
The `IN`, `NOT IN`, `GLOBAL IN`, and `GLOBAL NOT IN` operators are covered separately, since their functionality is quite rich.

The left side of the operator is either a single column or a tuple.

Examples:

```sql
SELECT UserID IN (123, 456) FROM ...
SELECT (CounterID, UserID) IN ((34, 123), (101500, 456)) FROM ...
```

If the left side is a single column that is in the index, and the right side is a set of constants, the system uses the index for processing the query.

Don't list too many values explicitly (i.e. millions). If a data set is large, put it in a temporary table (for example, see the section [External data for query processing](/reference/engines/table-engines/special/external-data)), then use a subquery.

The right side of the operator can be a set of constant expressions, a set of tuples with constant expressions (shown in the examples above), or the name of a database table or `SELECT` subquery in brackets.

For historical compatibility, when the right side is a single `tuple` expression, it can be interpreted either as a set of values or as one tuple value, depending on the left side of the `IN` operator. If the left side is a scalar value, ClickHouse treats the elements of this single right-side `tuple` expression as separate `IN` values:

```sql title="Query"
SELECT
    1 IN (tuple(1, 2)) AS one_in_tuple,
    2 IN (tuple(1, 2)) AS two_in_tuple,
    3 IN (tuple(1, 2)) AS three_in_tuple;
```

```text title="Response"
┌─one_in_tuple─┬─two_in_tuple─┬─three_in_tuple─┐
│            1 │            1 │              0 │
└──────────────┴──────────────┴────────────────┘
```

This behaves like `SELECT 1 IN (1, 2)`. If the left side is also a tuple, the right side is interpreted as a set of tuple values:

```sql title="Query"
SELECT tuple(1, 2) IN (tuple(1, 2)) AS tuple_in_tuple;
```

```text title="Response"
┌─tuple_in_tuple─┐
│              1 │
└────────────────┘
```

This special handling applies only when the right side is a single `tuple` expression. A scalar left side cannot be matched against a right side that contains multiple tuple values:

```sql title="Query"
SELECT 1 IN (tuple(1, 2), tuple(3, 4));
```

```text title="Response"
Code: 43. DB::Exception: Unsupported types for IN. First argument type UInt8. Second argument type Tuple(Tuple(UInt8, UInt8), Tuple(UInt8, UInt8)). (ILLEGAL_TYPE_OF_ARGUMENT)
```

ClickHouse allows types to differ in the left and the right parts of the `IN` subquery.
In this case, it converts the right side value to the type of the left side, as
if the [accurateCastOrNull](/reference/functions/regular-functions/type-conversion-functions#accurateCastOrNull) function were applied to the right side.

This means that the data type becomes [Nullable](/reference/data-types/nullable), and if the conversion
cannot be performed, it returns [NULL](/reference/settings/formats/input-format#input_format_null_as_default).

**Example**

```sql title="Query"
SELECT '1' IN (SELECT 1);
```

```text title="Response"
┌─in('1', _subquery49)─┐
│                    1 │
└──────────────────────┘
```

If the right side of the operator is the name of a table (for example, `UserID IN users`), this is equivalent to the subquery `UserID IN (SELECT * FROM users)`. Use this when working with external data that is sent along with the query. For example, the query can be sent together with a set of user IDs loaded to the 'users' temporary table, which should be filtered.

If the right side of the operator is a table name that has the Set engine (a prepared data set that is always in RAM), the data set will not be created over again for each query.

The subquery may specify more than one column for filtering tuples.

Example:

```sql title="Query"
SELECT (CounterID, UserID) IN (SELECT CounterID, UserID FROM ...) FROM ...
```

The columns to the left and right of the `IN` operator should have the same type.

The `IN` operator and subquery may occur in any part of the query, including in aggregate functions and lambda functions.
Example:

```sql title="Query"
SELECT
    EventDate,
    avg(UserID IN
    (
        SELECT UserID
        FROM datasets.metrica_hits
        WHERE EventDate = toDate('2014-03-17')
    )) AS ratio
FROM datasets.metrica_hits
GROUP BY EventDate
ORDER BY EventDate ASC
```

```text title="Response"
┌──EventDate─┬────ratio─┐
│ 2014-03-17 │        1 │
│ 2014-03-18 │ 0.807696 │
│ 2014-03-19 │ 0.755406 │
│ 2014-03-20 │ 0.723218 │
│ 2014-03-21 │ 0.697021 │
│ 2014-03-22 │ 0.647851 │
│ 2014-03-23 │ 0.648416 │
└────────────┴──────────┘
```

For each day after March 17th, count the percentage of pageviews made by users who visited the site on March 17th.
A subquery in the `IN` clause is always run just one time on a single server. There are no dependent subqueries.

## NULL Processing {#null-processing}

During request processing, the `IN` operator assumes that the result of an operation with [NULL](/reference/settings/formats/input-format#input_format_null_as_default) always equals `0`, regardless of whether `NULL` is on the right or left side of the operator. `NULL` values are not included in any dataset, do not correspond to each other and cannot be compared if [transform_null_in = 0](/reference/settings/session-settings/other#transform_null_in).

Here is an example with the `t_null` table:

```text
┌─x─┬────y─┐
│ 1 │ ᴺᵁᴸᴸ │
│ 2 │    3 │
└───┴──────┘
```

Running the query `SELECT x FROM t_null WHERE y IN (NULL,3)` gives you the following result:

```text
┌─x─┐
│ 2 │
└───┘
```

You can see that the row in which `y = NULL` is thrown out of the query results. This is because ClickHouse can't decide whether `NULL` is included in the `(NULL,3)` set, returns `0` as the result of the operation, and `SELECT` excludes this row from the final output.

```sql
SELECT y IN (NULL, 3)
FROM t_null
```

```text
┌─in(y, tuple(NULL, 3))─┐
│                     0 │
│                     1 │
└───────────────────────┘
```

## IN in External Memory {#in-in-external-memory}

The set that `IN` builds from a subquery or a table can be written to disk when it is too large to
keep in memory. Lookups then read the set from disk, which requires additional disk I/O and can make
queries slower. A list of values, such as `IN (1, 2, 3)`, and a table with the `Set` engine always
stay in memory.

Two settings control when spilling starts:

- `max_bytes_before_external_set` sets a threshold in bytes of total query memory. It defaults to `0`
  (disabled).
- `max_bytes_ratio_before_external_set` sets a fraction of available memory under the query's
  `max_memory_usage` and the server or user limits, measured at the start of execution. It defaults to
  `0.5`, half of the available memory, and has no effect when no limit applies.

When both thresholds apply, the smaller is used. A set is written to disk only once it takes at least
16 MiB, or the threshold if it is smaller. For example, this query writes the set to disk once the set
takes at least 16 MiB:

```sql
SELECT count()
FROM numbers(10000000)
WHERE number IN (SELECT number * 3 FROM numbers(10000000))
SETTINGS max_bytes_before_external_set = 16777216;
```

A set is usually built before the rest of the query takes much memory. A set that stays in memory while
it is built can still be written to disk later, while the query uses it: once query memory, together with
the memory that the set keeps when it is on disk, such as its Bloom filter, exceeds the threshold, the set is
written to disk, and most of its memory is released for the rest of the query, such as an aggregation that
grows after the set is built.

These thresholds do not cap memory usage. Leave room for other query processing and the spill itself.

A set on disk keeps a Bloom filter of its keys in memory, so that lookups of keys that are not in the set
can skip reading the disk. `max_bytes_for_external_set_bloom_filter` limits the memory of the filter,
128 MiB by default.

A set on disk also caches in memory the blocks that its lookups read, so that later lookups of keys in
the same blocks do not read the disk again. `max_bytes_for_external_set_cache` limits the memory of the
cache, 128 MiB by default.

A set written to disk while it is built cannot be used by the primary key or data skipping indexes. With
`GLOBAL IN`, the temporary table that sends the result of the subquery to the remote servers stays in
memory, while the sets that the remote servers build from it can be written to disk.

When a set is written to disk while it is built, the whole subquery is read before the size limits of the
set are checked: `max_rows_in_set` counts its distinct keys, and `max_bytes_in_set` counts each key at
its width in the set, from 1 to 32 bytes, such as 8 bytes for a `UInt64` and 16 bytes for a `String`, but
not the memory that lookups use, such as the Bloom filter and the cache. With
`set_overflow_mode = 'break'`, the set keeps the keys that come first in the order in which it stores
them on disk, up to the limits, and not the keys of the first rows of the subquery. For keys of numbers,
dates and short `FixedString` values, alone or in a tuple, these are the smallest keys. Other keys, such
as `String`, form an arbitrary subset.

## Distributed Subqueries {#distributed-subqueries}

There are two options for `IN` operators with subqueries (similar to `JOIN` operators): normal `IN` / `JOIN` and `GLOBAL IN` / `GLOBAL JOIN`. They differ in how they are run for distributed query processing.

<Note>
Remember that the algorithms described below may work differently depending on the [settings](/reference/settings/session-settings) `distributed_product_mode` setting.
</Note>

When using the regular `IN`, the query is sent to remote servers, and each of them runs the subqueries in the `IN` or `JOIN` clause.

When using `GLOBAL IN` / `GLOBAL JOIN`, first all the subqueries are run for `GLOBAL IN` / `GLOBAL JOIN`, and the results are collected in temporary tables. Then the temporary tables are sent to each remote server, where the queries are run using this temporary data.

For `GLOBAL ... JOIN`, which side of the join is calculated as the subquery depends on the join kind: for `LEFT` and `INNER` joins, the right table is calculated; for `RIGHT` joins, the left table is calculated instead, since the right table is the preserved side and should be read from shards.

For a non-distributed query, use the regular `IN` / `JOIN`.

Be careful when using subqueries in the `IN` / `JOIN` clauses for distributed query processing.

Let's look at some examples. Assume that each server in the cluster has a normal **local_table**. Each server also has a **distributed_table** table with the **Distributed** type, which looks at all the servers in the cluster.

For a query to the **distributed_table**, the query will be sent to all the remote servers and run on them using the **local_table**.

For example, the query

```sql
SELECT uniq(UserID) FROM distributed_table
```

will be sent to all remote servers as

```sql
SELECT uniq(UserID) FROM local_table
```

and run on each of them in parallel, until it reaches the stage where intermediate results can be combined. Then the intermediate results will be returned to the requestor server and merged on it, and the final result will be sent to the client.

Now let's examine a query with `IN`:

```sql
SELECT uniq(UserID) FROM distributed_table WHERE CounterID = 101500 AND UserID IN (SELECT UserID FROM local_table WHERE CounterID = 34)
```

- Calculation of the intersection of audiences of two sites.

This query will be sent to all remote servers as

```sql
SELECT uniq(UserID) FROM local_table WHERE CounterID = 101500 AND UserID IN (SELECT UserID FROM local_table WHERE CounterID = 34)
```

In other words, the data set in the `IN` clause will be collected on each server independently, only across the data that is stored locally on each of the servers.

This will work correctly and optimally if you are prepared for this case and have spread data across the cluster servers such that the data for a single UserID resides entirely on a single server. In this case, all the necessary data will be available locally on each server. Otherwise, the result will be inaccurate. We refer to this variation of the query as "local IN".

To correct how the query works when data is spread randomly across the cluster servers, you could specify **distributed_table** inside a subquery. The query would look like this:

```sql
SELECT uniq(UserID) FROM distributed_table WHERE CounterID = 101500 AND UserID IN (SELECT UserID FROM distributed_table WHERE CounterID = 34)
```

This query will be sent to all remote servers as

```sql
SELECT uniq(UserID) FROM local_table WHERE CounterID = 101500 AND UserID IN (SELECT UserID FROM distributed_table WHERE CounterID = 34)
```

The subquery will begin running on each remote server. Since the subquery uses a distributed table, the subquery that is on each remote server will be resent to every remote server as:

```sql
SELECT UserID FROM local_table WHERE CounterID = 34
```

For example, if you have a cluster of 100 servers, executing the entire query will require 10,000 elementary requests, which is generally considered unacceptable.

In such cases, you should always use `GLOBAL IN` instead of `IN`. Let's look at how it works for the query:

```sql
SELECT uniq(UserID) FROM distributed_table WHERE CounterID = 101500 AND UserID GLOBAL IN (SELECT UserID FROM distributed_table WHERE CounterID = 34)
```

The requestor server will run the subquery:

```sql
SELECT UserID FROM distributed_table WHERE CounterID = 34
```

and the result will be put in a temporary table in RAM. Then the request will be sent to each remote server as:

```sql
SELECT uniq(UserID) FROM local_table WHERE CounterID = 101500 AND UserID GLOBAL IN _data1
```

The temporary table `_data1` will be sent to every remote server with the query (the name of the temporary table is implementation-defined).

This is more optimal than using the normal `IN`. However, keep the following points in mind:

1.  When creating a temporary table, data is not made unique. To reduce the volume of data transmitted over the network, specify DISTINCT in the subquery. (You do not need to do this for a normal `IN`.)
2.  The temporary table will be sent to all the remote servers. Transmission does not account for network topology. For example, if 10 remote servers reside in a datacenter that is very remote in relation to the requestor server, the data will be sent 10 times over the channel to the remote datacenter. Try to avoid large data sets when using `GLOBAL IN`.
3.  When transmitting data to remote servers, restrictions on network bandwidth are not configurable. You might overload the network.
4.  Try to distribute data across servers so that you do not need to use `GLOBAL IN` on a regular basis.
5.  If you need to use `GLOBAL IN` often, plan the location of the ClickHouse cluster so that a single group of replicas resides in no more than one data center with a fast network between them, so that a query can be processed entirely within a single data center.

It also makes sense to specify a local table in the `GLOBAL IN` clause, in case this local table is only available on the requestor server and you want to use data from it on remote servers.

### Distributed Subqueries and max_rows_in_set {#distributed-subqueries-and-max_rows_in_set}

You can use [`max_rows_in_set`](/reference/settings/session-settings/max-rows#max_rows_in_set) and [`max_bytes_in_set`](/reference/settings/session-settings/max-bytes#max_bytes_in_set) to control how much data is transferred during distributed queries.

This is specially important if the `GLOBAL IN` query returns a large amount of data. Consider the following SQL:

```sql
SELECT * FROM table1 WHERE col1 GLOBAL IN (SELECT col1 FROM table2 WHERE <some_predicate>)
```

If `some_predicate` is not selective enough, it will return a large amount of data and cause performance issues. In such cases, it is wise to limit the data transfer over the network. Also, note that [`set_overflow_mode`](/reference/settings/session-settings/other#set_overflow_mode) is set to `throw` (by default) meaning that an exception is raised when these thresholds are met.

### Distributed Subqueries and max_parallel_replicas {#distributed-subqueries-and-max_parallel_replicas}

When [max_parallel_replicas](#distributed-subqueries-and-max_parallel_replicas) is greater than 1, distributed queries are further transformed.

For example, the following:

```sql
SELECT CounterID, count() FROM distributed_table_1 WHERE UserID GLOBAL IN (SELECT UserID FROM local_table_2 WHERE CounterID < 100)
SETTINGS max_parallel_replicas=3
```

is transformed on each server into:

```sql
SELECT CounterID, count() FROM local_table_1 WHERE UserID IN _data1
SETTINGS parallel_replicas_count=3, parallel_replicas_offset=M
```

where `M` is between `1` and `3` depending on which replica the local query is executing on.

These settings affect every MergeTree-family table in the query and have the same effect as applying `SAMPLE 1/3 OFFSET (M-1)/3` on each table.

These settings would also split `local_table_2` if it were read on the shards. So a shard is read from several replicas only if the query sent to it reads one table.

With a plain `IN` or `JOIN`, each shard is read from one replica. To use several replicas, write `GLOBAL IN`, `GLOBAL INNER JOIN` or `GLOBAL LEFT JOIN`: every replica then gets the second table in full.

Before version 27.1, a plain `IN` or `JOIN` could return incorrect results here, unless both tables were sampled by the same key.

If a table doesn't have a sampling key, more flexible options for [parallel_replicas_custom_key](/reference/settings/session-settings/parallel-replicas#parallel_replicas_custom_key) can be used that can produce different and more optimal behaviour.
)DOCS_MD",
        .syntax = R"(
expr IN (literal [, ...])
expr IN table | (subquery) | table_function(...)
expr [GLOBAL] [NOT] IN ...
)",
        .related = {"SELECT", "WHERE", "JOIN", "INTERSECT"},
    };

    return documentation;
}

}
