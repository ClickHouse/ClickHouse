#include <unordered_set>

#include <Parsers/Prometheus/PrometheusQueryParsingUtil.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/checkStackSize.h>
#include <Common/isValidUTF8.h>

#include "config.h"

#if USE_ANTLR4_GRAMMARS
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Common/re2.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdocumentation"
#pragma clang diagnostic ignored "-Wdocumentation-deprecated-sync"
#pragma clang diagnostic ignored "-Wdocumentation-html"
#pragma clang diagnostic ignored "-Wextra-semi"
#pragma clang diagnostic ignored "-Winconsistent-missing-destructor-override"
#pragma clang diagnostic ignored "-Wshadow-field"
#pragma clang diagnostic ignored "-Wshadow-field-in-constructor"
#pragma clang diagnostic ignored "-Wsuggest-destructor-override"
#include <antlr4_grammars/PromQLLexer.h>
#include <antlr4_grammars/PromQLParser.h>
#include <antlr4_grammars/PromQLParserBaseVisitor.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#pragma clang diagnostic pop
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int LOGICAL_ERROR;
}

#if USE_ANTLR4_GRAMMARS

namespace
{
    using ScalarType = PrometheusQueryTree::ScalarType;
    using TimestampType = PrometheusQueryTree::TimestampType;
    using DurationType = PrometheusQueryTree::DurationType;
    using ResultType = PrometheusQueryResultType;
    using Node = PrometheusQueryTree::Node;

    size_t convertCodePointPositionToByteOffset(std::string_view query, size_t position)
    {
        return UTF8::computeBytesBeforeCodePoint(
            reinterpret_cast<const UInt8 *>(query.data()), query.size(), position);
    }

    /// Maps ANTLR code-point positions to byte offsets of a UTF-8 query.
    ///
    /// `ANTLRInputStream` converts a UTF-8 query to code points, so `Token::getStartIndex` and other
    /// parser positions are 0-based code-point indices, while the rest of the code works in byte
    /// offsets. The tree builder asks for the position of every node, so the mapping is built once
    /// per query: converting each position by scanning the query from the beginning made parsing
    /// quadratic in the query length (a balanced scalar expression after a long comment rescanned
    /// the comment for every literal and operator).
    struct CodePointByteOffsets
    {
        /// `byte_offsets[i]` is the byte offset of code point `i`; the last entry is the query's byte
        /// size, so a position past the last code point saturates to the end of the query.
        std::vector<size_t> byte_offsets;

        [[nodiscard]] size_t byteOffset(size_t code_point) const
        {
            return code_point < byte_offsets.size() ? byte_offsets[code_point] : byte_offsets.back();
        }
    };

    CodePointByteOffsets computeCodePointByteOffsets(std::string_view query)
    {
        CodePointByteOffsets res;
        res.byte_offsets.reserve(query.size() + 1);
        for (size_t byte = 0; byte < query.size();)
        {
            res.byte_offsets.push_back(byte);
            /// The builder is used only for queries the lexer accepted, so the input is valid UTF-8
            /// and this walks the same code points ANTLR did.
            byte += UTF8::seqLength(static_cast<UInt8>(query[byte]));
        }
        res.byte_offsets.push_back(query.size());
        return res;
    }

    /// Handles errors while a promql query is parsed.
    class ErrorListener : public antlr4::BaseErrorListener
    {
    public:
        explicit ErrorListener(std::string_view promql_query_) : promql_query(promql_query_) {}

        void setError(const String & error_message_, size_t error_pos_)
        {
            /// Only the first error is interesting.
            if (!hasError() && !error_message_.empty())
            {
                error_pos = error_pos_;
                error_message = error_message_;
            }
        }

        [[nodiscard]] bool hasError() const { return !error_message.empty(); }
        [[nodiscard]] size_t getErrorPos() const { return error_pos; }
        [[nodiscard]] const String & getErrorMessage() const { return error_message; }

    protected:
        void syntaxError(antlr4::Recognizer * /* recognizer */, antlr4::Token * offending_symbol,
            size_t line, size_t position_in_line, const std::string & msg, std::exception_ptr /* exception */) override
        {
            chassert(!msg.empty());

            /// Only the first error is reported, so there is nothing to compute for the later ones.
            /// This early return is what keeps the parse linear: the lexer recovers from an
            /// unrecognized character by skipping it and calling this listener again for the next
            /// one, and converting an error position to a byte offset scans the query from its
            /// start, so doing it for every error would be quadratic in the query length (e.g. a
            /// query padded with a megabyte of NUL bytes used to keep a thread busy for tens of
            /// minutes, uncancellable because it happens during analysis).
            if (hasError())
                return;

            size_t pos = 0;
            if (offending_symbol)
                pos = convertCodePointPositionToByteOffset(promql_query, offending_symbol->getStartIndex());
            else  /// `offending_symbol` can be null if `recognizer` is a lexer.
                pos = convertLineAndPositionInLine(line, position_in_line);

            setError(msg, pos);
        }

        /// ANTLR4's lexer returns the position of an error as a line number and a position in that line;
        /// we need to convert them to a byte offset.
        [[nodiscard]] size_t convertLineAndPositionInLine(size_t line, size_t position_in_line) const
        {
            size_t char_index = 0;
            if (line != 1)
            {
                size_t cur_line = 1;
                while (char_index != promql_query.length())
                {
                    char c = promql_query[char_index];
                    ++char_index;
                    /// ANTLR4 considers only '\n' as end-of-line (see LexerATNSimulator::consume()).
                    if (c == '\n')
                    {
                        ++cur_line;
                        if (cur_line == line)
                            break;
                    }
                }
            }
            auto line_suffix = promql_query.substr(char_index);
            return char_index + UTF8::computeBytesBeforeCodePoint(
                reinterpret_cast<const UInt8 *>(line_suffix.data()), line_suffix.size(), position_in_line);
        }

    private:
        std::string_view promql_query;
        size_t error_pos = String::npos;
        String error_message;
    };

    /// A lexer that gives up on the rest of the input after the first unrecognized character.
    /// The stock lexer recovers by skipping just that character and carrying on, so an input with
    /// a long tail of bad bytes (e.g. a `FixedString` padded with NUL bytes) reports one error per
    /// byte. Only the first error is ever reported and a parse with a recorded error always fails,
    /// so lexing the remainder is wasted work - a megabyte of NUL bytes used to keep a thread busy
    /// for minutes, uncancellable because parsing happens during query analysis.
    class PromQLLexerBailingOutOnError : public antlr4_grammars::PromQLLexer
    {
    public:
        using antlr4_grammars::PromQLLexer::PromQLLexer;

        void recover(const antlr4::LexerNoViableAltException &) override
        {
            /// Pretend the input ended here, so that the lexer emits EOF and stops.
            antlr4::CharStream * stream = getInputStream();
            stream->seek(stream->size());
            hitEOF = true;
        }
    };

    /// A simulator that throws `TOO_DEEP_RECURSION` instead of overflowing the stack while it looks ahead to choose an alternative.
    class ParserATNSimulatorCheckingStackSize : public antlr4::atn::ParserATNSimulator
    {
    public:
        using antlr4::atn::ParserATNSimulator::ParserATNSimulator;

    protected:
        void closureCheckingStopState(
            const std::shared_ptr<antlr4::atn::ATNConfig> & config,
            antlr4::atn::ATNConfigSet * configs,
            antlr4::atn::ATNConfig::Set & closure_busy,
            bool collect_predicates,
            bool full_ctx,
            int depth,
            bool treat_eof_as_epsilon) override
        {
            /// The lookahead leaves the rules ending at the same token one by one, each in a nested call, and it
            /// does so before the parser enters any of those rules, so the checks of the parser don't help.
            /// The grammar has no decision that looks ahead through nested rules; this guards against adding one.
            checkStackSize();
            antlr4::atn::ParserATNSimulator::closureCheckingStopState(
                config, configs, closure_busy, collect_predicates, full_ctx, depth, treat_eof_as_epsilon);
        }
    };

    /// An error strategy that reports a syntax error as the stock one does, and then stops the parser instead of recovering.
    /// Any syntax error fails the parse and only the first one is reported, so the recovery is wasted work. And it is
    /// quadratic in the nesting depth: for every rule it leaves, the stock strategy walks all the enclosing rules,
    /// e.g. once per unclosed parenthesis of `((...((1`.
    class ErrorStrategyBailingOutOnError : public antlr4::DefaultErrorStrategy
    {
    public:
        void reportError(antlr4::Parser * recognizer, const antlr4::RecognitionException & e) override
        {
            antlr4::DefaultErrorStrategy::reportError(recognizer, e);
            throw antlr4::ParseCancellationException();
        }

    protected:
        void reportUnwantedToken(antlr4::Parser * recognizer) override
        {
            antlr4::DefaultErrorStrategy::reportUnwantedToken(recognizer);
            throw antlr4::ParseCancellationException();
        }

        bool singleTokenInsertion(antlr4::Parser * /* recognizer */) override
        {
            /// The stock function finds the tokens which can follow the missing one before it reports anything, and for that
            /// it leaves the enclosing rules one by one, each in a nested call, in a function that has no place for a stack
            /// check. So `---...---(1` overflowed the stack there, though the parser itself had passed its checks.
            return false;
        }
    };

    /// A parser that throws `TOO_DEEP_RECURSION` on a deeply nested query instead of overflowing the stack.
    class PromQLParserCheckingStackSize : public antlr4_grammars::PromQLParser
    {
    public:
        explicit PromQLParserCheckingStackSize(antlr4::TokenStream * input) : antlr4_grammars::PromQLParser(input)
        {
            setErrorHandler(std::make_shared<ErrorStrategyBailingOutOnError>());

            /// The new simulator works on the same automaton and caches as the stock one:
            /// they belong to the grammar, and `setInterpreter` destroys only the stock simulator.
            const auto * const stock_simulator = getInterpreter<antlr4::atn::ParserATNSimulator>();
            setInterpreter(new ParserATNSimulatorCheckingStackSize(
                this, stock_simulator->atn, stock_simulator->decisionToDFA, stock_simulator->getSharedContextCache()));
        }

        using antlr4_grammars::PromQLParser::enterRecursionRule;

        /// The generated code enters every rule through one of these two functions,
        /// so any recursion of the parser on nested rules passes a check.
        void enterRule(antlr4::ParserRuleContext * localctx, size_t state, size_t rule_index) override
        {
            checkStackSize();
            antlr4_grammars::PromQLParser::enterRule(localctx, state, rule_index);
        }

        void enterRecursionRule(antlr4::ParserRuleContext * localctx, size_t state, size_t rule_index, int precedence) override
        {
            checkStackSize();
            antlr4_grammars::PromQLParser::enterRecursionRule(localctx, state, rule_index, precedence);
        }
    };

    [[noreturn]] void throwInconsistentSchema(std::string_view context_name, std::string_view token)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Schema '{}' is inconsistent with {}", context_name, token);
    }

    /// Helps to build a PrometheusQueryTree.
    class PrometheusQueryTreeBuilder : public antlr4_grammars::PromQLParserBaseVisitor
    {
    public:
        explicit PrometheusQueryTreeBuilder(
            std::string_view promql_query_,
            UInt32 time_scale_,
            const CodePointByteOffsets & code_point_byte_offsets_,
            ErrorListener & error_listener_)
            : promql_query(promql_query_),
              time_scale(time_scale_),
              code_point_byte_offsets(code_point_byte_offsets_),
              error_listener(error_listener_) {}

        Node * makeNode(antlr4::ParserRuleContext * expression)
        {
            std::any any = visit(expression);
            if (Node * node = anyToNodePtr(any))
            {
                /// The innermost expression sets it first, so parentheses around a node are not included, as in Prometheus.
                if (!node->start_pos)
                    node->start_pos = getStartPos(expression);
                return node;
            }

            chassert(error_listener.hasError());
            return nullptr;
        }

        VectorWithMemoryTracking<std::unique_ptr<Node>> extractNodes() { return std::exchange(nodes, {}); }

    private:
        std::string_view promql_query;
        UInt32 time_scale;
        const CodePointByteOffsets & code_point_byte_offsets;
        ErrorListener & error_listener;
        VectorWithMemoryTracking<std::unique_ptr<Node>> nodes;

        Node * addNode(std::unique_ptr<Node> new_node)
        {
            return nodes.emplace_back(std::move(new_node)).get();
        }

        void addChild(Node * parent, Node * new_child)
        {
            chassert(!new_child->parent);
            new_child->parent = parent;
            parent->children.push_back(new_child);
        }

        static String getText(const antlr4::tree::TerminalNode * ctx) { return ctx->getSymbol()->getText(); }

        size_t getStartPos(const antlr4::tree::TerminalNode * ctx) const
        {
            return code_point_byte_offsets.byteOffset(ctx->getSymbol()->getStartIndex());
        }

        size_t getStartPos(const antlr4::ParserRuleContext * ctx) const
        {
            return getStartPos(ctx->getStart());
        }

        size_t getStartPos(const antlr4::Token * token) const
        {
            return code_point_byte_offsets.byteOffset(token->getStartIndex());
        }

        bool parseStringLiteral(const antlr4::tree::TerminalNode * ctx, String & result)
        {
            String error_message;
            size_t error_pos = 0;
            if (!PrometheusQueryParsingUtil::tryParseStringLiteral(getText(ctx), result, &error_message, &error_pos))
            {
                error_listener.setError(error_message, error_pos + getStartPos(ctx));
                return false;
            }
            return true;
        }

        bool parseScalar(
            const antlr4::tree::TerminalNode * ctx,
            ScalarType & result,
            bool * is_duration = nullptr,
            std::optional<Int64> * duration_ms = nullptr)
        {
            String error_message;
            size_t error_pos = 0;
            if (!PrometheusQueryParsingUtil::tryParseScalar(
                    getText(ctx), result, &error_message, &error_pos, is_duration, duration_ms))
            {
                error_listener.setError(error_message, error_pos + getStartPos(ctx));
                return false;
            }
            return true;
        }

        bool parseTimestamp(const antlr4::tree::TerminalNode * ctx, TimestampType & result)
        {
            String error_message;
            size_t error_pos = 0;
            if (!PrometheusQueryParsingUtil::tryParseTimestamp(
                    getText(ctx), time_scale, result, &error_message, &error_pos, /* allow_octal_literals */ true))
            {
                error_listener.setError(error_message, error_pos + getStartPos(ctx));
                return false;
            }
            return true;
        }

        bool parseOffset(const antlr4::tree::TerminalNode * ctx, DurationType & result)
        {
            String error_message;
            size_t error_pos = 0;
            if (!PrometheusQueryParsingUtil::tryParseOffset(
                    getText(ctx), time_scale, result, &error_message, &error_pos, /* allow_octal_literals */ true))
            {
                error_listener.setError(error_message, error_pos + getStartPos(ctx));
                return false;
            }
            return true;
        }

        bool parseSelectorRange(const antlr4::tree::TerminalNode * ctx, DurationType & res_range)
        {
            String error_message;
            size_t error_pos = 0;
            if (!PrometheusQueryParsingUtil::tryParseSelectorRange(getText(ctx), time_scale, res_range, &error_message, &error_pos))
            {
                error_listener.setError(error_message, error_pos + getStartPos(ctx));
                return false;
            }
            return true;
        }

        bool parseSubqueryRange(const antlr4::tree::TerminalNode * ctx, DurationType & res_range, std::optional<DurationType> & res_step)
        {
            String error_message;
            size_t error_pos = 0;
            if (!PrometheusQueryParsingUtil::tryParseSubqueryRange(getText(ctx), time_scale, res_range, res_step, &error_message, &error_pos))
            {
                error_listener.setError(error_message, error_pos + getStartPos(ctx));
                return false;
            }
            return true;
        }

        using Matcher = PrometheusQueryTree::Matcher;
        using MatcherType = PrometheusQueryTree::MatcherType;
        using MatcherList = PrometheusQueryTree::MatcherList;
        using Scalar = PrometheusQueryTree::Scalar;
        using StringLiteral = PrometheusQueryTree::StringLiteral;
        using InstantSelector = PrometheusQueryTree::InstantSelector;
        using RangeSelector = PrometheusQueryTree::RangeSelector;
        using Subquery = PrometheusQueryTree::Subquery;
        using Offset = PrometheusQueryTree::Offset;
        using Function = PrometheusQueryTree::Function;
        using UnaryOperator = PrometheusQueryTree::UnaryOperator;
        using BinaryOperator = PrometheusQueryTree::BinaryOperator;
        using AggregationOperator = PrometheusQueryTree::AggregationOperator;

        /// Makes a node for a string literal after unquoting and unescaping it.
        Node * makeStringLiteral(antlr4::tree::TerminalNode * ctx)
        {
            auto new_node = std::make_unique<StringLiteral>();
            if (!parseStringLiteral(ctx, new_node->string))
            {
                chassert(error_listener.hasError());
                return nullptr;
            }
            return addNode(std::move(new_node));
        }

        /// Makes a node for a scalar or an interval literal after parsing it.
        Node * makeScalar(antlr4::tree::TerminalNode * ctx)
        {
            ScalarType scalar = 0;
            bool is_duration = false;
            std::optional<Int64> duration_ms;
            if (!parseScalar(ctx, scalar, &is_duration, &duration_ms))
            {
                chassert(error_listener.hasError());
                return nullptr;
            }
            auto new_node = std::make_unique<Scalar>();
            new_node->scalar = scalar;
            new_node->is_duration = is_duration;
            new_node->duration_ms = duration_ms;
            if (is_duration)
                new_node->duration_str = getText(ctx);
            return addNode(std::move(new_node));
        }

        /// Extracts a metric name.
        String getMetricName(antlr4_grammars::PromQLParser::MetricNameContext * ctx) const { return ctx->getText(); }

        /// Extracts a label name, unquoting quoted names.
        bool getLabelName(
            antlr4_grammars::PromQLParser::LabelNameContext * ctx, String & label_name, bool require_non_empty)
        {
            if (auto * string_ctx = ctx->STRING())
            {
                if (!parseStringLiteral(string_ctx, label_name))
                    return false;

                if ((require_non_empty && label_name.empty())
                    || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(label_name.data()), label_name.size()))
                {
                    error_listener.setError(
                        require_non_empty ? "invalid label name for grouping" : "invalid selector identifier",
                        getStartPos(string_ctx));
                    return false;
                }

                return true;
            }

            label_name = ctx->getText();
            return true;
        }

        /// Extracts multiple label names separated by comma.
        Strings getLabelNameList(antlr4_grammars::PromQLParser::LabelNameListContext * ctx)
        {
            Strings label_name_list;

            antlr4_grammars::PromQLParser::LabelNameContext * label_name_ctx = nullptr;
            for (size_t i = 0; (label_name_ctx = ctx->labelName(i)) != nullptr; ++i)
            {
                String label_name;
                if (!getLabelName(label_name_ctx, label_name, /* require_non_empty = */ true))
                    return {};
                label_name_list.push_back(std::move(label_name));
            }

            return label_name_list;
        }

        /// Extracts a matcher.
        bool getMatcher(antlr4_grammars::PromQLParser::LabelMatcherContext * ctx, Matcher & res_matcher)
        {
            auto * label_name_ctx = ctx->labelName();
            auto * label_value_ctx = ctx->STRING();
            auto * op_ctx = ctx->labelMatcherOperator();
            if (!label_name_ctx || !label_value_ctx || !op_ctx)
                throwInconsistentSchema("LabelMatcher", ctx->getText());

            if (!getLabelName(label_name_ctx, res_matcher.label_name, /* require_non_empty = */ false))
                return false;

            MatcherType matcher_type = {};
            if (op_ctx->EQ())
                matcher_type = MatcherType::EQ;
            else if (op_ctx->NE())
                matcher_type = MatcherType::NE;
            else if (op_ctx->RE())
                matcher_type = MatcherType::RE;
            else if (op_ctx->NRE())
                matcher_type = MatcherType::NRE;
            else
                throwInconsistentSchema("LabelMatcher", ctx->getText());

            res_matcher.matcher_type = matcher_type;

            if (!parseStringLiteral(label_value_ctx, res_matcher.label_value))
            {
                chassert(error_listener.hasError());
                return false;
            }

            if (matcher_type == MatcherType::RE || matcher_type == MatcherType::NRE)
            {
                re2::RE2::Options options;
                options.set_log_errors(false);
                re2::RE2 regexp(res_matcher.label_value, options);
                if (!regexp.ok())
                {
                    error_listener.setError(
                        "invalid regular expression in label matcher: " + regexp.error(), getStartPos(ctx));
                    return false;
                }
            }

            return true;
        }

        bool getMatcherForQuotedMetricName(antlr4_grammars::PromQLParser::LabelMatcherContext * ctx, Matcher & res_matcher)
        {
            auto * string_ctx = ctx->STRING();
            if (!string_ctx)
                throwInconsistentSchema("LabelMatcher", ctx->getText());

            res_matcher.label_name = "__name__";
            if (!parseStringLiteral(string_ctx, res_matcher.label_value))
                return false;

            if (res_matcher.label_value.empty()
                || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(res_matcher.label_value.data()), res_matcher.label_value.size()))
            {
                error_listener.setError("invalid selector identifier", getStartPos(string_ctx));
                return false;
            }

            res_matcher.matcher_type = MatcherType::EQ;
            return true;
        }

        Matcher getMatcherForMetricName(antlr4_grammars::PromQLParser::MetricNameContext * ctx)
        {
            Matcher matcher;
            matcher.label_name = "__name__";
            matcher.label_value = getMetricName(ctx);
            matcher.matcher_type = MatcherType::EQ;
            return matcher;
        }

        [[nodiscard]] bool matcherMatchesEmptyString(const Matcher & matcher) const
        {
            switch (matcher.matcher_type)
            {
                case MatcherType::EQ:
                    return matcher.label_value.empty();
                case MatcherType::NE:
                    return !matcher.label_value.empty();
                case MatcherType::RE:
                case MatcherType::NRE:
                {
                    re2::RE2::Options options;
                    options.set_log_errors(false);
                    re2::RE2 regexp(matcher.label_value, options);
                    chassert(regexp.ok());

                    const bool regexp_matches_empty_string = re2::RE2::FullMatch("", regexp);
                    return matcher.matcher_type == MatcherType::RE
                        ? regexp_matches_empty_string
                        : !regexp_matches_empty_string;
                }
            }

            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected PromQL matcher type");
        }

        bool validateSelectorHasNonEmptyMatcher(const MatcherList & matchers, size_t error_pos)
        {
            for (const auto & matcher : matchers)
            {
                if (!matcherMatchesEmptyString(matcher))
                    return true;
            }

            error_listener.setError("vector selector must contain at least one non-empty matcher", error_pos);
            return false;
        }

        /// Makes a node for an instant selector.
        Node * makeInstantSelector(antlr4_grammars::PromQLParser::InstantSelectorContext * ctx)
        {
            auto new_node = std::make_unique<InstantSelector>();

            MatcherList matchers;
            auto * metric_name_ctx = ctx->metricName();
            if (metric_name_ctx)
                matchers.push_back(getMatcherForMetricName(metric_name_ctx));

            if (auto * label_matcher_list_ctx = ctx->labelMatcherList())
            {
                antlr4_grammars::PromQLParser::LabelMatcherContext * label_matcher_ctx = nullptr;
                for (size_t i = 0; (label_matcher_ctx = label_matcher_list_ctx->labelMatcher(i)) != nullptr; ++i)
                {
                    Matcher matcher;
                    bool parsed = label_matcher_ctx->labelName()
                        ? getMatcher(label_matcher_ctx, matcher)
                        : getMatcherForQuotedMetricName(label_matcher_ctx, matcher);
                    if (!parsed)
                    {
                        chassert(error_listener.hasError());
                        return nullptr;
                    }

                    if (metric_name_ctx && matcher.label_name == "__name__")
                    {
                        error_listener.setError(
                            "metric name must not be set twice", getStartPos(label_matcher_ctx->getStart()));
                        return nullptr;
                    }

                    matchers.push_back(std::move(matcher));
                }
            }

            if (!validateSelectorHasNonEmptyMatcher(matchers, getStartPos(ctx)))
                return nullptr;

            new_node->matchers = std::move(matchers);
            return addNode(std::move(new_node));
        }

        /// Makes a node for a range selector.
        Node * makeRangeSelector(antlr4_grammars::PromQLParser::RangeSelectorContext * ctx)
        {
            auto new_node = std::make_unique<RangeSelector>();
            auto * instant_selector_ctx = ctx->instantSelector();
            auto * selector_range_ctx = ctx->SELECTOR_RANGE();
            if (!instant_selector_ctx || !selector_range_ctx)
                throwInconsistentSchema("RangeSelector", ctx->getText());

            auto * instant_selector = makeInstantSelector(instant_selector_ctx);

            if (!instant_selector || !parseSelectorRange(selector_range_ctx, new_node->range))
            {
                chassert(error_listener.hasError());
                return nullptr;
            }

            addChild(new_node.get(), instant_selector);
            return addNode(std::move(new_node));
        }

        /// Makes a node for a subquery operator.
        Node * makeSubquery(antlr4_grammars::PromQLParser::SubqueryOpContext * ctx, Node * expression)
        {
            auto new_node = std::make_unique<Subquery>();
            auto * subquery_range_ctx = ctx->SUBQUERY_RANGE();
            if (!subquery_range_ctx)
                throwInconsistentSchema("SubqueryOp", ctx->getText());

            if (!parseSubqueryRange(subquery_range_ctx, new_node->range, new_node->step))
            {
                chassert(error_listener.hasError());
                return nullptr;
            }

            addChild(new_node.get(), expression);

            auto * res_node = addNode(std::move(new_node));

            if (auto * offset_op_ctx = ctx->offsetOp())
                res_node = makeOffset(offset_op_ctx, res_node);

            return res_node;
        }

        /// Makes a node for [@ timestamp][offset <offset>],
        Node * makeOffset(antlr4_grammars::PromQLParser::OffsetOpContext * ctx, Node * expression)
        {
            auto new_node = std::make_unique<Offset>();
            new_node->result_type = expression->result_type;

            bool ok = true;

            if (auto * timestamp_ctx = ctx->timestamp())
            {
                if (auto * number_ctx = timestamp_ctx->NUMBER())
                {
                    new_node->at_modifier = Offset::AtModifier::Timestamp;
                    auto & timestamp = new_node->at_timestamp.emplace();
                    ok &= parseTimestamp(number_ctx, timestamp);
                    if (ok && timestamp_ctx->SUB())
                        timestamp = -timestamp;
                }
                else if (timestamp_ctx->START())
                {
                    new_node->at_modifier = Offset::AtModifier::Start;
                }
                else if (timestamp_ctx->END())
                {
                    new_node->at_modifier = Offset::AtModifier::End;
                }
                else
                    throwInconsistentSchema("OffsetOp", ctx->getText());
            }

            if (auto * offset_value_ctx = ctx->offsetValue())
            {
                auto * number_ctx = offset_value_ctx->NUMBER();
                if (!number_ctx)
                    throwInconsistentSchema("OffsetOp", ctx->getText());
                auto & offset_value = new_node->offset_value.emplace();
                ok &= parseOffset(number_ctx, offset_value);
                if (ok && offset_value_ctx->SUB())
                    offset_value = -offset_value;
            }

            if (!ok)
            {
                chassert(error_listener.hasError());
                return nullptr;
            }

            addChild(new_node.get(), expression);
            return addNode(std::move(new_node));
        }

        /// Makes a node for an unary operation.
        Node * makeUnaryOperator(std::string_view operator_name, Node * argument)
        {
            auto new_node = std::make_unique<UnaryOperator>();
            new_node->result_type = argument->result_type;
            new_node->operator_name = operator_name;
            addChild(new_node.get(), argument);
            return addNode(std::move(new_node));
        }

        Node * makeUnaryOperator(antlr4_grammars::PromQLParser::UnaryOpContext * ctx, Node * argument)
        {
            std::string_view operator_name;
            if (ctx->ADD())
                operator_name = "+";
            else if (ctx->SUB())
                operator_name = "-";
            else
                throwInconsistentSchema("UnaryOp", ctx->getText());

            return makeUnaryOperator(operator_name, argument);
        }

        /// Makes a node for a binary operation.
        Node * makeBinaryOperator(std::string_view operator_name, Node * left_argument, Node * right_argument,
                                  antlr4_grammars::PromQLParser::GroupingContext * grouping, bool bool_modifier)
        {
            auto new_node = std::make_unique<BinaryOperator>();
            new_node->operator_name = operator_name;
            new_node->result_type = getBinaryOperatorResultType(left_argument->result_type, right_argument->result_type);

            new_node->children.reserve(2);
            addChild(new_node.get(), left_argument);
            addChild(new_node.get(), right_argument);

            if (grouping)
            {
                if (auto * on_ctx = grouping->on_())
                {
                    auto * labels_ctx = on_ctx->labelNameList();
                    if (!labels_ctx)
                        throwInconsistentSchema("Grouping", grouping->getText());
                    new_node->on = true;
                    new_node->labels = getLabelNameList(labels_ctx);
                }
                else if (auto * ignoring_ctx = grouping->ignoring())
                {
                    auto * labels_ctx = ignoring_ctx->labelNameList();
                    if (!labels_ctx)
                        throwInconsistentSchema("Grouping", grouping->getText());
                    new_node->ignoring = true;
                    new_node->labels = getLabelNameList(labels_ctx);
                }
                if (auto * group_left_ctx = grouping->groupLeft())
                {
                    new_node->group_left = true;
                    if (auto * extra_labels_ctx = group_left_ctx->labelNameList())
                        new_node->extra_labels = getLabelNameList(extra_labels_ctx);
                }
                else if (auto * group_right_ctx = grouping->groupRight())
                {
                    new_node->group_right = true;
                    if (auto * extra_labels_ctx = group_right_ctx->labelNameList())
                        new_node->extra_labels = getLabelNameList(extra_labels_ctx);
                }

                if (!error_listener.hasError() && new_node->on && !new_node->extra_labels.empty())
                {
                    UnorderedSetWithMemoryTracking<std::string_view> extra_labels;
                    extra_labels.reserve(new_node->extra_labels.size());
                    for (const auto & extra_label : new_node->extra_labels)
                        extra_labels.emplace(extra_label);

                    for (const auto & label : new_node->labels)
                    {
                        if (extra_labels.contains(label))
                        {
                            const size_t error_pos = convertCodePointPositionToByteOffset(
                                promql_query, grouping->getStart()->getStartIndex());
                            error_listener.setError(
                                "label " + PrometheusQueryParsingUtil::quoteStringLiteral(label) + " must not occur in ON and GROUP clause at once",
                                error_pos);
                            break;
                        }
                    }
                }
            }
            new_node->bool_modifier = bool_modifier;

            return addNode(std::move(new_node));
        }

        Node * makeBinaryOperator(antlr4_grammars::PromQLParser::PowOpContext * ctx, Node * left_argument, Node * right_argument)
        {
            return makeBinaryOperator("^", left_argument, right_argument, ctx->grouping(), /* bool_modifier = */ false);
        }

        Node * makeBinaryOperator(antlr4_grammars::PromQLParser::MultOpContext * ctx, Node * left_argument, Node * right_argument)
        {
            std::string_view operator_name;
            if (ctx->MULT())
                operator_name = "*";
            else if (ctx->DIV())
                operator_name = "/";
            else if (ctx->MOD())
                operator_name = "%";
            else if (ctx->ATAN2())
                operator_name = "atan2";
            else
                throwInconsistentSchema("MultOp", ctx->getText());

            return makeBinaryOperator(operator_name, left_argument, right_argument, ctx->grouping(), /* bool_modifier = */ false);
        }

        Node * makeBinaryOperator(antlr4_grammars::PromQLParser::AddOpContext * ctx, Node * left_argument, Node * right_argument)
        {
            std::string_view operator_name;
            if (ctx->ADD())
                operator_name = "+";
            else if (ctx->SUB())
                operator_name = "-";
            else
                throwInconsistentSchema("AddOp", ctx->getText());

            return makeBinaryOperator(operator_name, left_argument, right_argument, ctx->grouping(), /* bool_modifier = */ false);
        }

        Node * makeBinaryOperator(antlr4_grammars::PromQLParser::CompareOpContext * ctx, Node * left_argument, Node * right_argument)
        {
            std::string_view operator_name;
            if (ctx->DEQ())
                operator_name = "==";
            else if (ctx->NE())
                operator_name = "!=";
            else if (ctx->GT())
                operator_name = ">";
            else if (ctx->LT())
                operator_name = "<";
            else if (ctx->GE())
                operator_name = ">=";
            else if (ctx->LE())
                operator_name = "<=";
            else if (ctx->TRIM_LOWER())
                operator_name = ">/";
            else if (ctx->TRIM_UPPER())
                operator_name = "</";
            else
                throwInconsistentSchema("CompareOp", ctx->getText());

            bool bool_modifier = (ctx->BOOL() != nullptr);

            /// The trim operators share the grammar rule with the comparison operators, but they aren't comparisons.
            if (bool_modifier && (ctx->TRIM_LOWER() || ctx->TRIM_UPPER()))
            {
                error_listener.setError("bool modifier can only be used on comparison operators", getStartPos(ctx->BOOL()));
                return nullptr;
            }

            return makeBinaryOperator(operator_name, left_argument, right_argument, ctx->grouping(), bool_modifier);
        }

        Node * makeBinaryOperator(antlr4_grammars::PromQLParser::OrOpContext * ctx, Node * left_argument, Node * right_argument)
        {
            return makeBinaryOperator("or", left_argument, right_argument, ctx->grouping(), /* bool_modifier = */ false);
        }

        Node * makeBinaryOperator(antlr4_grammars::PromQLParser::AndUnlessOpContext * ctx, Node * left_argument, Node * right_argument)
        {
            std::string_view operator_name;
            if (ctx->AND())
                operator_name = "and";
            else if (ctx->UNLESS())
                operator_name = "unless";
            else
                throwInconsistentSchema("AndUnlessOp", ctx->getText());

            return makeBinaryOperator(operator_name, left_argument, right_argument, ctx->grouping(), /* bool_modifier = */ false);
        }

        /// Returns the result type of a binary operator.
        ResultType getBinaryOperatorResultType(ResultType left_argument_type, ResultType right_argument_type)
        {
            if ((left_argument_type == ResultType::SCALAR) && (right_argument_type == ResultType::SCALAR))
                return ResultType::SCALAR;
            else
                return ResultType::INSTANT_VECTOR;
        }

        /// Makes a node to call a function.
        Node * makeFunction(std::string_view function_name, const VectorWithMemoryTracking<Node *> & arguments)
        {
            auto new_node = std::make_unique<Function>();
            new_node->function_name = function_name;
            new_node->result_type = getFunctionResultType(function_name);

            new_node->children.reserve(arguments.size());
            for (auto * argument : arguments)
                addChild(new_node.get(), argument);

            return addNode(std::move(new_node));
        }

        Node * makeFunction(antlr4_grammars::PromQLParser::Function_Context * ctx, const VectorWithMemoryTracking<Node *> & arguments)
        {
            if (auto * function_name_ctx = ctx->FUNCTION())
            {
                const auto function_name = getText(function_name_ctx);
                if ((function_name == "step" || function_name == "range") && !arguments.empty())
                {
                    error_listener.setError(
                        fmt::format("Function '{}' expects no arguments", function_name),
                        getStartPos(function_name_ctx));
                    return nullptr;
                }
                return makeFunction(function_name, arguments);
            }
            if (ctx->START())
                return makeFunction("start", arguments);
            if (ctx->END())
                return makeFunction("end", arguments);
            throwInconsistentSchema("Function", ctx->getText());
        }

        /// Returns the result type of a function.
        ResultType getFunctionResultType(std::string_view function_name)
        {
            if (function_name == "scalar" || function_name == "time" || function_name == "pi"
                || function_name == "min_of" || function_name == "max_of"
                || function_name == "start" || function_name == "end"
                || function_name == "step" || function_name == "range")
                return ResultType::SCALAR;
            else
                return ResultType::INSTANT_VECTOR;
        }

        /// Makes a node for an aggregation operator.
        Node * makeAggregationOperator(std::string_view operator_name, const VectorWithMemoryTracking<Node *> & arguments,
                                       antlr4_grammars::PromQLParser::ByContext * by,
                                       antlr4_grammars::PromQLParser::WithoutContext * without)
        {
            auto new_node = std::make_unique<AggregationOperator>();
            new_node->operator_name = operator_name;
            new_node->result_type = ResultType::INSTANT_VECTOR;
            if (by)
            {
                new_node->by = true;
                auto * labels_ctx = by->labelNameList();
                if (!labels_ctx)
                    throwInconsistentSchema("By", by->getText());
                new_node->labels = getLabelNameList(labels_ctx);
            }
            else if (without)
            {
                new_node->without = true;
                auto * labels_ctx = without->labelNameList();
                if (!labels_ctx)
                    throwInconsistentSchema("Without", without->getText());
                new_node->labels = getLabelNameList(labels_ctx);
            }

            new_node->children.reserve(arguments.size());
            for (auto * argument : arguments)
                addChild(new_node.get(), argument);

            return addNode(std::move(new_node));
        }

        Node * makeAggregationOperator(antlr4_grammars::PromQLParser::AggregationContext * ctx, const VectorWithMemoryTracking<Node *> & arguments)
        {
            auto * operator_name_ctx = ctx->AGGREGATION_OPERATOR();
            if (!operator_name_ctx)
                throwInconsistentSchema("Aggregation", ctx->getText());

            auto operator_name = getText(operator_name_ctx);
            toLowerASCII(operator_name);
            return makeAggregationOperator(operator_name, arguments, ctx->by(), ctx->without());
        }

        /// ANTLR visitors:

        /// The check in the parser doesn't limit the depth of the parse tree: a chain of left-associative
        /// operators like `1+1+...+1` is parsed in a loop, and its tree is as deep as the chain is long.
        /// A visitor descends into a child through one of these two functions.
        std::any visit(antlr4::tree::ParseTree * tree) override
        {
            checkStackSize();
            return antlr4_grammars::PromQLParserBaseVisitor::visit(tree);
        }

        std::any visitChildren(antlr4::tree::ParseTree * node) override
        {
            checkStackSize();
            return antlr4_grammars::PromQLParserBaseVisitor::visitChildren(node);
        }

        std::any visitLiteral(antlr4_grammars::PromQLParser::LiteralContext * ctx) override
        {
            if (auto * number_ctx = ctx->NUMBER())
                return makeScalar(number_ctx);
            else if (auto * string_ctx = ctx->STRING())
                return makeStringLiteral(string_ctx);
            else
                throwInconsistentSchema("Literal", ctx->getText());
        }

        std::any visitInstantSelector(antlr4_grammars::PromQLParser::InstantSelectorContext * ctx) override
        {
            return makeInstantSelector(ctx);
        }

        std::any visitRangeSelector(antlr4_grammars::PromQLParser::RangeSelectorContext * ctx) override
        {
            return makeRangeSelector(ctx);
        }

        std::any visitSelectorWithOffset(antlr4_grammars::PromQLParser::SelectorWithOffsetContext * ctx) override
        {
            Node * res_node = nullptr;
            if (auto * instant_selector_ctx = ctx->instantSelector())
                res_node = makeInstantSelector(instant_selector_ctx);
            else if (auto * range_selector_ctx = ctx->rangeSelector())
                res_node = makeRangeSelector(range_selector_ctx);
            else
                throwInconsistentSchema("Offset", ctx->getText());

            if (!res_node)
            {
                chassert(error_listener.hasError());
                return {};
            }

            auto * offset_op_ctx = ctx->offsetOp();
            if (!offset_op_ctx)
                throwInconsistentSchema("Offset", ctx->getText());

            res_node = makeOffset(offset_op_ctx, res_node);
            return res_node;
        }

        std::any visitVectorOperation(antlr4_grammars::PromQLParser::VectorOperationContext * ctx) override
        {
            if (auto * unary_ctx = ctx->unaryOp())
            {
                auto * argument = makeNode(ctx->vectorOperation(0));
                if (!argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeUnaryOperator(unary_ctx, argument);
            }
            else if (auto * pow_ctx = ctx->powOp())
            {
                auto * left_argument = makeNode(ctx->vectorOperation(0));
                auto * right_argument = makeNode(ctx->vectorOperation(1));
                if (!left_argument || !right_argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeBinaryOperator(pow_ctx, left_argument, right_argument);
            }
            else if (auto * mult_ctx = ctx->multOp())
            {
                auto * left_argument = makeNode(ctx->vectorOperation(0));
                auto * right_argument = makeNode(ctx->vectorOperation(1));
                if (!left_argument || !right_argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeBinaryOperator(mult_ctx, left_argument, right_argument);
            }
            else if (auto * add_ctx = ctx->addOp())
            {
                auto * left_argument = makeNode(ctx->vectorOperation(0));
                auto * right_argument = makeNode(ctx->vectorOperation(1));
                if (!left_argument || !right_argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeBinaryOperator(add_ctx, left_argument, right_argument);
            }
            else if (auto * compare_ctx = ctx->compareOp())
            {
                auto * left_argument = makeNode(ctx->vectorOperation(0));
                auto * right_argument = makeNode(ctx->vectorOperation(1));
                if (!left_argument || !right_argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeBinaryOperator(compare_ctx, left_argument, right_argument);
            }
            else if (auto * or_ctx = ctx->orOp())
            {
                auto * left_argument = makeNode(ctx->vectorOperation(0));
                auto * right_argument = makeNode(ctx->vectorOperation(1));
                if (!left_argument || !right_argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeBinaryOperator(or_ctx, left_argument, right_argument);
            }
            else if (auto * and_unless_ctx = ctx->andUnlessOp())
            {
                auto * left_argument = makeNode(ctx->vectorOperation(0));
                auto * right_argument = makeNode(ctx->vectorOperation(1));
                if (!left_argument || !right_argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeBinaryOperator(and_unless_ctx, left_argument, right_argument);
            }
            else if (auto * subquery_ctx = ctx->subqueryOp())
            {
                auto * expression = makeNode(ctx->vectorOperation(0));
                if (!expression)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                return makeSubquery(subquery_ctx, expression);
            }
            else
            {
                return visitChildren(ctx);
            }
        }

        std::any visitFunction_(antlr4_grammars::PromQLParser::Function_Context * ctx) override
        {
            VectorWithMemoryTracking<Node *> arguments;
            antlr4_grammars::PromQLParser::ParameterContext * parameter_ctx = nullptr;
            for (size_t i = 0; (parameter_ctx = ctx->parameter(i)) != nullptr; ++i)
            {
                Node * argument = makeNode(parameter_ctx);
                if (!argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                arguments.push_back(argument);
            }
            return makeFunction(ctx, arguments);
        }

        std::any visitAggregation(antlr4_grammars::PromQLParser::AggregationContext * ctx) override
        {
            auto * parameter_list_ctx = ctx->parameterList();
            if (!parameter_list_ctx)
                throwInconsistentSchema("Aggregation", ctx->getText());

            VectorWithMemoryTracking<Node *> arguments;
            antlr4_grammars::PromQLParser::ParameterContext * parameter_ctx = nullptr;
            for (size_t i = 0; (parameter_ctx = parameter_list_ctx->parameter(i)) != nullptr; ++i)
            {
                Node * argument = makeNode(parameter_ctx);
                if (!argument)
                {
                    chassert(error_listener.hasError());
                    return {};
                }
                arguments.push_back(argument);
            }
            return makeAggregationOperator(ctx, arguments);
        }

        std::any visitParens(antlr4_grammars::PromQLParser::ParensContext * ctx) override
        {
            auto * expression_ctx = ctx->vectorOperation();
            if (!expression_ctx)
                throwInconsistentSchema("Parens", ctx->getText());

            Node * node = makeNode(expression_ctx);
            if (!node)
            {
                chassert(error_listener.hasError());
                return {};
            }
            return node;
        }

        /// Converts std::any to a pointer to a Node.
        static Node * anyToNodePtr(std::any any)
        {
            if (!any.has_value())
                return nullptr;

            Node ** node_ptr = std::any_cast<Node *>(&any);
            if (!node_ptr)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "PrometheusQueryTreeBuilder: got {} and not Node *", any.type().name());

            return *node_ptr;
        }

        /// If there is no visitor for some specific case we provide no default handling.
        std::any aggregateResult(std::any aggregate, std::any next_result) override
        {
            Node * node = anyToNodePtr(aggregate);
            Node * next_node = anyToNodePtr(next_result);
            if (node && next_node)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't aggregate nodes {} and {}", node->node_type, next_node->node_type);
            if (node)
                return node;
            else
                return next_node;
        }
    };
}

#endif

bool PrometheusQueryParsingUtil::tryParseQuery(std::string_view input, UInt32 time_scale, PrometheusQueryTree & res_query, String * error_message, size_t * error_pos)
{
#if USE_ANTLR4_GRAMMARS
    ErrorListener error_listener{input};
    antlr4::ANTLRInputStream input_stream{input};

    PromQLLexerBailingOutOnError promql_lexer{&input_stream};
    promql_lexer.removeErrorListeners();
    promql_lexer.addErrorListener(&error_listener);

    antlr4::CommonTokenStream token_stream{&promql_lexer};

    PromQLParserCheckingStackSize promql_parser{&token_stream};
    promql_parser.removeErrorListeners();
    promql_parser.addErrorListener(&error_listener);

    antlr4_grammars::PromQLParser::ExpressionContext * expression = nullptr;
    if (!error_listener.hasError())
    {
        try
        {
            expression = promql_parser.expression();
        }
        catch (const antlr4::ParseCancellationException &)
        {
            /// The parser stopped at a syntax error, which `error_listener` has already recorded.
            chassert(error_listener.hasError());
            if (error_message)
                *error_message = error_listener.getErrorMessage();
            if (error_pos)
                *error_pos = error_listener.getErrorPos();
            return false;
        }
    }

    if (!expression)
        error_listener.setError("Couldn't get an expression after parsing promql query", 0);

    CodePointByteOffsets code_point_byte_offsets = computeCodePointByteOffsets(input);
    PrometheusQueryTreeBuilder builder{input, time_scale, code_point_byte_offsets, error_listener};
    PrometheusQueryTreeBuilder builder{input, time_scale, error_listener};
    VectorWithMemoryTracking<std::unique_ptr<Node>> parsed_nodes;
    Node * parsed_root = nullptr;
    if (expression && !error_listener.hasError())
    {
        parsed_root = builder.makeNode(expression);
        parsed_nodes = builder.extractNodes();
    }

    if (error_listener.hasError())
    {
        if (error_message)
            *error_message = error_listener.getErrorMessage();
        if (error_pos)
            *error_pos = error_listener.getErrorPos();
        return false;
    }

    if (!parsed_root)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parsing promql query '{}' failed without setting any error message", input);

    res_query = PrometheusQueryTree{std::move(parsed_nodes), parsed_root, time_scale};
    return true;
#else
    UNUSED(input, time_scale, res_query, error_message, error_pos);
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "ANTLR4 support is disabled");
#endif

}

}
