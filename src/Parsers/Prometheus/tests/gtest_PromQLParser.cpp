#include <gtest/gtest.h>

#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>

#include <fmt/format.h>

#include <array>
#include <tuple>
#include <utility>

#include "config.h"

using namespace DB;

TEST(PromQLParser, TimeSeriesNumberFormatsRemainDecimal)
{
    EXPECT_EQ(parseTimeSeriesTimestamp(String{"0755"}, 3).value, 755000);
    EXPECT_EQ(parseTimeSeriesDuration(String{"0755"}, 3).value, 755000);
}

#if USE_ANTLR4_GRAMMARS
namespace
{
    String parse(std::string_view input)
    {
        PrometheusQueryTree query_tree{input};
        return "\n" + query_tree.toString() + "\n" + query_tree.dumpTree();
    }

    /// Parses a query consisting of a single string literal and returns its unescaped value.
    String parseStringLiteral(std::string_view input)
    {
        PrometheusQueryTree query_tree{input};
        return typeid_cast<const PrometheusQueryTree::StringLiteral &>(*query_tree.getRoot()).string;
    }

    void expectRoundTrip(std::string_view input, std::string_view expected)
    {
        PrometheusQueryTree query_tree{input};
        const auto serialized = query_tree.toString();
        EXPECT_EQ(serialized, expected) << input;

        PrometheusQueryTree reparsed;
        String error_message;
        size_t error_pos = 0;
        ASSERT_TRUE(reparsed.tryParse(serialized, 3, &error_message, &error_pos))
            << input << ": " << error_message << " at position " << error_pos;
        EXPECT_EQ(reparsed.getResultType(), query_tree.getResultType()) << input;
        EXPECT_EQ(reparsed.dumpTree(), query_tree.dumpTree()) << input;
    }
}


TEST(PromQLParser, QuotedSelectorIdentifiers)
{
    EXPECT_EQ(parse(R"({"http.server.request.duration"})"), R"(
{"http.server.request.duration"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'http.server.request.duration'
)");

    EXPECT_EQ(parse(R"({"rpc.server.duration", "service.name"="api"})"), R"(
{"rpc.server.duration","service.name"="api"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'rpc.server.duration'
        service.name EQ 'api'
)");

    EXPECT_EQ(parse(R"(up{"service.name"=~"api.*"})"), R"(
up{"service.name"=~"api.*"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'up'
        service.name RE 'api.*'
)");

    expectRoundTrip(R"({""="value"})", R"({""="value"})");
    expectRoundTrip(R"({"métric.name","服务.name"="api"})", R"({"métric.name","服务.name"="api"})");
    expectRoundTrip(R"({"NaN"})", R"({"NaN"})");
    expectRoundTrip(R"({"Inf"})", R"({"Inf"})");
    expectRoundTrip(R"(up{"NaN"="x"})", R"(up{"NaN"="x"})");
    expectRoundTrip(R"(up{"Inf"="x"})", R"(up{"Inf"="x"})");
}


TEST(PromQLParser, ReservedKeywordMetricNames)
{
    /// A bare keyword in the position of an operand is a binary operator or a modifier,
    /// so such metric names must stay quoted, otherwise the serialized query doesn't parse back.
    for (const auto * const keyword :
         {"and", "or", "unless", "atan2", "by", "without", "on", "ignoring", "group_left", "group_right", "offset", "bool"})
    {
        expectRoundTrip(fmt::format(R"({{"{}"}})", keyword), fmt::format(R"({{"{}"}})", keyword));
        expectRoundTrip(fmt::format(R"(up * {{"{}"}})", keyword), fmt::format(R"(up * {{"{}"}})", keyword));
    }

    /// As in Prometheus, only these keywords can also be written as a bare metric name.
    for (const auto * const keyword : {"and", "or", "unless", "by", "without", "offset"})
        expectRoundTrip(fmt::format(R"({}{{job="x"}})", keyword), fmt::format(R"({{"{}",job="x"}})", keyword));
}


TEST(PromQLParser, InvalidQuotedSelectorIdentifiers)
{
    for (const auto * const query : {R"({""})", R"({"\xff"})"})
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_FALSE(error_message.empty()) << query;
    }
}


TEST(PromQLParser, EmptyMetricNameMatcher)
{
    for (const auto * const query : {R"({__name__="",a="x"})", R"({"__name__"="",a="x"})"})
        expectRoundTrip(query, R"({__name__="",a="x"})");
}


TEST(PromQLParser, MultipleMetricNameMatchers)
{
    expectRoundTrip(R"({"bar",__name__="baz"})", R"({"bar","baz"})");
    expectRoundTrip(R"({"bar",__name__=~"ba.*"})", R"({"bar",__name__=~"ba.*"})");
    expectRoundTrip(R"({"foo","bar"})", R"({"foo","bar"})");
    expectRoundTrip(R"({__name__="foo",__name__="bar"})", R"({"foo","bar"})");
}


TEST(PromQLParser, DuplicateMetricName)
{
    for (const auto * const query : {R"(up{"other.metric"})", R"(up{"up"})", R"(up{"__name__"="other"})"})
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_NE(error_message.find("metric name must not be set twice"), String::npos) << query;
    }
}


TEST(PromQLParser, SelectorRequiresNonEmptyMatcher)
{
    for (const auto * const query : {
             R"({__name__=~".*"})",
             R"({job=~".*"})",
             R"({job!="demo"})",
             R"({job=""})",
             R"({job!~".+"})",
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_message, "vector selector must contain at least one non-empty matcher") << query;
    }

    for (const auto * const query : {
             R"({job!=""})",
             R"({job!~".*"})",
             R"({__name__=~".+"})",
             R"({__name__=~".+", job=~".*"})",
             R"(up{job=~".*"})",
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_TRUE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query << ": " << error_message;
    }

    /// Regex syntax is validated even when another matcher already makes the selector non-empty.
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(query_tree.tryParse(R"({__name__=~".+", job=~"(.*"})", 3, &error_message, &error_pos));
        EXPECT_NE(error_message.find("invalid regular expression in label matcher"), String::npos);
    }
}

TEST(PromQLParser, RejectedSelectorWithOffset)
{
    /// A selector followed by `offset` or `@` is parsed by its own visitor, which must report the error of the selector as a parse error.
    constexpr std::array<std::tuple<const char *, const char *, size_t>, 5> queries = {{
        {R"({job=~".*"} offset 5m)", "vector selector must contain at least one non-empty matcher", 0},
        {R"({job=~".*"} @ 100)", "vector selector must contain at least one non-empty matcher", 0},
        {R"(rate({job!="a"}[5m] offset 1m))", "vector selector must contain at least one non-empty matcher", 5},
        {R"(up{job=~"("} offset 5m)", "invalid regular expression in label matcher", 3},
        {R"(up{__name__="x"} offset 5m)", "metric name must not be set twice", 3},
    }};

    for (const auto & [query, expected_error, expected_error_pos] : queries)
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_pos, expected_error_pos) << query << ": " << error_message;
        EXPECT_NE(error_message.find(expected_error), String::npos) << query << ": " << error_message;
    }

    /// `tryParse` sets `error_message` and `error_pos` only on failure, so only the result is checked here.
    PrometheusQueryTree valid_query_tree;
    String error_message;
    size_t error_pos = 0;
    EXPECT_TRUE(valid_query_tree.tryParse(R"(up{job=~".*"} offset 5m)", 3, &error_message, &error_pos)) << error_message;
}


TEST(PromQLParser, CaseInsensitiveAggregationOperators)
{
    EXPECT_EQ(parse("SuM(up)"), R"(
sum(up)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        InstantSelector:
            __name__ EQ 'up'
)");

    EXPECT_EQ(parse("ToPk BY(job) (1, up)"), R"(
topk by (job) (1, up)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(topk)
        by job
        Scalar(1)
        InstantSelector:
            __name__ EQ 'up'
)");

    /// Aggregation operator keywords can also be metric names and must keep their original case.
    EXPECT_EQ(parse("SUM"), R"(
SUM

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'SUM'
)");
}


TEST(PromQLParser, QuotedGroupingLabels)
{
    EXPECT_EQ(parse(R"(sum by ("service.name", "k8s.namespace.name") (http_requests_total))"), R"(
sum by ("service.name", "k8s.namespace.name") (http_requests_total)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        by service.name, k8s.namespace.name
        InstantSelector:
            __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse(R"(max without ("deployment.environment") (http_request_duration_seconds))"), R"(
max without ("deployment.environment") (http_request_duration_seconds)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(max)
        without deployment.environment
        InstantSelector:
            __name__ EQ 'http_request_duration_seconds'
)");

    EXPECT_EQ(parse(R"(http_requests_total + on ("service.name", "k8s.namespace.name") group_left ("pod.name") target_info)"), R"(
http_requests_total + on("service.name", "k8s.namespace.name") group_left("pod.name") target_info

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        on service.name, k8s.namespace.name
        group_left pod.name
        InstantSelector:
            __name__ EQ 'http_requests_total'
        InstantSelector:
            __name__ EQ 'target_info'
)");

    EXPECT_EQ(parse(R"(http_requests_total / ignoring ("cluster.name") group_right ("instance.name") target_info)"), R"(
http_requests_total / ignoring("cluster.name") group_right("instance.name") target_info

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        ignoring cluster.name
        group_right instance.name
        InstantSelector:
            __name__ EQ 'http_requests_total'
        InstantSelector:
            __name__ EQ 'target_info'
)");

    EXPECT_EQ(parse(R"(sum by ('service.name', `k8s.namespace.name`) (up))"), R"(
sum by ("service.name", "k8s.namespace.name") (up)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        by service.name, k8s.namespace.name
        InstantSelector:
            __name__ EQ 'up'
)");
}


TEST(PromQLParser, QuotedGroupingLabelsRoundTrip)
{
    for (const auto *const input : {
             R"(sum by ("a\x00b") (up))",
             R"(sum by ("Inf") (up))",
             R"(sum by ("NaN") (up))",
             R"(sum by ("iNf") (up))",
             R"(sum by ("nAn") (up))",
         })
    {
        PrometheusQueryTree query_tree{input};
        EXPECT_EQ(query_tree.toString(), input);

        PrometheusQueryTree reparsed_query_tree{query_tree.toString()};
        EXPECT_EQ(reparsed_query_tree.toString(), input);
    }
}


TEST(PromQLParser, QuotedMetricNameRoundTrip)
{
    const auto *const input = R"(sum by ("service.name") ({__name__="http.server.duration"}))";
    const auto *const expected = R"(sum by ("service.name") ({"http.server.duration"}))";

    PrometheusQueryTree query_tree{input};
    EXPECT_EQ(query_tree.toString(), expected);

    PrometheusQueryTree reparsed_query_tree{query_tree.toString()};
    EXPECT_EQ(reparsed_query_tree.toString(), expected);
}


TEST(PromQLParser, InvalidQuotedGroupingLabels)
{
    for (const auto *const query : {R"(sum by ("") (up))", R"(sum by ("\xff") (up))"})
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos));
        EXPECT_FALSE(error_message.empty());
    }
}


TEST(PromQLParser, PromQLStringSerializationRoundTrip)
{
    expectRoundTrip(R"("line\n\t\r\b\f\v")", R"("line\n\t\r\b\f\v")");
    expectRoundTrip(R"("invalid \xff")", R"("invalid \xff")");
}


/// Parse queries from https://github.com/prometheus/compliance/blob/main/promql/promql-test-queries.yml
TEST(PromQLParser, ComplianceQueries)
{
    /// Scalar literals.
    EXPECT_EQ(parse("42"), R"(
42

PrometheusQueryTree(SCALAR):
    Scalar(42)
)");

    EXPECT_EQ(parse("1.234"), R"(
1.234

PrometheusQueryTree(SCALAR):
    Scalar(1.234)
)");

    EXPECT_EQ(parse(".123"), R"(
0.123

PrometheusQueryTree(SCALAR):
    Scalar(0.123)
)");

    EXPECT_EQ(parse("1.23e-3"), R"(
0.00123

PrometheusQueryTree(SCALAR):
    Scalar(0.00123)
)");

    EXPECT_EQ(parse("0x3d"), R"(
61

PrometheusQueryTree(SCALAR):
    Scalar(61)
)");

    EXPECT_EQ(parse("Inf"), R"(
Inf

PrometheusQueryTree(SCALAR):
    Scalar(inf)
)");

    EXPECT_EQ(parse("-Inf"), R"(
-Inf

PrometheusQueryTree(SCALAR):
    UnaryOperator(-)
        Scalar(inf)
)");

    EXPECT_EQ(parse("NaN"), R"(
NaN

PrometheusQueryTree(SCALAR):
    Scalar(nan)
)");

    /// Vector selectors.
    EXPECT_EQ(parse("demo_memory_usage_bytes"), R"(
demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse(R"(
        {__name__="demo_memory_usage_bytes"}
        )"), R"(
demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse(R"(
        demo_memory_usage_bytes{type="free"}
        )"), R"(
demo_memory_usage_bytes{type="free"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
        type EQ 'free'
)");

    EXPECT_EQ(parse(R"(
        demo_memory_usage_bytes{type!="free"}
        )"), R"(
demo_memory_usage_bytes{type!="free"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
        type NE 'free'
)");

    EXPECT_EQ(parse(R"(
        demo_memory_usage_bytes{instance=~"demo.promlabs.com:.*"}
        )"), R"(
demo_memory_usage_bytes{instance=~"demo.promlabs.com:.*"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
        instance RE 'demo.promlabs.com:.*'
)");

    EXPECT_EQ(parse(R"(
        demo_memory_usage_bytes{instance=~"host"}
        )"), R"(
demo_memory_usage_bytes{instance=~"host"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
        instance RE 'host'
)");

    EXPECT_EQ(parse(R"(
        demo_memory_usage_bytes{instance!~".*:10000"}
        )"), R"(
demo_memory_usage_bytes{instance!~".*:10000"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
        instance NRE '.*:10000'
)");

    EXPECT_EQ(parse(R"(
        demo_memory_usage_bytes{type="free", instance!="demo.promlabs.com:10000"}
        )"), R"(
demo_memory_usage_bytes{type="free",instance!="demo.promlabs.com:10000"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'demo_memory_usage_bytes'
        type EQ 'free'
        instance NE 'demo.promlabs.com:10000'
)");

    EXPECT_EQ(parse(R"(
        {type="free", instance!="demo.promlabs.com:10000"}
        )"), R"(
{type="free",instance!="demo.promlabs.com:10000"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        type EQ 'free'
        instance NE 'demo.promlabs.com:10000'
)");

    /// `start` and `end` are also valid metric and label names, even though they are used by the @ modifier.
    EXPECT_EQ(parse("start"), R"(
start

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'start'
)");

    EXPECT_EQ(parse("end"), R"(
end

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'end'
)");

    EXPECT_EQ(parse(R"(http_requests_total{start="x", end="y"})"), R"(
http_requests_total{start="x",end="y"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'http_requests_total'
        start EQ 'x'
        end EQ 'y'
)");

    EXPECT_EQ(parse(R"(
        {__name__=~".+"}
        )"), R"(
{__name__=~".+"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ RE '.+'
)");

    /// Aggregation operators.
    EXPECT_EQ(parse("sum(demo_memory_usage_bytes)"), R"(
sum(demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum by() (demo_memory_usage_bytes)"), R"(
sum by () (demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        by
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum by(instance) (demo_memory_usage_bytes)"), R"(
sum by (instance) (demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        by instance
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum by(instance, type) (demo_memory_usage_bytes)"), R"(
sum by (instance, type) (demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        by instance, type
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum without() (demo_memory_usage_bytes)"), R"(
sum without () (demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        without
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum without(instance) (demo_memory_usage_bytes)"), R"(
sum without (instance) (demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        without instance
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum without(instance, type) (demo_memory_usage_bytes)"), R"(
sum without (instance, type) (demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(sum)
        without instance, type
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("topk (3, demo_memory_usage_bytes)"), R"(
topk(3, demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(topk)
        Scalar(3)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("topk by(instance) (2, demo_memory_usage_bytes)"), R"(
topk by (instance) (2, demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(topk)
        by instance
        Scalar(2)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("topk without(instance) (2, demo_memory_usage_bytes)"), R"(
topk without (instance) (2, demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(topk)
        without instance
        Scalar(2)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("topk without() (2, demo_memory_usage_bytes)"), R"(
topk without () (2, demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(topk)
        without
        Scalar(2)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("quantile(0.5, demo_memory_usage_bytes)"), R"(
quantile(0.5, demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(quantile)
        Scalar(0.5)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("avg(max by(type) (demo_memory_usage_bytes))"), R"(
avg(max by (type) (demo_memory_usage_bytes))

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(avg)
        AggregationOperator(max)
            by type
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    /// Binary operators.
    EXPECT_EQ(parse("1 * 2 + 4 / 6 - 10 % 2 ^ 2"), R"(
1 * 2 + 4 / 6 - 10 % 2 ^ 2

PrometheusQueryTree(SCALAR):
    BinaryOperator(-)
        BinaryOperator(+)
            BinaryOperator(*)
                Scalar(1)
                Scalar(2)
            BinaryOperator(/)
                Scalar(4)
                Scalar(6)
        BinaryOperator(%)
            Scalar(10)
            BinaryOperator(^)
                Scalar(2)
                Scalar(2)
)");

    EXPECT_EQ(parse("demo_num_cpus + (1 == bool 2)"), R"(
demo_num_cpus + (1 == bool 2)

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
        BinaryOperator(==)
            bool
            Scalar(1)
            Scalar(2)
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes + 1.2345"), R"(
demo_memory_usage_bytes + 1.2345

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        Scalar(1.2345)
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes == bool 1.2345"), R"(
demo_memory_usage_bytes == bool 1.2345

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(==)
        bool
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        Scalar(1.2345)
)");

    EXPECT_EQ(parse("1.2345 == bool demo_memory_usage_bytes"), R"(
1.2345 == bool demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(==)
        bool
        Scalar(1.2345)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("0.12345 + demo_memory_usage_bytes"), R"(
0.12345 + demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        Scalar(0.12345)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("(1 * 2 + 4 / 6 - (10%7)^2) + demo_memory_usage_bytes"), R"(
1 * 2 + 4 / 6 - (10 % 7) ^ 2 + demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        BinaryOperator(-)
            BinaryOperator(+)
                BinaryOperator(*)
                    Scalar(1)
                    Scalar(2)
                BinaryOperator(/)
                    Scalar(4)
                    Scalar(6)
            BinaryOperator(^)
                BinaryOperator(%)
                    Scalar(10)
                    Scalar(7)
                Scalar(2)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes + (1 * 2 + 4 / 6 - 10)"), R"(
demo_memory_usage_bytes + (1 * 2 + 4 / 6 - 10)

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        BinaryOperator(-)
            BinaryOperator(+)
                BinaryOperator(*)
                    Scalar(1)
                    Scalar(2)
                BinaryOperator(/)
                    Scalar(4)
                    Scalar(6)
            Scalar(10)
)");

    EXPECT_EQ(parse("timestamp(demo_memory_usage_bytes * 1)"), R"(
timestamp(demo_memory_usage_bytes * 1)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(timestamp):
        BinaryOperator(*)
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
            Scalar(1)
)");

    EXPECT_EQ(parse("timestamp(-demo_memory_usage_bytes)"), R"(
timestamp(-demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(timestamp):
        UnaryOperator(-)
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes + on(instance, job, type) demo_memory_usage_bytes"), R"(
demo_memory_usage_bytes + on(instance, job, type) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        on instance, job, type
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum by(instance, type) (demo_memory_usage_bytes) + on(instance, type) group_left(job) demo_memory_usage_bytes"), R"(
sum by (instance, type) (demo_memory_usage_bytes) + on(instance, type) group_left(job) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        on instance, type
        group_left job
        AggregationOperator(sum)
            by instance, type
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes == bool on(instance, job, type) demo_memory_usage_bytes"), R"(
demo_memory_usage_bytes == bool on(instance, job, type) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(==)
        bool
        on instance, job, type
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes / on(instance, job, type, __name__) demo_memory_usage_bytes"), R"(
demo_memory_usage_bytes / on(instance, job, type, __name__) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        on instance, job, type, __name__
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum without(job) (demo_memory_usage_bytes) / on(instance, type) demo_memory_usage_bytes"), R"(
sum without (job) (demo_memory_usage_bytes) / on(instance, type) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        on instance, type
        AggregationOperator(sum)
            without job
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum without(job) (demo_memory_usage_bytes) / on(instance, type) group_left demo_memory_usage_bytes"), R"(
sum without (job) (demo_memory_usage_bytes) / on(instance, type) group_left() demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        on instance, type
        group_left
        AggregationOperator(sum)
            without job
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("sum without(job) (demo_memory_usage_bytes) / on(instance, type) group_left(job) demo_memory_usage_bytes"), R"(
sum without (job) (demo_memory_usage_bytes) / on(instance, type) group_left(job) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        on instance, type
        group_left job
        AggregationOperator(sum)
            without job
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes / on(instance, job) group_left demo_num_cpus"), R"(
demo_memory_usage_bytes / on(instance, job) group_left() demo_num_cpus

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        on instance, job
        group_left
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes / on(instance, type, job, non_existent) demo_memory_usage_bytes"), R"(
demo_memory_usage_bytes / on(instance, type, job, non_existent) demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(/)
        on instance, type, job, non_existent
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    /// NaN/Inf/-Inf support.
    EXPECT_EQ(parse("demo_num_cpus * Inf"), R"(
demo_num_cpus * Inf

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(*)
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
        Scalar(inf)
)");

    EXPECT_EQ(parse("demo_num_cpus * -Inf"), R"(
demo_num_cpus * (-Inf)

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(*)
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
        UnaryOperator(-)
            Scalar(inf)
)");

    EXPECT_EQ(parse("demo_num_cpus * NaN"), R"(
demo_num_cpus * NaN

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(*)
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
        Scalar(nan)
)");

    /// Unary expressions.
    EXPECT_EQ(parse("demo_memory_usage_bytes + -(1)"), R"(
demo_memory_usage_bytes + -1

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        UnaryOperator(-)
            Scalar(1)
)");

    EXPECT_EQ(parse("-demo_memory_usage_bytes"), R"(
-demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    UnaryOperator(-)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    /// Check precedence.
    EXPECT_EQ(parse("-1 ^ 2"), R"(
-1 ^ 2

PrometheusQueryTree(SCALAR):
    UnaryOperator(-)
        BinaryOperator(^)
            Scalar(1)
            Scalar(2)
)");

    /// Binops involving non-const scalars.
    EXPECT_EQ(parse("1 + time()"), R"(
1 + time()

PrometheusQueryTree(SCALAR):
    BinaryOperator(+)
        Scalar(1)
        Function(time)
)");

    EXPECT_EQ(parse("time() + 1"), R"(
time() + 1

PrometheusQueryTree(SCALAR):
    BinaryOperator(+)
        Function(time)
        Scalar(1)
)");

    EXPECT_EQ(parse("time() == bool 1"), R"(
time() == bool 1

PrometheusQueryTree(SCALAR):
    BinaryOperator(==)
        bool
        Function(time)
        Scalar(1)
)");

    EXPECT_EQ(parse("1 == bool time()"), R"(
1 == bool time()

PrometheusQueryTree(SCALAR):
    BinaryOperator(==)
        bool
        Scalar(1)
        Function(time)
)");

    EXPECT_EQ(parse("time() + demo_memory_usage_bytes"), R"(
time() + demo_memory_usage_bytes

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        Function(time)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("demo_memory_usage_bytes + time()"), R"(
demo_memory_usage_bytes + time()

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(+)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        Function(time)
)");

    /// Functions.
    EXPECT_EQ(parse("avg_over_time(demo_memory_usage_bytes[20m])"), R"(
avg_over_time(demo_memory_usage_bytes[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(avg_over_time):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("present_over_time(demo_memory_usage_bytes[20m])"), R"(
present_over_time(demo_memory_usage_bytes[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(present_over_time):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("absent_over_time(demo_memory_usage_bytes[20m])"), R"(
absent_over_time(demo_memory_usage_bytes[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(absent_over_time):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("quantile_over_time(0.5, demo_memory_usage_bytes[20m])"), R"(
quantile_over_time(0.5, demo_memory_usage_bytes[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(quantile_over_time):
        Scalar(0.5)
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("timestamp(demo_num_cpus)"), R"(
timestamp(demo_num_cpus)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(timestamp):
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
)");

    EXPECT_EQ(parse("timestamp(timestamp(demo_num_cpus))"), R"(
timestamp(timestamp(demo_num_cpus))

PrometheusQueryTree(INSTANT_VECTOR):
    Function(timestamp):
        Function(timestamp):
            InstantSelector:
                __name__ EQ 'demo_num_cpus'
)");

    EXPECT_EQ(parse("abs(demo_memory_usage_bytes)"), R"(
abs(demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(abs):
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("abs(-demo_memory_usage_bytes)"), R"(
abs(-demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(abs):
        UnaryOperator(-)
            InstantSelector:
                __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse("rate(demo_cpu_usage_seconds_total[20m])"), R"(
rate(demo_cpu_usage_seconds_total[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(rate):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_cpu_usage_seconds_total'
)");

    EXPECT_EQ(parse("deriv(demo_disk_usage_bytes[20m])"), R"(
deriv(demo_disk_usage_bytes[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(deriv):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_disk_usage_bytes'
)");

    EXPECT_EQ(parse("predict_linear(demo_disk_usage_bytes[20m], 600)"), R"(
predict_linear(demo_disk_usage_bytes[20m], 600)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(predict_linear):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_disk_usage_bytes'
        Scalar(600)
)");

    EXPECT_EQ(parse("time()"), R"(
time()

PrometheusQueryTree(SCALAR):
    Function(time)
)");

    EXPECT_EQ(parse(R"s(
        label_replace(demo_num_cpus, "job", "destination-value-$1", "instance", "demo.promlabs.com:(.*)")
    )s"), R"s(
label_replace(demo_num_cpus, "job", "destination-value-$1", "instance", "demo.promlabs.com:(.*)")

PrometheusQueryTree(INSTANT_VECTOR):
    Function(label_replace):
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
        StringLiteral('job')
        StringLiteral('destination-value-$1')
        StringLiteral('instance')
        StringLiteral('demo.promlabs.com:(.*)')
)s");

    EXPECT_EQ(parse(R"s(
        label_join(demo_num_cpus, "new_label", "-", "instance", "job")
    )s"), R"(
label_join(demo_num_cpus, "new_label", "-", "instance", "job")

PrometheusQueryTree(INSTANT_VECTOR):
    Function(label_join):
        InstantSelector:
            __name__ EQ 'demo_num_cpus'
        StringLiteral('new_label')
        StringLiteral('-')
        StringLiteral('instance')
        StringLiteral('job')
)");

    EXPECT_EQ(parse("day_of_week(demo_batch_last_success_timestamp_seconds)"), R"(
day_of_week(demo_batch_last_success_timestamp_seconds)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(day_of_week):
        InstantSelector:
            __name__ EQ 'demo_batch_last_success_timestamp_seconds'
)");

    EXPECT_EQ(parse("irate(demo_cpu_usage_seconds_total[20m])"), R"(
irate(demo_cpu_usage_seconds_total[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(irate):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_cpu_usage_seconds_total'
)");

    EXPECT_EQ(parse("clamp_max(demo_memory_usage_bytes, 2)"), R"(
clamp_max(demo_memory_usage_bytes, 2)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(clamp_max):
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        Scalar(2)
)");

    EXPECT_EQ(parse("clamp(demo_memory_usage_bytes, 0, 1)"), R"(
clamp(demo_memory_usage_bytes, 0, 1)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(clamp):
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        Scalar(0)
        Scalar(1)
)");

    EXPECT_EQ(parse("clamp(demo_memory_usage_bytes, 0, 1000000000000)"), R"(
clamp(demo_memory_usage_bytes, 0, 1000000000000)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(clamp):
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
        Scalar(0)
        Scalar(1000000000000)
)");

    EXPECT_EQ(parse("resets(demo_cpu_usage_seconds_total[20m])"), R"(
resets(demo_cpu_usage_seconds_total[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(resets):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_cpu_usage_seconds_total'
)");

    EXPECT_EQ(parse("changes(demo_batch_last_success_timestamp_seconds[20m])"), R"(
changes(demo_batch_last_success_timestamp_seconds[20m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(changes):
        RangeSelector:
            range: 1200
            InstantSelector:
                __name__ EQ 'demo_batch_last_success_timestamp_seconds'
)");

    EXPECT_EQ(parse("vector(1.23)"), R"(
vector(1.23)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(vector):
        Scalar(1.23)
)");

    EXPECT_EQ(parse("vector(time())"), R"(
vector(time())

PrometheusQueryTree(INSTANT_VECTOR):
    Function(vector):
        Function(time)
)");

    EXPECT_EQ(parse("histogram_quantile(0.5, rate(demo_api_request_duration_seconds_bucket[1m]))"), R"(
histogram_quantile(0.5, rate(demo_api_request_duration_seconds_bucket[1m]))

PrometheusQueryTree(INSTANT_VECTOR):
    Function(histogram_quantile):
        Scalar(0.5)
        Function(rate):
            RangeSelector:
                range: 60
                InstantSelector:
                    __name__ EQ 'demo_api_request_duration_seconds_bucket'
)");

    EXPECT_EQ(parse("histogram_quantile(0.9, demo_memory_usage_bytes)"), R"(
histogram_quantile(0.9, demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(histogram_quantile):
        Scalar(0.9)
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    EXPECT_EQ(parse(R"(
        histogram_quantile(0.9, {__name__=~"demo_api_request_duration_seconds_.+"})
    )"), R"(
histogram_quantile(0.9, {__name__=~"demo_api_request_duration_seconds_.+"})

PrometheusQueryTree(INSTANT_VECTOR):
    Function(histogram_quantile):
        Scalar(0.9)
        InstantSelector:
            __name__ RE 'demo_api_request_duration_seconds_.+'
)");

    EXPECT_EQ(parse(R"(
        count_values("value", demo_api_request_duration_seconds_bucket)
    )"), R"(
count_values("value", demo_api_request_duration_seconds_bucket)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(count_values)
        StringLiteral('value')
        InstantSelector:
            __name__ EQ 'demo_api_request_duration_seconds_bucket'
)");

    EXPECT_EQ(parse("absent(demo_memory_usage_bytes)"), R"(
absent(demo_memory_usage_bytes)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(absent):
        InstantSelector:
            __name__ EQ 'demo_memory_usage_bytes'
)");

    /// Subqueries.
    EXPECT_EQ(parse("max_over_time((time() - max(demo_batch_last_success_timestamp_seconds) < 1000)[5m:10s] offset 5m)"), R"(
max_over_time((time() - max(demo_batch_last_success_timestamp_seconds) < 1000)[5m:10s] offset 5m)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(max_over_time):
        Offset:
            offset: 300
            Subquery:
                range: 300
                step: 10
                BinaryOperator(<)
                    BinaryOperator(-)
                        Function(time)
                        AggregationOperator(max)
                            InstantSelector:
                                __name__ EQ 'demo_batch_last_success_timestamp_seconds'
                    Scalar(1000)
)");

    EXPECT_EQ(parse("avg_over_time(rate(demo_cpu_usage_seconds_total[1m])[2m:10s])"), R"(
avg_over_time(rate(demo_cpu_usage_seconds_total[1m])[2m:10s])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(avg_over_time):
        Subquery:
            range: 120
            step: 10
            Function(rate):
                RangeSelector:
                    range: 60
                    InstantSelector:
                        __name__ EQ 'demo_cpu_usage_seconds_total'
)");

}


TEST(PromQLParser, OctalLiterals)
{
    EXPECT_EQ(parse("0755"), R"(
493

PrometheusQueryTree(SCALAR):
    Scalar(493)
)");

    EXPECT_EQ(parse("-0755"), R"(
-493

PrometheusQueryTree(SCALAR):
    UnaryOperator(-)
        Scalar(493)
)");

    EXPECT_EQ(parse("0_755"), R"(
493

PrometheusQueryTree(SCALAR):
    Scalar(493)
)");

    EXPECT_EQ(parse("08"), R"(
8

PrometheusQueryTree(SCALAR):
    Scalar(8)
)");

    EXPECT_EQ(parse("0759"), R"(
759

PrometheusQueryTree(SCALAR):
    Scalar(759)
)");

    EXPECT_EQ(parse("0755.0"), R"(
755

PrometheusQueryTree(SCALAR):
    Scalar(755)
)");

    EXPECT_EQ(parse("0755e1"), R"(
7550

PrometheusQueryTree(SCALAR):
    Scalar(7550)
)");
}


TEST(PromQLParser, OctalTimestamp)
{
    EXPECT_EQ(parse("up @ 0755"), R"(
up @ 493

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        at: 493
        InstantSelector:
            __name__ EQ 'up'
)");
}


TEST(PromQLParser, OctalTimestampOverflow)
{
    PrometheusQueryTree query_tree;
    String error_message;
    size_t error_pos = String::npos;

    EXPECT_FALSE(query_tree.tryParse(
        "up @ 0777777777777777777777",
        3,
        &error_message,
        &error_pos));

    EXPECT_EQ(error_pos, 5);
    EXPECT_NE(error_message.find("Overflow"), String::npos);
}


TEST(PromQLParser, OctalRangesAndOffsets)
{
    EXPECT_EQ(parse("up[0755]"), R"(
up[8m13s]

PrometheusQueryTree(RANGE_VECTOR):
    RangeSelector:
        range: 493
        InstantSelector:
            __name__ EQ 'up'
)");

    EXPECT_EQ(parse("up[0755:010]"), R"(
up[8m13s:8s]

PrometheusQueryTree(RANGE_VECTOR):
    Subquery:
        range: 493
        step: 8
        InstantSelector:
            __name__ EQ 'up'
)");

    EXPECT_EQ(parse("up offset 0755"), R"(
up offset 8m13s

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        offset: 493
        InstantSelector:
            __name__ EQ 'up'
)");

    EXPECT_EQ(parse("up offset -0755"), R"(
up offset -8m13s

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        offset: -493
        InstantSelector:
            __name__ EQ 'up'
)");
}


TEST(PromQLParser, OtherQueries)
{
    EXPECT_EQ(parse("0.74"), R"(
0.74

PrometheusQueryTree(SCALAR):
    Scalar(0.74)
)");

    EXPECT_EQ(parse("2e-5"), R"(
0.00002

PrometheusQueryTree(SCALAR):
    Scalar(0.00002)
)");

    EXPECT_EQ(parse("1.5E4"), R"(
15000

PrometheusQueryTree(SCALAR):
    Scalar(15000)
)");

    EXPECT_EQ(parse("0xABcd"), R"(
43981

PrometheusQueryTree(SCALAR):
    Scalar(43981)
)");

    EXPECT_EQ(parse("3h20m10s5ms"), R"(
3h20m10s5ms

PrometheusQueryTree(SCALAR):
    Scalar(12010.005)
)");

    EXPECT_EQ(parse("-1"), R"(
-1

PrometheusQueryTree(SCALAR):
    UnaryOperator(-)
        Scalar(1)
)");

    EXPECT_EQ(parse("Inf+inf+iNf"), R"(
Inf + Inf + Inf

PrometheusQueryTree(SCALAR):
    BinaryOperator(+)
        BinaryOperator(+)
            Scalar(inf)
            Scalar(inf)
        Scalar(inf)
)");

    EXPECT_EQ(parse("NaN+nan+nAn"), R"(
NaN + NaN + NaN

PrometheusQueryTree(SCALAR):
    BinaryOperator(+)
        BinaryOperator(+)
            Scalar(nan)
            Scalar(nan)
        Scalar(nan)
)");

    EXPECT_EQ(parse("0x_1_2_3 * 0X_A_B"), R"(
291 * 171

PrometheusQueryTree(SCALAR):
    BinaryOperator(*)
        Scalar(291)
        Scalar(171)
)");

    EXPECT_EQ(parse(R"(
        http_requests_total{job="prometheus",group="canary"}
    )"), R"(
http_requests_total{job="prometheus",group="canary"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'http_requests_total'
        job EQ 'prometheus'
        group EQ 'canary'
)");

    EXPECT_EQ(parse(R"(
        http_requests_total{environment=~"staging|testing|development",method!="GET"}
    )"), R"(
http_requests_total{environment=~"staging|testing|development",method!="GET"}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'http_requests_total'
        environment RE 'staging|testing|development'
        method NE 'GET'
)");

    EXPECT_EQ(parse(R"(
        http_requests_total{job="prometheus"}[5m]
    )"), R"(
http_requests_total{job="prometheus"}[5m]

PrometheusQueryTree(RANGE_VECTOR):
    RangeSelector:
        range: 300
        InstantSelector:
            __name__ EQ 'http_requests_total'
            job EQ 'prometheus'
)");

    EXPECT_EQ(parse("http_requests_total offset 5m @ 1609746000"), R"(
http_requests_total @ 1609746000 offset 5m

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        at: 1609746000
        offset: 300
        InstantSelector:
            __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse("http_requests_total @ start()"), R"(
http_requests_total @ start()

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        at: start()
        InstantSelector:
            __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse("http_requests_total @ end() offset 5m"), R"(
http_requests_total @ end() offset 5m

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        at: end()
        offset: 300
        InstantSelector:
            __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse("http_requests_total offset 5m @ start()"), R"(
http_requests_total @ start() offset 5m

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        at: start()
        offset: 300
        InstantSelector:
            __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse(R"PROMQL(
        http_requests_total{job="@ start()", instance=~"@ end\\(\\)"} @ end()
        )PROMQL"), R"PROMQL(
http_requests_total{job="@ start()",instance=~"@ end\\(\\)"} @ end()

PrometheusQueryTree(INSTANT_VECTOR):
    Offset:
        at: end()
        InstantSelector:
            __name__ EQ 'http_requests_total'
            job EQ '@ start()'
            instance RE '@ end\\(\\)'
)PROMQL");

    EXPECT_EQ(parse("http_requests_total[5m:1m] @ start()"), R"(
http_requests_total[5m:1m] @ start()

PrometheusQueryTree(RANGE_VECTOR):
    Offset:
        at: start()
        Subquery:
            range: 300
            step: 60
            InstantSelector:
                __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse("http_requests_total[5m:1m] offset -10s"), R"(
http_requests_total[5m:1m] offset -10s

PrometheusQueryTree(RANGE_VECTOR):
    Offset:
        offset: -10
        Subquery:
            range: 300
            step: 60
            InstantSelector:
                __name__ EQ 'http_requests_total'
)");

    EXPECT_EQ(parse("(2 ^ vector(3))[5m:1m]"), R"(
(2 ^ vector(3))[5m:1m]

PrometheusQueryTree(RANGE_VECTOR):
    Subquery:
        range: 300
        step: 60
        BinaryOperator(^)
            Scalar(2)
            Function(vector):
                Scalar(3)
)");

    /// Subquery has higher precedence than power '^'
    EXPECT_EQ(parse("2 ^ vector(3)[5m:1m]"), R"(
2 ^ vector(3)[5m:1m]

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(^)
        Scalar(2)
        Subquery:
            range: 300
            step: 60
            Function(vector):
                Scalar(3)
)");

}


TEST(PromQLParser, TrailingCommasInGroupingLabelLists)
{
    for (const auto * const query : {
             "sum by (job,) (up)",
             "sum by (job, instance,) (up)",
             "sum without (instance,) (up)",
             "up + on(job,) up",
             "up + ignoring(instance,) up",
             "up + on(job,) group_left(instance,) up",
             "up + on(job,) group_right(instance,) up",
         })
    {
        EXPECT_NO_THROW(PrometheusQueryTree{query}) << query;
    }

    for (const auto * const query : {
             "sum by (,) (up)",
             "sum by (job,,) (up)",
         })
    {
        EXPECT_ANY_THROW(PrometheusQueryTree{query}) << query;
    }
}


TEST(PromQLParser, ParenthesisAfterGroupModifier)
{
    /// As in Prometheus, `(` after `group_left` or `group_right` always starts the label list,
    /// so `(b)` is not the right operand here, and the operand is missing at the end of the query.
    for (const std::string_view query : {"a * on(x) group_left (b)", "a * on(x) group_right (b)"})
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_pos, query.size()) << query << ": " << error_message;
    }
}


TEST(PromQLParser, CommentAfterGroupModifier)
{
    for (const std::string_view modifier : {"group_left", "group_right"})
    {
        /// The lexer makes one token of the modifier and the `(` of its label list, a comment between them included.
        expectRoundTrip(fmt::format("a * on(x) {} # comment\n (b) c", modifier), fmt::format("a * on(x) {}(b) c", modifier));

        /// `(` inside a comment is not the `(` of the label list, whether the list follows the comment or not.
        expectRoundTrip(fmt::format("a * on(x) {} # (c)\n (b) c", modifier), fmt::format("a * on(x) {}(b) c", modifier));
        expectRoundTrip(fmt::format("a * on(x) {} # (b)\n c", modifier), fmt::format("a * on(x) {}() c", modifier));

        /// The comment runs to the end of the query, so the right operand is missing there.
        const auto query = fmt::format("a * on(x) {} # (b) c", modifier);
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_pos, query.size()) << query << ": " << error_message;
    }
}


TEST(PromQLParser, EmptyGroupLabelListRoundTrip)
{
    for (const std::string_view modifier : {"group_left", "group_right"})
    {
        expectRoundTrip(fmt::format("a * on(x) {} b", modifier), fmt::format("a * on(x) {}() b", modifier));
        expectRoundTrip(fmt::format("a * on(x) {} -b", modifier), fmt::format("a * on(x) {}() (-b)", modifier));
        for (const std::string_view operand : {"b", "(b + c)", "(b * c)"})
        {
            const auto query = fmt::format("a * on(x) {}() {}", modifier, operand);
            expectRoundTrip(query, query);
        }
    }
}


TEST(PromQLParser, DurationUnitOrder)
{
    for (const auto & [query, expected_error_pos] : std::initializer_list<std::pair<std::string_view, size_t>>{
             {"up[1m1d]", 6},
             {"up[1h2h]", 6},
             {"up offset 1ms1s", 14},
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_pos, expected_error_pos) << query;
    }

    EXPECT_NO_THROW(PrometheusQueryTree{"up[1y2w3d4h5m6s7ms]"});
    EXPECT_NO_THROW(PrometheusQueryTree{"up[1d2h5ms]"});
}


TEST(PromQLParser, LineComments)
{
    /// A line comment is terminated either by an end of line or by the end of the query.
    for (const auto * const query : {
             "up # comment",
             "up # comment\n",
             "up # comment\r",
             "up # comment\r\n",
             "up #!comment",
             "up #comment",
             "up #",
         })
        EXPECT_NO_THROW(PrometheusQueryTree{query}) << query;

    PrometheusQueryTree query_tree;
    String error_message;
    size_t error_pos = String::npos;

    EXPECT_FALSE(query_tree.tryParse("# comment", 3, &error_message, &error_pos));
    EXPECT_EQ(error_pos, 9);
}


TEST(PromQLParser, ErrorPosition)
{
    for (const auto & [query, expected_error_pos] : std::initializer_list<std::pair<std::string_view, size_t>>{
             {"$metric", 0},
             {"up\n$down", 3},
             {R"("é"$)", 4},
             {R"("é" "x")", 5},
             {R"(label_join(up, "dst", "é", "src", "\q"))", 36},
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos));
        EXPECT_EQ(error_pos, expected_error_pos);
    }
}


TEST(PromQLParser, InvalidStringQuoteEscapes)
{
    for (const auto & [query, expected_error_pos] : std::initializer_list<std::pair<std::string_view, size_t>>{
             {R"(up{label="a\'b"})", 11},
             {R"(up{label='a\"b'})", 11},
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos));
        EXPECT_EQ(error_pos, expected_error_pos) << query;
        EXPECT_NE(error_message.find("Invalid escape sequence"), String::npos) << query;
    }
}


TEST(PromQLParser, RejectLiteralLFInQuotedStrings)
{
    /// The error for a quoted string containing a line feed is reported at its opening quote, even if
    /// the string also has an invalid escape sequence or is followed by a syntax error.
    for (const auto & [query, expected_error_pos] : std::initializer_list<std::pair<std::string_view, size_t>>{
             {R"("hello
world")", 0},
             {R"('hello
world')", 0},
             {R"("hello\
world")", 0},
             {R"("hello\\
world")", 0},
             {R"("hello\x
world")", 0},
             {"\"hello\r\nworld\"", 0},
             {R"("hello
world\q")", 0},
             {R"(up{job="hello
world"})", 7},
             {R"("hello
world" "x")", 0},
             {R"("hello
world" $)", 0},
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_NE(error_message.find("token recognition error"), String::npos) << query;
        EXPECT_EQ(error_pos, expected_error_pos) << query;
    }

    EXPECT_EQ(parseStringLiteral(R"(`hello
world`)"), "hello\nworld");
    EXPECT_EQ(parseStringLiteral(R"("hello\nworld")"), "hello\nworld");
    EXPECT_EQ(parseStringLiteral(R"('hello\nworld')"), "hello\nworld");
    EXPECT_EQ(parseStringLiteral("\"hello\rworld\""), "hello\rworld");
}

TEST(PromQLParser, RejectOverlappingOnAndGroupLabels)
{
    auto expect_rejected = [](std::string_view query, std::string_view expected_error_message)
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;
        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos));
        EXPECT_EQ(error_message, expected_error_message);
        EXPECT_EQ(error_pos, 6);
    };

    expect_rejected("foo + on(job) group_left(job) bar", R"(label "job" must not occur in ON and GROUP clause at once)");
    expect_rejected("foo + on(job) group_right(job) bar", R"(label "job" must not occur in ON and GROUP clause at once)");
    expect_rejected("foo + on(job,job,job) group_left(job,job,job) bar", R"(label "job" must not occur in ON and GROUP clause at once)");
    expect_rejected("foo + on(job,instance) group_left(instance,job) bar", R"(label "job" must not occur in ON and GROUP clause at once)");
    expect_rejected("foo + on(job,instance) group_left(zone,instance) bar", R"(label "instance" must not occur in ON and GROUP clause at once)");
    expect_rejected(R"(foo + on("job") group_left(job) bar)", R"(label "job" must not occur in ON and GROUP clause at once)");
    expect_rejected(R"(foo + on(job) group_left("job") bar)", R"(label "job" must not occur in ON and GROUP clause at once)");
    expect_rejected(R"(foo + on("a\"b") group_left("a\"b") bar)", R"(label "a\"b" must not occur in ON and GROUP clause at once)");
    expect_rejected(R"(foo + on("\v") group_left("\v") bar)", R"(label "\v" must not occur in ON and GROUP clause at once)");

    EXPECT_NO_THROW(PrometheusQueryTree{"foo + on(job) group_left(instance) bar"});
    EXPECT_NO_THROW(PrometheusQueryTree{"foo + on(a,a,a) group_left(b,b,b) bar"});
    EXPECT_NO_THROW(PrometheusQueryTree{"foo + ignoring(job) group_left(job) bar"});
}


TEST(PromQLParser, ParseStringLiterals)
{
    EXPECT_EQ(parse(R"(
        "this is a string"
        )"), R"(
"this is a string"

PrometheusQueryTree(STRING):
    StringLiteral('this is a string')
)");

    EXPECT_EQ(parse(R"(
        "\n"
        )"), R"(
"\n"

PrometheusQueryTree(STRING):
    StringLiteral('\n')
)");

    EXPECT_EQ(parse(R"(
        "these are unescaped: \n \\ ' \" ` \t"
        )"), R"(
"these are unescaped: \n \\ ' \" ` \t"

PrometheusQueryTree(STRING):
    StringLiteral('these are unescaped: \n \\ \' " ` \t')
)");

    EXPECT_EQ(parse(R"(
        'these are unescaped: \n \\ \' " ` \t'
        )"), R"(
"these are unescaped: \n \\ ' \" ` \t"

PrometheusQueryTree(STRING):
    StringLiteral('these are unescaped: \n \\ \' " ` \t')
)");

    EXPECT_EQ(parse(R"(
        `these are not unescaped: \n \\ ' " \t`
        )"), R"(
"these are not unescaped: \\n \\\\ ' \" \\t"

PrometheusQueryTree(STRING):
    StringLiteral('these are not unescaped: \\n \\\\ \' " \\t')
)");

    EXPECT_EQ(parse(R"(
        "日本語"
        )"), R"(
"日本語"

PrometheusQueryTree(STRING):
    StringLiteral('日本語')
)");

    EXPECT_EQ(parse(R"(
        "\u65e5\u672c\u8a9e" 
        )"), R"(
"日本語"

PrometheusQueryTree(STRING):
    StringLiteral('日本語')
)");

    EXPECT_EQ(parse(R"(
        "\U000065e5\U0000672c\U00008a9e" 
        )"), R"(
"日本語"

PrometheusQueryTree(STRING):
    StringLiteral('日本語')
)");

    EXPECT_EQ(parse(R"(
        "\xe6\x97\xa5\xe6\x9c\xac\xe8\xaa\x9e"
        )"), R"(
"日本語"

PrometheusQueryTree(STRING):
    StringLiteral('日本語')
)");

}


TEST(PromQLParser, RejectUnicodeSurrogateEscapes)
{
    auto expect_rejected = [](std::string_view query, size_t expected_error_pos)
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;
        EXPECT_FALSE(query_tree.tryParse(query, /* time_scale = */ 3, &error_message, &error_pos)) << query;
        EXPECT_NE(error_message.find("surrogate range 0xD800-0xDFFF"), String::npos) << query << ": " << error_message;
        EXPECT_EQ(error_pos, expected_error_pos) << query;
    };

    expect_rejected(R"("\uD800")", 1);
    expect_rejected(R"("\uDFFF")", 1);
    expect_rejected(R"("\U0000D800")", 1);
    expect_rejected(R"("\U0000DFFF")", 1);
    expect_rejected(R"("ab\uD800cd")", 3);

    /// Code points right outside the surrogate range are still accepted and encoded as UTF-8.
    EXPECT_EQ(parseStringLiteral(R"("\uD7FF")"), "\xED\x9F\xBF");
    EXPECT_EQ(parseStringLiteral(R"("\uE000")"), "\xEE\x80\x80");
    EXPECT_EQ(parseStringLiteral(R"("\U00010000")"), "\xF0\x90\x80\x80");
    EXPECT_EQ(parseStringLiteral(R"("\U0010FFFF")"), "\xF4\x8F\xBF\xBF");
}


TEST(PromQLParser, RejectSignInHexadecimalEscapes)
{
    for (const auto & [query, expected_error_pos] : std::initializer_list<std::pair<std::string_view, size_t>>{
             {R"("\x+1")", 1},
             {R"("\x-1")", 1},
             {R"("\u+041")", 1},
             {R"("\u+D800")", 1},
             {R"("\U+0000041")", 1},
             {R"("ab\x+1")", 3},
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_pos, expected_error_pos) << query;
        EXPECT_NE(error_message.find("Cannot parse a hexadecimal number"), String::npos) << query << ": " << error_message;
    }

    EXPECT_EQ(parseStringLiteral(R"("\x4a\x4B")"), "JK");
    EXPECT_EQ(parseStringLiteral(R"("A\U00000042")"), "AB");
}


TEST(PromQLParser, FunctionNames)
{
    /// Any name without ':' followed by '(' is a function name, even an unknown one.
    EXPECT_EQ(parse("foo_bar(x)"), R"(
foo_bar(x)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(foo_bar):
        InstantSelector:
            __name__ EQ 'x'
)");

    /// Whitespace and comments may separate a function name from '('.
    EXPECT_EQ(parse("foo_bar (x)"), parse("foo_bar(x)"));
    EXPECT_EQ(parse("foo_bar # comment\n (x)"), parse("foo_bar(x)"));
    EXPECT_EQ(parse("foo_bar # comment\r (x)"), parse("foo_bar(x)"));
    EXPECT_EQ(parse("rate (x[5m])"), parse("rate(x[5m])"));
    expectRoundTrip("min_of (1, 2)", "min_of(1, 2)");

    /// A function name not followed by '(' is a metric name.
    EXPECT_EQ(parse("rate"), R"(
rate

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ 'rate'
)");

    expectRoundTrip(R"(time{job="x"} + rate)", R"(time{job="x"} + rate)");

    /// `start` and `end` are function names too, except in the @ modifier.
    EXPECT_EQ(parse("vector(start())"), R"(
vector(start())

PrometheusQueryTree(INSTANT_VECTOR):
    Function(vector):
        Function(start)
)");
    expectRoundTrip("end() - start()", "end() - start()");
    expectRoundTrip("x @ end() - start ()", "x @ end() - start()");

    /// `start()`, `end()`, `range()` and `step()` return scalars, as in Prometheus.
    EXPECT_EQ(parse("start()"), R"(
start()

PrometheusQueryTree(SCALAR):
    Function(start)
)");
    for (const auto * const query : {"end()", "range()", "step()", "end() - start()"})
        EXPECT_NE(parse(query).find("PrometheusQueryTree(SCALAR)"), String::npos) << query;

    /// A name with ':' cannot be called.
    PrometheusQueryTree query_tree;
    String error_message;
    size_t error_pos = 0;
    EXPECT_FALSE(query_tree.tryParse("foo:bar(x)", 3, &error_message, &error_pos));
    EXPECT_FALSE(error_message.empty());

    /// Only `start()` and `end()` can follow '@'.
    PrometheusQueryTree at_query_tree;
    EXPECT_FALSE(at_query_tree.tryParse("x @ foo()", 3, &error_message, &error_pos));
    EXPECT_NE(error_message.find("only start() or end()"), String::npos) << error_message;
    EXPECT_EQ(error_pos, 4);

    /// Function names are case-sensitive, so `START()` calls an unknown function `START`, as in Prometheus.
    EXPECT_NE(parse("START()").find("Function(START)"), String::npos);
    EXPECT_EQ(parse("x @ START()"), parse("x @ start()"));
}


TEST(PromQLParser, LimitRatio)
{
    /// `limit_ratio` is an aggregation operator, not a function, so `by` and `without` can go on either side of its parameters.
    const String by_before = parse("limit_ratio by (job) (0.5, up)");
    EXPECT_NE(by_before.find("AggregationOperator(limit_ratio)"), String::npos) << by_before;
    EXPECT_EQ(parse("limit_ratio(0.5, up) by (job)"), by_before);
    EXPECT_EQ(parse("LIMIT_RATIO by(job) (0.5, up)"), by_before);

    const String without_after = parse("limit_ratio(0.5, up) without (job)");
    EXPECT_NE(without_after.find("AggregationOperator(limit_ratio)"), String::npos) << without_after;
    EXPECT_EQ(parse("limit_ratio without (job) (0.5, up)"), without_after);

    EXPECT_NE(parse("limit_ratio(0.5, up)").find("AggregationOperator(limit_ratio)"), String::npos);

    /// Without '(' it is a metric name, like any other aggregation operator keyword.
    EXPECT_NE(parse("limit_ratio").find("__name__ EQ 'limit_ratio'"), String::npos);
}

TEST(PromQLParser, UnimplementedCalls)
{
    EXPECT_EQ(parse("start()"), R"(
start()

PrometheusQueryTree(SCALAR):
    Function(start)
)");

    EXPECT_EQ(parse("end()"), R"(
end()

PrometheusQueryTree(SCALAR):
    Function(end)
)");

    EXPECT_EQ(parse("step()"), R"(
step()

PrometheusQueryTree(SCALAR):
    Function(step)
)");

    EXPECT_EQ(parse("range()"), R"(
range()

PrometheusQueryTree(SCALAR):
    Function(range)
)");

    EXPECT_EQ(parse(R"(sort_by_label(up, "job"))"), R"(
sort_by_label(up, "job")

PrometheusQueryTree(INSTANT_VECTOR):
    Function(sort_by_label):
        InstantSelector:
            __name__ EQ 'up'
        StringLiteral('job')
)");

    EXPECT_EQ(parse(R"(sort_by_label_desc(up, "job"))"), R"(
sort_by_label_desc(up, "job")

PrometheusQueryTree(INSTANT_VECTOR):
    Function(sort_by_label_desc):
        InstantSelector:
            __name__ EQ 'up'
        StringLiteral('job')
)");

    EXPECT_EQ(parse("double_exponential_smoothing(up[5m], 0.01, 0.1)"), R"(
double_exponential_smoothing(up[5m], 0.01, 0.1)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(double_exponential_smoothing):
        RangeSelector:
            range: 300
            InstantSelector:
                __name__ EQ 'up'
        Scalar(0.01)
        Scalar(0.1)
)");

    EXPECT_EQ(parse("integral(up[5m])"), R"(
integral(up[5m])

PrometheusQueryTree(INSTANT_VECTOR):
    Function(integral):
        RangeSelector:
            range: 300
            InstantSelector:
                __name__ EQ 'up'
)");

    EXPECT_EQ(parse("integral(up[5m], 1)"), R"(
integral(up[5m], 1)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(integral):
        RangeSelector:
            range: 300
            InstantSelector:
                __name__ EQ 'up'
        Scalar(1)
)");

    EXPECT_EQ(parse("limit_ratio(0.5, up)"), R"(
limit_ratio(0.5, up)

PrometheusQueryTree(INSTANT_VECTOR):
    AggregationOperator(limit_ratio)
        Scalar(0.5)
        InstantSelector:
            __name__ EQ 'up'
)");
}


TEST(PromQLParser, HistogramTrimOperators)
{
    /// The parser knows the trim operators, so a query with one fails later as an operator that isn't implemented,
    /// not here as a syntax error.
    EXPECT_EQ(parse("up >/ 1"), R"(
up >/ 1

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(>/)
        InstantSelector:
            __name__ EQ 'up'
        Scalar(1)
)");

    EXPECT_EQ(parse("up </ 1"), R"(
up </ 1

PrometheusQueryTree(INSTANT_VECTOR):
    BinaryOperator(</)
        InstantSelector:
            __name__ EQ 'up'
        Scalar(1)
)");

    /// Vector matching is written as for the other binary operators.
    expectRoundTrip("foo >/ on(job) bar", "foo >/ on(job) bar");
    expectRoundTrip("foo </ ignoring(job) bar", "foo </ ignoring(job) bar");

    /// The precedence is that of the comparison operators: lower than `+`, higher than `and`.
    expectRoundTrip("a + b >/ c", "a + b >/ c");
    expectRoundTrip("(a + b) >/ c", "a + b >/ c");
    expectRoundTrip("a + (b >/ c)", "a + (b >/ c)");
    expectRoundTrip("a </ b and c", "a </ b and c");
    expectRoundTrip("a </ (b and c)", "a </ (b and c)");

    /// `>` and `<` followed by another operand are still comparisons.
    expectRoundTrip("a > b / c", "a > b / c");
    expectRoundTrip("a < b / c", "a < b / c");

    /// The trim operators aren't comparisons, so they don't take the `bool` modifier.
    for (const auto & [query, expected_error_pos] : std::initializer_list<std::pair<std::string_view, size_t>>{
             {"up >/ bool 1", 6},
             {"up </ bool 1", 6},
         })
    {
        PrometheusQueryTree query_tree;
        String error_message;
        size_t error_pos = String::npos;

        EXPECT_FALSE(query_tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_EQ(error_message, "bool modifier can only be used on comparison operators") << query;
        EXPECT_EQ(error_pos, expected_error_pos) << query;
    }
}

TEST(PromQLParser, StandaloneStepRangeFunctions)
{
    for (const auto * query :
         {"step()", "range()", "range() - step()", "step\n()", "range # comment\r()", "step # comment\n()"})
    {
        PrometheusQueryTree tree{query};
        EXPECT_EQ(tree.getResultType(), PrometheusQueryTree::ResultType::SCALAR) << query;
        expectRoundTrip(query, tree.toString());
    }

    /// These names remain valid metric names when they are not called as functions.
    for (const auto * query : {"step", "range", R"(step{job="x"})", R"(range{job="x"})", R"(up{step="x",range="y"})"})
    {
        PrometheusQueryTree tree{query};
        EXPECT_EQ(tree.getResultType(), PrometheusQueryTree::ResultType::INSTANT_VECTOR) << query;
        expectRoundTrip(query, tree.toString());
    }
}


TEST(PromQLParser, InvalidStandaloneStepRangeFunctions)
{
    for (const auto * query : {"step(1)", "range(1)", "step(1, 2)", "start(1)", "end(1)"})
    {
        PrometheusQueryTree tree;
        String error_message;
        size_t error_pos = 0;
        EXPECT_FALSE(tree.tryParse(query, 3, &error_message, &error_pos)) << query;
        EXPECT_FALSE(error_message.empty()) << query;
    }

    /// Function names are case-sensitive, so these call unknown functions, which the converter rejects.
    EXPECT_NE(parse("STEP()").find("Function(STEP)"), String::npos);
    EXPECT_NE(parse("RANGE()").find("Function(RANGE)"), String::npos);
}


TEST(PromQLParser, HistogramFunctionNames)
{
    /// The parser knows these functions, so a call fails later as a function that isn't implemented,
    /// not here as a syntax error.
    for (const auto * const function_name : {"histogram_avg", "histogram_stddev", "histogram_stdvar"})
    {
        EXPECT_EQ(parse(fmt::format("{}(up)", function_name)), fmt::format(R"(
{0}(up)

PrometheusQueryTree(INSTANT_VECTOR):
    Function({0}):
        InstantSelector:
            __name__ EQ 'up'
)", function_name));
    }

    EXPECT_EQ(parse(R"(histogram_quantiles(up, "q", 0.5, 0.9))"), R"(
histogram_quantiles(up, "q", 0.5, 0.9)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(histogram_quantiles):
        InstantSelector:
            __name__ EQ 'up'
        StringLiteral('q')
        Scalar(0.5)
        Scalar(0.9)
)");

    /// `histogram_quantile` is a prefix of `histogram_quantiles`, and both stay separate functions.
    EXPECT_EQ(parse("histogram_quantile(0.5, up)"), R"(
histogram_quantile(0.5, up)

PrometheusQueryTree(INSTANT_VECTOR):
    Function(histogram_quantile):
        Scalar(0.5)
        InstantSelector:
            __name__ EQ 'up'
)");

    /// A function name without a call is still a metric name.
    for (const auto * const function_name : {"histogram_avg", "histogram_stddev", "histogram_stdvar", "histogram_quantiles"})
    {
        EXPECT_EQ(parse(function_name), fmt::format(R"(
{0}

PrometheusQueryTree(INSTANT_VECTOR):
    InstantSelector:
        __name__ EQ '{0}'
)", function_name));

        expectRoundTrip(fmt::format(R"({}{{job="x"}})", function_name), fmt::format(R"({}{{job="x"}})", function_name));
    }
}

#endif
