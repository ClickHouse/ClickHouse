#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnString.h>
#include <Interpreters/Context.h>
#include <Common/Macros.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/Settings.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace Setting
{
    extern const SettingsBool serialize_query_plan;
}

namespace
{

/** Get scalar value of sub queries from query context via IASTHash.
  */
class FunctionGetScalar final : public IFunction
{
public:
    static constexpr auto name = "__getScalar";

    explicit FunctionGetScalar(ColumnWithTypeAndName scalar_) : scalar(std::move(scalar_)) {}

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override
    {
        return false;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] bool isServerConstant() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        return scalar.type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr &, size_t input_rows_count) const override
    {
        return ColumnConst::create(scalar.column, input_rows_count);
    }

private:
    ColumnWithTypeAndName scalar;
};


class FunctionGetScalarOverloadResolver final : public IFunctionOverloadResolver, private WithContext
{
public:
    static constexpr auto name = "__getScalar";

    static FunctionOverloadResolverPtr create(ContextPtr context_)
    {
        return std::make_unique<FunctionGetScalarOverloadResolver>(context_);
    }

    explicit FunctionGetScalarOverloadResolver(ContextPtr context_) : WithContext(context_) {}

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 1; }
    bool isServerConstant() const override { return true; }

    /// Documentation-only — internal helper; the result type comes from the
    /// scalar subquery cached under the const-string name in the query
    /// context, so the DSL can't resolve it.
    String getSignatureString() const override
    {
        return "(const String) -> Any";
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() != 1 || !isString(arguments[0].type) || !arguments[0].column || !isColumnConst(*arguments[0].column))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} accepts one const string argument", getName());
        auto scalar_name = assert_cast<const ColumnConst &>(*arguments[0].column).getValue<String>();
        ContextPtr query_context = getContext()->hasQueryContext() ? getContext()->getQueryContext() : getContext();
        return query_context->getScalar(scalar_name).getByPosition(0).type;
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        /// buildImpl receives original arguments which may still have Nullable types/columns.
        auto args = createBlockWithNestedColumns(arguments);
        if (args.size() != 1 || !isString(args[0].type) || !args[0].column || !isColumnConst(*args[0].column))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} accepts one const string argument", getName());
        auto scalar_name = assert_cast<const ColumnConst &>(*args[0].column).getValue<String>();
        ContextPtr query_context = getContext()->hasQueryContext() ? getContext()->getQueryContext() : getContext();
        auto scalar = query_context->getScalar(scalar_name).getByPosition(0);

        auto function = std::make_shared<FunctionGetScalar>(std::move(scalar));

        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;

        return std::make_unique<FunctionToFunctionBaseAdaptor>(function, data_types, return_type);
    }
};


/** Get special scalar values
  */
class FunctionGetSpecialScalar final : public IFunction
{
public:
    static FunctionPtr create(ContextPtr context_, const char * function_name_, const char * scalar_name_)
    {
        return std::make_shared<FunctionGetSpecialScalar>(context_, function_name_, scalar_name_);
    }

    struct ResolvedScalar
    {
        ColumnWithTypeAndName column;
        bool resolved = false;
    };

    /// `resolved` is false when the returned column is the placeholder 0. A distributed
    /// initiator has no shard index yet and must not fold that placeholder.
    static ResolvedScalar createScalar(ContextPtr context_, const char * scalar_name_)
    {
        ResolvedScalar result;

        if (auto block = context_->tryGetSpecialScalar(scalar_name_))
        {
            result.column = block->getByPosition(0);
            result.resolved = true;
            return result;
        }

        if (context_->hasQueryContext())
        {
            if (context_->getQueryContext()->hasScalar(scalar_name_))
            {
                result.column = context_->getQueryContext()->getScalar(scalar_name_).getByPosition(0);
                result.resolved = true;
                return result;
            }
        }

        result.column = {DataTypeUInt32().createColumnConst(1, 0), std::make_shared<DataTypeUInt32>(), scalar_name_};
        return result;
    }

    FunctionGetSpecialScalar(ContextPtr context_, const char * function_name_, const char * scalar_name_)
        : function_name(function_name_)
    {
        auto resolved_scalar = createScalar(context_, scalar_name_);
        scalar = std::move(resolved_scalar.column);
        scalar_resolved = resolved_scalar.resolved;
        is_distributed = context_->isDistributed();
        serialize_query_plan = context_->getSettingsRef()[Setting::serialize_query_plan];
    }

    [[nodiscard]] String getName() const override
    {
        return function_name;
    }

    [[nodiscard]] bool isDeterministic() const override { return false; }

    [[nodiscard]] bool isServerConstant() const override { return true; }

    /// A non-distributed query folds, including the placeholder `0`.
    /// A distributed query folds a resolved scalar only when `serialize_query_plan` is on: the
    /// per-shard plan is built after `_shard_num` / `_shard_count` are installed, and the constant
    /// has to sit on the DAG node so a worker that has no scalar still returns that shard index.
    /// With serialization off, each shard plans the original query itself. Folding here would bake
    /// an outer hop's shard index into every inner shard.
    [[nodiscard]] bool isSuitableForConstantFolding() const override
    {
        if (!is_distributed)
            return true;
        return scalar_resolved && serialize_query_plan;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 0;
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName &) const override
    {
        return scalar.type;
    }

    /// Both `shardNum` and `shardCount` are always populated with a `UInt32` scalar
    /// (either supplied by the distributed-query coordinator or defaulted to `(0, UInt32)`
    /// in `createScalar`). The declarative signature reflects that — even though the
    /// `scalar.type` getter is still consulted by the dispatcher, having a signature
    /// here lets `system.functions` advertise it to users and tooling.
    [[nodiscard]] String getSignatureString() const override { return "() -> UInt32"; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto result = ColumnConst::create(scalar.column, input_rows_count);

        if (!isSuitableForConstantFolding())
            return result->convertToFullColumnIfConst();

        return result;
    }

private:
    ColumnWithTypeAndName scalar;
    bool scalar_resolved = false;
    bool is_distributed = false;
    bool serialize_query_plan = false;
    const char * function_name;
};

}

REGISTER_FUNCTION(GetScalar)
{
    factory.registerFunction<FunctionGetScalarOverloadResolver>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);

    FunctionDocumentation::Description description_shardNum = R"(
Returns the index of a shard which processes a part of data in a distributed query.
Indices begin from `1`.
If a query is not distributed then a constant value `0` is returned.
)";
    FunctionDocumentation::Syntax syntax_shardNum = "shardNum()";
    FunctionDocumentation::Arguments arguments_shardNum = {};
    FunctionDocumentation::ReturnedValue returned_value_shardNum = {"Returns the shard index or a constant `0`.", {"UInt32"}};
    FunctionDocumentation::Examples examples_shardNum = {
    {
        "Usage example",
        R"(
CREATE TABLE shard_num_example (dummy UInt8)
ENGINE=Distributed(test_cluster_two_shards_localhost, system, one, dummy);
SELECT dummy, shardNum(), shardCount() FROM shard_num_example;
        )",
        R"(
┌─dummy─┬─shardNum()─┬─shardCount()─┐
│     0 │          1 │            2 │
│     0 │          2 │            2 │
└───────┴────────────┴──────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_shardNum = {21, 9};
    FunctionDocumentation::Category category_shardNum = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_shardNum = {description_shardNum, syntax_shardNum, arguments_shardNum, {}, returned_value_shardNum, examples_shardNum, introduced_in_shardNum, category_shardNum};

    factory.registerFunction("shardNum", [](ContextPtr context){ return FunctionGetSpecialScalar::create(context, "shardNum", "_shard_num"); }, documentation_shardNum);

    FunctionDocumentation::Description description_shardCount = R"(
Returns the total number of shards for a distributed query.
If a query is not distributed then constant value `0` is returned.
)";
    FunctionDocumentation::Syntax syntax_shardCount = "shardCount()";
    FunctionDocumentation::Arguments arguments_shardCount = {};
    FunctionDocumentation::ReturnedValue returned_value_shardCount = {"Returns the total number of shards or `0`.", {"UInt32"}};
    FunctionDocumentation::Examples examples_shardCount = {
    {
        "Usage example",
        R"(
-- See shardNum() example above which also demonstrates shardCount()
CREATE TABLE shard_count_example (dummy UInt8)
ENGINE=Distributed(test_cluster_two_shards_localhost, system, one, dummy);
SELECT shardCount() FROM shard_count_example;
        )",
        R"(
┌─shardCount()─┐
│            2 │
│            2 │
└──────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_shardCount = {21, 9};
    FunctionDocumentation::Category category_shardCount = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_shardCount = {description_shardCount, syntax_shardCount, arguments_shardCount, {}, returned_value_shardCount, examples_shardCount, introduced_in_shardCount, category_shardCount};

    factory.registerFunction("shardCount", [](ContextPtr context){ return FunctionGetSpecialScalar::create(context, "shardCount", "_shard_count"); }, documentation_shardCount);
}

}
