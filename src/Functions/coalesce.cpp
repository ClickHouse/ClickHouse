#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/MaskOperations.h>
#include <Core/ColumnNumbers.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Interpreters/convertFieldToType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool allow_lossy_numeric_supertype;
}

namespace
{

/// Implements the function coalesce which takes a set of arguments and
/// returns the value of the leftmost non-null argument. If no such value is
/// found, coalesce() returns NULL.
class FunctionCoalesce final : public IFunction
{
public:
    static constexpr auto name = "coalesce";

    static FunctionPtr create(ContextPtr context)
    {
        const auto & settings = context->getSettingsRef();
        return std::make_shared<FunctionCoalesce>(
            context, settings[Setting::use_variant_as_common_type], settings[Setting::allow_lossy_numeric_supertype]);
    }

    explicit FunctionCoalesce(ContextPtr context, bool use_variant_as_common_type_, bool allow_lossy_numeric_supertype_)
        : is_not_null(FunctionFactory::instance().get("isNotNull", context))
        , assume_not_null(FunctionFactory::instance().get("assumeNotNull", context))
        , if_function(FunctionFactory::instance().get("if", context))
        , multi_if_function(FunctionFactory::instance().get("multiIf", context))
        , use_variant_as_common_type(use_variant_as_common_type_)
        , allow_lossy_numeric_supertype(allow_lossy_numeric_supertype_)
    {
    }

    [[nodiscard]] std::string getName() const override
    {
        return name;
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// The cast of the arguments to their common type parses a `String` that faces a `FixedString(N, 'representation')`. The empty string of a NULL
    /// row or of the default value of a `LowCardinality` dictionary is not a valid text, so the function does not run on them.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        return !hasPairStringFacingTextRepresentation(arguments);
    }

    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if (hasPairStringFacingTextRepresentation(arguments))
            return true;
        return {};
    }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    bool isShortCircuitForArgumentTypes(ShortCircuitSettings & settings, const DataTypes & arguments) const override
    {
        /// The first argument that is not always NULL is always needed. Every other argument is needed only
        /// for the rows where all the preceding arguments are NULL, so it is evaluated lazily.
        /// The arguments that are always NULL and the arguments after the first one that cannot contain NULL
        /// are never executed by `executeImpl`, but they are counted as well: they can still have descendants
        /// in the actions DAG (e.g. `if(intDiv(100, number) > 0, NULL, NULL)` has the type `Nullable(Nothing)`),
        /// and a node shared by such an argument and a reachable lazy argument should stay lazy, because
        /// it is then evaluated only once, under the mask of the reachable argument.
        std::optional<size_t> first_live_argument;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (!arguments[i]->onlyNull())
            {
                first_live_argument = i;
                break;
            }
        }
        settings.arguments_with_disabled_lazy_execution.insert(first_live_argument.value_or(0));
        /// As in `and`, the masks of the arguments are nested: the rows needed by an argument are a subset
        /// of the rows needed by every preceding argument. So a node that is a common descendant of several
        /// lazy arguments can be lazily executed as well, it is evaluated under the mask of each argument it belongs to.
        /// E.g. in `coalesce(a, f(x), g(x))` the node `x` must not be evaluated for the rows where `a` is not NULL.
        /// A node shared with the first live argument is evaluated eagerly, once for all rows.
        /// With two arguments `coalesce` is the same as `ifNull`, there is only one lazy argument, and nothing
        /// is gained, so keep the same settings as in `ifNull` (as `multiIf` does for its `if` form).
        settings.enable_lazy_execution_for_common_descendants_of_arguments = (arguments.size() > 2);
        settings.force_enable_lazy_execution = false;
        return true;
    }

    [[nodiscard]] ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t number_of_arguments) const override
    {
        ColumnNumbers args;
        for (size_t i = 0; i + 1 < number_of_arguments; ++i)
            args.push_back(i);
        return args;
    }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override { return true; }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field & /*left*/, const Field & right) const override
    {
        /// coalesce() is identity when its first argument cannot be NULL, so it preserves ordering and thus monotonic.
        /// For Nullable types, coalesce() substitutes NULLs with other arguments and is not
        /// monotonic in general. We treat it as monotonic only when the analyzed range is guaranteed to not contain
        /// NULLs. NULLs always represented as POSITIVE_INFINITY and they will always be at the end of ordering.
        /// So, we do not need to check left.isNull().
        bool can_contain_null = canContainNull(type);
        if (can_contain_null && right.isNull())
            return {};

        return { .is_monotonic = true, .is_positive = true, .is_always_monotonic = !can_contain_null };
    }

    [[nodiscard]] String getSignatureString() const override
    {
        /// All non-last arguments are stripped of Nullable before computing the supertype,
        /// so the result is non-Nullable iff the last argument is non-Nullable.
        ///
        /// `use_variant_as_common_type` selects `leastSupertypeOrVariant`, matching `if`/`multiIf`.
        if (use_variant_as_common_type)
            return
                "() -> NULL"
                " OR (T) -> T"
                " OR (T1, ..., E) -> leastSupertypeOrVariant(removeNullable(T1), ..., E)";
        return
            "() -> NULL"
            " OR (T) -> T"
            " OR (T1, ..., E) -> leastSupertype(removeNullable(T1), ..., E)";
    }

    /// The declarative signature is bypassed on both the column and the types-only paths so
    /// that the legacy short-circuit semantics are preserved: stop at the first non-nullable
    /// argument and ignore trailing arguments for the supertype. The signature
    /// `leastSupertype(removeNullable(T1), ..., E)` includes all arguments, so a query like
    /// `coalesce(non_nullable_int, incompatible_type)` previously type-checked (returning the
    /// int) but would otherwise fail during analysis. The `ColumnsWithTypeAndName` overload
    /// forwards to the `DataTypes` one so both analysis paths share this logic.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & arg : arguments)
            types.push_back(arg.type);
        return getReturnTypeImpl(types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeNothing>());

        /// Mirror `executeImpl`'s filter: skip `Nothing`/`Null` arguments and stop at
        /// the first argument that cannot be NULL. Strip `Nullable` from all but the
        /// last surviving argument — the last one keeps its `Nullable` so the result
        /// inherits its nullability (matching the legacy DSL).
        DataTypes filtered_types;
        filtered_types.reserve(arguments.size());
        for (const auto & type : arguments)
        {
            if (type->onlyNull())
                continue;
            filtered_types.push_back(type);
            if (!canContainNull(*type))
                break;
        }

        if (filtered_types.empty())
            return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeNothing>());

        for (size_t i = 0; i + 1 < filtered_types.size(); ++i)
            filtered_types[i] = removeNullable(filtered_types[i]);

        if (filtered_types.size() == 1)
            return filtered_types[0];

        /// Preserve the legacy behavior: expand to a Variant whenever any surviving argument
        /// is already a Variant, even if `use_variant_as_common_type` is off.
        const bool has_variant = std::any_of(filtered_types.begin(), filtered_types.end(), [](const auto & t) { return isVariant(t); });
        return (use_variant_as_common_type || has_variant)
            ? getLeastSupertypeOrVariant(filtered_types, allow_lossy_numeric_supertype)
            : getLeastSupertype(filtered_types, allow_lossy_numeric_supertype);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// coalesce(arg0, arg1, ..., argN) is essentially
        /// multiIf(isNotNull(arg0), assumeNotNull(arg0), isNotNull(arg1), assumeNotNull(arg1), ..., argN)
        /// with constant NULL arguments removed.

        ColumnsWithTypeAndName filtered_args;
        filtered_args.reserve(arguments.size());
        for (const auto & arg : arguments)
        {
            const auto & type = arg.type;

            if (type->onlyNull())
                continue;

            filtered_args.push_back(arg);

            if (!canContainNull(*type))
                break;
        }

        /// Short-circuit evaluation: the arguments after the first one can be lazily executed
        /// (see `isShortCircuit`). The i-th argument is needed only for the rows where all the
        /// preceding arguments are NULL, so we execute it under the mask of exactly these rows.
        const int last_lazy_argument_index = checkShortCircuitArguments(filtered_args);
        /// The first argument is always needed, but it can still be lazily executed when `coalesce`
        /// itself is an argument of an enclosing short-circuit function.
        if (last_lazy_argument_index >= 0)
            executeColumnIfNeeded(filtered_args[0]);

        const bool has_lazy_arguments = last_lazy_argument_index > 0;
        IColumn::Filter mask;
        MaskInfo mask_info{.has_ones = true, .has_zeros = false};
        if (has_lazy_arguments)
            mask.resize_fill(input_rows_count, 1);

        ColumnsWithTypeAndName multi_if_args;
        ColumnsWithTypeAndName tmp_args(1);

        /// A text that faces a `FixedString(N, 'representation')` is parsed by the cast to the common type, so only the rows that an argument can give
        /// are converted: the rows where all the preceding arguments are NULL. The other rows of the column are not valid texts in general.
        const bool parses_text = hasFixedStringWithTextRepresentation(*result_type);
        IColumn::Filter needed_rows;
        if (parses_text)
            needed_rows.resize_fill(input_rows_count, 1);

        for (size_t i = 0; i < filtered_args.size(); ++i)
        {
            bool is_last = i + 1 == filtered_args.size();

            if (has_lazy_arguments && i > 0)
                maskedExecute(filtered_args[i], mask, mask_info);

            if (is_last)
            {
                multi_if_args.push_back(filtered_args[i]);
            }
            else
            {
                ColumnWithTypeAndName argument = filtered_args[i];
                if (parses_text && i > 0)
                    argument = ignoreRowsNotNeeded(argument, needed_rows);
                tmp_args[0] = castNullableEnumToResultType(argument, result_type);

                DataTypePtr cond_type = std::make_shared<DataTypeUInt8>();
                ColumnPtr cond_column
                    = is_not_null->build(tmp_args)->execute(tmp_args, cond_type, input_rows_count, /* dry_run = */ false);

                DataTypePtr val_type = removeNullable(tmp_args[0].type);
                ColumnPtr val_column
                    = assume_not_null->build(tmp_args)->execute(tmp_args, val_type, input_rows_count, /* dry_run = */ false);

                multi_if_args.emplace_back(cond_column, cond_type, "");
                multi_if_args.emplace_back(val_column, val_type, "");

                if (parses_text)
                {
                    const ColumnPtr full_cond = recursiveRemoveSparse(cond_column)->convertToFullColumnIfConst();
                    const auto & cond_data = assert_cast<const ColumnUInt8 &>(*full_cond).getData();
                    for (size_t row = 0; row < input_rows_count; ++row)
                        needed_rows[row] = needed_rows[row] && !cond_data[row];
                }

                /// Narrow the mask down to the rows where this argument is NULL - only these rows
                /// need the next arguments. When the mask becomes all zeros, `maskedExecute` does not
                /// execute the remaining arguments at all and substitutes default values instead.
                /// A lazily executed argument can be reduced to a sparse column (and then `isNotNull`
                /// keeps it sparse), while mask extraction supports only full and constant columns.
                if (has_lazy_arguments && static_cast<int>(i) < last_lazy_argument_index)
                    mask_info = extractInvertedMask(mask, recursiveRemoveSparse(cond_column));
            }
        }

        ColumnPtr res;
        DataTypePtr res_type;

        /// If all arguments appeared to be NULL.
        if (multi_if_args.empty())
        {
            res = result_type->createColumnConstWithDefaultValue(input_rows_count);
            res_type = result_type;
        }
        else if (multi_if_args.size() == 1)
        {
            res = multi_if_args.front().column;
            res_type = multi_if_args.front().type;
        }
        else
        {
            /// If there was only two arguments (3 arguments passed to multiIf)
            /// use function "if" instead, because it's implemented more efficient.
            /// TODO: make "multiIf" the same efficient.
            FunctionOverloadResolverPtr if_or_multi_if = multi_if_args.size() == 3 ? if_function : multi_if_function;
            auto func = if_or_multi_if->build(multi_if_args);
            res_type = func->getResultType();
            res = func->execute(multi_if_args, res_type, input_rows_count, /* dry_run = */ false);

            /// if last argument is not nullable, result should be also not nullable
            if (!multi_if_args.back().column->isNullable() && res->isNullable())
            {
                if (const auto * column_lc = checkAndGetColumn<ColumnLowCardinality>(&*res))
                    res = checkAndGetColumn<ColumnNullable>(*column_lc->convertToFullColumn()).getNestedColumnPtr();
                else if (const auto * column_const = checkAndGetColumn<ColumnConst>(&*res))
                    res = checkAndGetColumn<ColumnNullable>(column_const->getDataColumn()).getNestedColumnPtr();
                else
                    res = checkAndGetColumn<ColumnNullable>(&*res)->getNestedColumnPtr();
                res_type = removeNullable(res_type);
            }
        }

        /// The DSL-declared return type is leastSupertype(removeNullable(non_last), ..., last),
        /// but our "stop after first non-nullable" filter produces a narrower column type
        /// (e.g. coalesce(Int32, Int64) declares Int64 but computes Int32). Cast to match.
        if (!res_type->equals(*result_type))
            res = castColumn({res, res_type, ""}, result_type);

        return res;
    }

private:
    /// The rows of a `Nullable` column that are not needed become NULL, which the cast to a text representation does not parse.
    static ColumnWithTypeAndName ignoreRowsNotNeeded(const ColumnWithTypeAndName & argument, const IColumn::Filter & needed_rows)
    {
        /// A constant is converted as a whole: it is not parsed if no row needs it.
        if (isColumnConst(*argument.column) && argument.type->isNullable()
            && std::ranges::none_of(needed_rows, [](UInt8 is_needed) { return is_needed != 0; }))
            return {argument.type->createColumnConstWithDefaultValue(argument.column->size()), argument.type, argument.name};

        const auto * nullable = typeid_cast<const ColumnNullable *>(argument.column.get());
        if (!nullable || nullable->size() != needed_rows.size())
            return argument;

        MutableColumnPtr null_map = IColumn::mutate(nullable->getNullMapColumnPtr());
        auto & null_data = assert_cast<ColumnUInt8 &>(*null_map).getData();
        for (size_t row = 0; row < null_data.size(); ++row)
            null_data[row] = null_data[row] || !needed_rows[row];
        return {ColumnNullable::create(nullable->getNestedColumnPtr(), std::move(null_map)), argument.type, argument.name};
    }

    FunctionOverloadResolverPtr is_not_null;
    FunctionOverloadResolverPtr assume_not_null;
    FunctionOverloadResolverPtr if_function;
    FunctionOverloadResolverPtr multi_if_function;
    bool use_variant_as_common_type = false;
    bool allow_lossy_numeric_supertype = false;
};

}

REGISTER_FUNCTION(Coalesce)
{
    FunctionDocumentation::Description description = R"(
Returns the leftmost non-`NULL` argument.

The setting [`short_circuit_function_evaluation`](/reference/settings/session-settings/short-circuit-function-evaluation#short_circuit_function_evaluation) controls whether short-circuit evaluation is used.

If enabled, an argument is evaluated only on the rows where all the preceding arguments are `NULL`.

For example, with short-circuit evaluation, no division-by-zero exception is thrown when executing the following query:

```sql
SELECT coalesce(if(number = 0, toNullable(0), NULL), intDiv(42, number)) FROM numbers(10)
```
    )";
    FunctionDocumentation::Syntax syntax = "coalesce(x[, y, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"x[, y, ...]", "Any number of parameters of non-compound type. All parameters must be of mutually compatible data types.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the first non-`NULL` argument, otherwise `NULL`, if all arguments are `NULL`.", {"Any", "NULL"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example",
         R"(
-- Consider a list of contacts that may specify multiple ways to contact a customer.

CREATE TABLE aBook
(
    name String,
    mail Nullable(String),
    phone Nullable(String),
    telegram Nullable(UInt32)
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO aBook VALUES ('client 1', NULL, '123-45-67', 123), ('client 2', NULL, NULL, NULL);

-- The mail and phone fields are of type String, but the telegram field is UInt32 so it needs to be converted to String.

-- Get the first available contact method for the customer from the contact list

SELECT name, coalesce(mail, phone, CAST(telegram,'Nullable(String)')) FROM aBook;
        )",
         R"(
┌─name─────┬─coalesce(mail, phone, CAST(telegram, 'Nullable(String)'))─┐
│ client 1 │ 123-45-67                                                 │
│ client 2 │ ᴺᵁᴸᴸ                                                      │
└──────────┴───────────────────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Null;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionCoalesce>(documentation, FunctionFactory::Case::Insensitive);
}

}
