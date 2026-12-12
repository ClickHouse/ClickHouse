#include <Storages/ObjectStorage/DataLakes/DeltaLake/EnginePredicate.h>

#if USE_DELTA_KERNEL_RS
#include <Analyzer/Utils.h>
#include <Common/logger_useful.h>
#include <Common/FailPoint.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/DateLUTImpl.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatFactory.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <Functions/ComparisonNames.h>
#include <Functions/DateTimeTransforms.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Functions/FunctionsLogical.h>

#include <Interpreters/ActionsDAG.h>
#include <Parsers/ASTHelpers.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>

#include <array>
#include <optional>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
}

namespace DB::Setting
{
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}

namespace DB::FailPoints
{
    extern const char delta_kernel_fail_literal_visitor[];
}

namespace DeltaLake
{

namespace
{
    /// Whether a node is a constant (literal).
    bool isConstNode(const DB::ActionsDAG::Node * node)
    {
        return node->type == DB::ActionsDAG::ActionType::COLUMN;
    }

    /// Whether a node represents a specific column identifier, e.g. column name.
    bool isColumnNode(const DB::ActionsDAG::Node * node)
    {
        return node->type == DB::ActionsDAG::ActionType::INPUT;
    }

    bool isFunctionNode(const DB::ActionsDAG::Node * node)
    {
        return node->type == DB::ActionsDAG::ActionType::FUNCTION;
    }

    DB::TypeIndex getTypeIndex(const DB::ActionsDAG::Node * node)
    {
        if (!node->result_type->isNullable())
            return node->result_type->getTypeId();

        const auto * nullable = assert_cast<const DB::DataTypeNullable *>(node->result_type.get());
        return nullable->getNestedType()->getTypeId();
    }

    DB::DataTypePtr getTypeOrNestedType(const DB::ActionsDAG::Node * node)
    {
        if (!node->result_type->isNullable())
            return node->result_type;

        const auto * nullable = assert_cast<const DB::DataTypeNullable *>(node->result_type.get());
        return nullable->getNestedType();
    }

    enum class ComparisonOperator : uint8_t
    {
        Equals,
        NotEquals,
        Less,
        LessOrEquals,
        Greater,
        GreaterOrEquals,
    };

    std::optional<ComparisonOperator> parseComparisonOperator(const String & name)
    {
        if (name == DB::NameEquals::name)
            return ComparisonOperator::Equals;
        if (name == DB::NameNotEquals::name)
            return ComparisonOperator::NotEquals;
        if (name == DB::NameLess::name)
            return ComparisonOperator::Less;
        if (name == DB::NameLessOrEquals::name)
            return ComparisonOperator::LessOrEquals;
        if (name == DB::NameGreater::name)
            return ComparisonOperator::Greater;
        if (name == DB::NameGreaterOrEquals::name)
            return ComparisonOperator::GreaterOrEquals;
        return std::nullopt;
    }

    /// The operator of `column OP literal` for the comparison `literal OP column`.
    ComparisonOperator mirror(ComparisonOperator op)
    {
        switch (op)
        {
            case ComparisonOperator::Equals: return ComparisonOperator::Equals;
            case ComparisonOperator::NotEquals: return ComparisonOperator::NotEquals;
            case ComparisonOperator::Less: return ComparisonOperator::Greater;
            case ComparisonOperator::LessOrEquals: return ComparisonOperator::GreaterOrEquals;
            case ComparisonOperator::Greater: return ComparisonOperator::Less;
            case ComparisonOperator::GreaterOrEquals: return ComparisonOperator::LessOrEquals;
        }
        UNREACHABLE();
    }

    bool holds(ComparisonOperator op, Int64 left, Int64 right)
    {
        switch (op)
        {
            case ComparisonOperator::Equals: return left == right;
            case ComparisonOperator::NotEquals: return left != right;
            case ComparisonOperator::Less: return left < right;
            case ComparisonOperator::LessOrEquals: return left <= right;
            case ComparisonOperator::Greater: return left > right;
            case ComparisonOperator::GreaterOrEquals: return left >= right;
        }
        UNREACHABLE();
    }

    /// Kernel visitor for `left OP right` over two expression IDs.
    using ComparisonVisitor = uintptr_t (*)(::KernelExpressionVisitorState *, uintptr_t, uintptr_t);

    ComparisonVisitor getComparisonVisitor(ComparisonOperator op)
    {
        switch (op)
        {
            case ComparisonOperator::Equals: return &::visit_predicate_eq;
            case ComparisonOperator::NotEquals: return &::visit_predicate_ne;
            case ComparisonOperator::Less: return &::visit_predicate_lt;
            case ComparisonOperator::LessOrEquals: return &::visit_predicate_le;
            case ComparisonOperator::Greater: return &::visit_predicate_gt;
            case ComparisonOperator::GreaterOrEquals: return &::visit_predicate_ge;
        }
        UNREACHABLE();
    }

    struct DateComparison
    {
        const DB::ActionsDAG::Node * column;
        Int32 day;
        bool narrows_to_date;
        ComparisonVisitor visitor;
    };

    /// Matches `CAST`/`toDate`/`toDate32` on a `Date32` column against a literal, in either operand order.
    /// Converts the literal and selects its visitor; returns nullopt when translation is unsafe.
    std::optional<DateComparison> matchDateComparison(
        const DB::ActionsDAG::Node * node,
        ComparisonOperator op,
        const DB::FormatSettings & format_settings)
    {
        const auto * conversion = node->children[0];
        const auto * literal = node->children[1];
        bool swapped = false;
        if (isConstNode(conversion))
        {
            std::swap(conversion, literal);
            swapped = true;
        }
        if (!isFunctionNode(conversion) || !isConstNode(literal))
            return std::nullopt;

        const auto & name = conversion->function_base->getName();
        const auto & children = conversion->children;
        const bool is_cast = DB::isFunctionCast(name) && children.size() == 2 && isConstNode(children[1]);
        /// The optional constant timezone of `toDate` / `toDate32` is inert for a `Date32` source.
        const bool is_to_date = (name == "toDate" || name == "toDate32")
            && (children.size() == 1 || (children.size() == 2 && isConstNode(children[1])));
        if (!is_cast && !is_to_date)
            return std::nullopt;

        const auto * column = children[0];
        const auto result_type = getTypeOrNestedType(conversion);
        if (!isColumnNode(column) || getTypeIndex(column) != DB::TypeIndex::Date32
            || !DB::isDateOrDate32(result_type->getTypeId()))
            return std::nullopt;

        /// Mixed temporal comparisons use a common type; a `Date`/`Date32` literal converts exactly or not at all (rejected below), anything else stays untranslated.
        const auto literal_type = getTypeOrNestedType(literal);
        if (!literal_type->equals(*result_type) && !isString(literal_type)
            && !DB::isDateOrDate32(literal_type->getTypeId()))
            return std::nullopt;

        /// Convert the literal exactly as the real comparison does: under the query's format settings
        /// (notably `date_time_overflow_behavior`), not the default `ignore`. `FunctionComparison`'s
        /// `executeWithConstString` converts the constant string with `params.format_settings`, so a
        /// bare `tryConvertFieldToType` here would translate e.g.
        /// `toDate(d) = '1969-12-31' SETTINGS date_time_overflow_behavior='throw'` as if the literal
        /// had been clamped, and could prune away the exception the comparison must raise. Under
        /// `throw` an out-of-range literal makes this return null, so the file stays unpruned.
        const auto value = DB::tryConvertFieldToType(literal->column->getField(), *result_type, literal_type.get(), format_settings);
        if (value.isNull())
            return std::nullopt;

        return DateComparison{
            column,
            static_cast<Int32>(value.safeGet<Int32>()),
            result_type->getTypeId() == DB::TypeIndex::Date,
            getComparisonVisitor(swapped ? mirror(op) : op)};
    }

    /// Scale of the `DateTime64` that a Delta `timestamp` / `timestamp_ntz` is read as: microseconds.
    constexpr UInt32 DELTA_TIMESTAMP_SCALE = 6;

    /// The microseconds strictly between which a literal is translated. On these bounds and beyond them the values read
    /// can differ from the statistics, so a comparison there is left untranslated:
    /// - with `date_time_overflow_behavior = 'saturate'`, the reader clamps a timestamp to the range of `DateTime64(6)`;
    /// - before the epoch, a value finer than microseconds (`INT96`, `TIMESTAMP(NANOS)`) is read rounded towards zero,
    ///   that is up, by more than the millisecond that delta-kernel allows for the truncated statistics.
    /// Either keeps the order of a value with a literal strictly between the bounds.
    constexpr Int64 TIMESTAMP_LITERAL_MIN = 0;
    const Int64 TIMESTAMP_LITERAL_MAX = DB::maxTicksForDateTime64(DB::DecimalUtils::scaleMultiplier<Int64>(DELTA_TIMESTAMP_SCALE));

    /// Converts the literal compared with a `DateTime64(6)` column to microseconds as the comparison does: a string is
    /// parsed as the column type, a `Date`, `Date32`, `DateTime` or a coarser `DateTime64` is cast to it. A finer
    /// `DateTime64` makes the comparison scale the column up, which can overflow, so it stays untranslated.
    std::optional<Int64> convertTimestampLiteral(
        const DB::DataTypePtr & column_type,
        const DB::ActionsDAG::Node & literal,
        const DB::ContextPtr & context)
    {
        const auto field = literal.column->getField();
        if (field.isNull())
            return std::nullopt;

        const auto literal_type = getTypeOrNestedType(&literal);
        const DB::WhichDataType which(literal_type);
        if (which.isStringOrFixedString())
        {
            /// The settings `FunctionComparison` parses a constant string with, see `ComparisonParams`.
            auto format_settings = DB::getFormatSettings(context);
            format_settings.date_time_input_format = context->getSettingsRef()[DB::Setting::cast_string_to_date_time_mode];
            const auto value = DB::tryConvertFieldToType(field, *column_type, literal_type.get(), format_settings);
            if (value.isNull())
                return std::nullopt;
            return value.safeGet<DB::DecimalField<DB::DateTime64>>().getValue().value;
        }

        const auto * date_time64 = typeid_cast<const DB::DataTypeDateTime64 *>(literal_type.get());
        if ((date_time64 && date_time64->getScale() <= DELTA_TIMESTAMP_SCALE) || which.isDateTime() || which.isDate() || which.isDate32())
        {
            const auto converted = DB::castColumn({literal_type->createColumnConst(1, field), literal_type, ""}, column_type);
            return (*converted)[0].safeGet<DB::DecimalField<DB::DateTime64>>().getValue().value;
        }

        return std::nullopt;
    }

    /// Whether the comparison `node` of a `DateTime64(6)` column with a literal agrees with `column OP micros` at
    /// `micros - 1`, `micros` and `micros + 1`. A comparison monotonic in the column that agrees at these points selects
    /// the same values. The comparison itself decides: it was built with the settings of its query, which
    /// `convertTimestampLiteral` may not see (e.g. a subquery that reads the table with its own settings).
    bool agreesWithComparison(const DB::ActionsDAG::Node & node, bool swapped, ComparisonOperator op, Int64 micros)
    {
        const size_t column_index = swapped ? 1 : 0;
        const auto * column = node.children[column_index];
        const auto * literal = node.children[1 - column_index];

        const std::array values = {micros - 1, micros, micros + 1};
        auto points = column->result_type->createColumn();
        for (Int64 value : values)
            points->insert(DB::DecimalField<DB::DateTime64>(value, DELTA_TIMESTAMP_SCALE));

        DB::ColumnsWithTypeAndName arguments(2);
        arguments[column_index] = {std::move(points), column->result_type, column->result_name};
        arguments[1 - column_index] = {literal->column->cloneResized(values.size()), literal->result_type, literal->result_name};

        auto result = node.function_base->execute(arguments, node.result_type, values.size(), /* dry_run = */ false);
        result = result->convertToFullColumnIfConst();
        const auto * nullable = typeid_cast<const DB::ColumnNullable *>(result.get());
        const auto & matches = nullable ? nullable->getNestedColumn() : *result;
        for (size_t i = 0; i < values.size(); ++i)
            if ((nullable && nullable->isNullAt(i)) || matches.getBool(i) != holds(op, values[i], micros))
                return false;
        return true;
    }

    struct TimestampComparison
    {
        Int64 micros;
        ComparisonVisitor visitor;
    };

    /// Matches a comparison of a column backed by a Delta `timestamp` / `timestamp_ntz` with a literal, as a comparison
    /// of the microseconds of the files with `micros`. Returns nullopt when that would not select the same rows.
    std::optional<TimestampComparison> matchTimestampComparison(
        const DB::ActionsDAG::Node & node,
        const DB::ActionsDAG::Node & column,
        const DB::ActionsDAG::Node & literal,
        const DeltaTimestampColumn & delta_column,
        ComparisonOperator op,
        const DB::ContextPtr & context)
    {
        if (!context)
            return std::nullopt;

        /// A column declared with another type is read with a conversion that the statistics do not have.
        const auto column_type = getTypeOrNestedType(&column);
        const auto * date_time64 = typeid_cast<const DB::DataTypeDateTime64 *>(column_type.get());
        if (!date_time64 || date_time64->getScale() != DELTA_TIMESTAMP_SCALE)
            return std::nullopt;

        /// The statistics leave out NULLs, which a column declared not `Nullable` reads as the default value.
        if (delta_column.nullable && !column.result_type->isNullable())
            return std::nullopt;

        const auto micros = convertTimestampLiteral(column_type, literal, context);
        if (!micros || *micros <= TIMESTAMP_LITERAL_MIN || *micros >= TIMESTAMP_LITERAL_MAX)
            return std::nullopt;

        const bool swapped = node.children[1] == &column;
        const auto column_op = swapped ? mirror(op) : op;
        if (!agreesWithComparison(node, swapped, column_op, *micros))
            return std::nullopt;

        return TimestampComparison{*micros, getComparisonVisitor(column_op)};
    }

    /// Registers the column `name` in the kernel expression. The name is split at dots into the parts of a nested
    /// column, as the kernel did itself when it took the name as one string.
    uintptr_t visitColumn(::KernelExpressionVisitorState * state, const std::string & name)
    {
        DB::VectorWithMemoryTracking<::KernelStringSlice> parts;
        size_t begin = 0;
        while (true)
        {
            const size_t end = name.find('.', begin);
            parts.push_back(KernelUtils::toDeltaString(
                std::string_view(name).substr(begin, end == std::string::npos ? std::string::npos : end - begin)));
            if (end == std::string::npos)
                break;
            begin = end + 1;
        }
        return KernelUtils::unwrapResult(
            ::visit_expression_column(state, parts.data(), parts.size(), &KernelUtils::allocateError),
            "visit_expression_column");
    }
}

std::shared_ptr<EnginePredicate> getEnginePredicate(
    const DB::ActionsDAG & filter,
    std::exception_ptr & exception,
    DB::ContextPtr context,
    const DB::NamesAndTypesList & table_schema,
    DeltaTimestampColumns timestamp_columns)
{
    return std::make_unique<EnginePredicate>(filter, exception, context, table_schema, std::move(timestamp_columns));
}

bool EnginePredicate::canReferenceColumn(const std::string & name) const
{
    for (const auto & column : table_schema)
    {
        if (name == column.name)
        {
            /// The kernel would split the name of such a column into a path.
            return !name.contains('.');
        }

        if (!name.starts_with(column.name) || name.size() <= column.name.size() || name[column.name.size()] != '.')
            continue;

        /// Every element of the rest of the path must be a named field of a struct.
        auto type = column.type;
        std::string_view path = std::string_view(name).substr(column.name.size() + 1);
        while (true)
        {
            /// `null` is the null map of a `Nullable` column, not a field of the struct.
            const bool is_nullable = type->isNullable();
            const auto * tuple = typeid_cast<const DB::DataTypeTuple *>(DB::removeNullable(type).get());
            if (!tuple || !tuple->hasExplicitNames())
                return false;

            const auto pos = path.find('.');
            const auto field = path.substr(0, pos);
            const auto index = tuple->tryGetPositionByName(field);
            if (!index || (is_nullable && field == "null"))
                return false;

            if (pos == std::string_view::npos)
                return true;

            type = tuple->getElement(*index);
            path = path.substr(pos + 1);
        }
    }
    return false;
}

/// Contains state for EngineIterator
/// (an iterator over DB::ActionsDAG const node ptr's).
struct EngineIteratorData
{
    EngineIteratorData(
        ::KernelExpressionVisitorState * state_,
        const DB::ActionsDAG::NodeRawConstPtrs & nodes_,
        EnginePredicate & predicate_)
        : state(state_)
        , predicate(predicate_)
        , nodes(nodes_)
        , it(nodes.begin())
    {
    }

    void setException(std::exception_ptr exception_)
    {
        predicate.setException(exception_);
    }

    [[nodiscard]] bool hasException() const { return predicate.exception != nullptr; }

    [[nodiscard]] const LoggerPtr & log() const { return predicate.log; }

    const DB::ActionsDAG::Node * next()
    {
        if (it == nodes.end())
            return {};
        return *(it++);
    }

    ::KernelExpressionVisitorState * state;
    EnginePredicate & predicate;

private:
    const DB::ActionsDAG::NodeRawConstPtrs & nodes;
    DB::ActionsDAG::NodeRawConstPtrs::const_iterator it;
};

/// An iterator over DB::ActionsDAG const node ptr's.
/// Applies corresponding delta-kernel visitors to each node.
class  EngineIterator : public ::EngineIterator
{
public:
    static constexpr uint64_t VISITOR_FAILED_OR_UNSUPPORTED = ~0;

    explicit EngineIterator(EngineIteratorData & data_) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    {
        data = &data_;
        get_next = &getNext;
    }

private:
    /// Name of the `Unknown` predicate handed to delta-kernel for a sub-expression we could not
    /// translate. It must be a fixed ASCII literal: visit_predicate_unknown validates the name as
    /// UTF-8 and reports failure for anything else, while a DAG node's result_name may hold
    /// arbitrary bytes (e.g. a binary string literal appearing in the filter).
    static constexpr std::string_view UNTRANSLATED_PREDICATE_NAME = "clickhouse_untranslated";

    /// Represent "this node could not be translated" to delta-kernel.
    ///
    /// Returning nullptr instead would mean *the iterator is exhausted*, which truncates the
    /// enclosing junction rather than dropping one child. That is only harmless in monotone
    /// position: an empty conjunction normalizes to TRUE, so under NOT it becomes FALSE and every
    /// data file gets skipped; a partially consumed conjunction under NOT yields a predicate
    /// narrower than the truth. An explicit Unknown is "cannot decide" in the kernel's
    /// three-valued logic and never skips a file on its own account, in any polarity.
    static uintptr_t visitUntranslated(EngineIteratorData & iterator_data)
    {
        const std::string name{UNTRANSLATED_PREDICATE_NAME};
        auto unknown = ::visit_predicate_unknown(iterator_data.state, KernelUtils::toDeltaString(name));
        if (!unknown)
        {
            /// Unreachable with a compile-time ASCII name unless an invariant broke: 0 is the
            /// kernel's reserved "no id" sentinel, and handing it on would reintroduce the very
            /// truncation this function exists to prevent.
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "delta-kernel rejected the `{}` predicate name", name);
        }
        return unknown;
    }

    static const void * getNext(void * data_)
    {
        auto * iterator_data = static_cast<EngineIteratorData *>(data_);
        try
        {
            if (iterator_data->hasException())
            {
                LOG_TEST(iterator_data->log(), "Exception during processing");
                return nullptr;
            }

            const auto * node = iterator_data->next();
            if (!node)
            {
                /// Real exhaustion, which is what nullptr means to the kernel.
                LOG_TEST(iterator_data->log(), "Iterator finished");
                return nullptr;
            }

            LOG_TEST(
                iterator_data->log(),
                "Node name: {}, node type: {}, column type: {}",
                node->result_name,
                node->type,
                node->column ? toString(node->column->getDataType()) : "None");

            auto result = getNextImpl(*iterator_data, node);
            if (result && result != VISITOR_FAILED_OR_UNSUPPORTED)
            {
                return reinterpret_cast<const void *>(result);
            }

            LOG_TEST(iterator_data->log(), "Node could not be translated, visiting it as unknown");
        }
        catch (...)
        {
            iterator_data->setException(std::current_exception());
        }

        /// Reached when the node was not translated, either because the visitor reported
        /// failure or because it threw (the exception stays recorded on the shared predicate).
        /// This function is invoked from Rust through an `extern "C"` pointer, so an exception
        /// must not leave it.
        try
        {
            return reinterpret_cast<const void *>(visitUntranslated(*iterator_data));
        }
        catch (...)
        {
            iterator_data->setException(std::current_exception());
            return nullptr;
        }
    }

    static uintptr_t getNextImpl(EngineIteratorData & iterator_data, const DB::ActionsDAG::Node * node);

    static uintptr_t visitComparisonOverDateConversion(
        EngineIteratorData & iterator_data,
        const DateComparison & comparison);
};

uintptr_t EnginePredicate::visitPredicate(void * data, ::KernelExpressionVisitorState * state)
{
    auto * predicate = static_cast<EnginePredicate *>(data);
    EngineIteratorData iterator_data(state, predicate->filter.getOutputs(), *predicate);
    EngineIterator engine_iterator(iterator_data);
    auto result = ::visit_predicate_and(state, &engine_iterator);

    LOG_TEST(iterator_data.log(), "visitPredicate finished (exception: {})", predicate->hasException());
    return result;
}

static uintptr_t visitLiteralValue(
    const DB::Field & value,
    DB::TypeIndex type_index,
    DB::DataTypePtr data_type,
    ::KernelExpressionVisitorState * state)
{
    LOG_TEST(getLogger("EnginePredicate"), "Type index: {}, data type: {}", type_index, data_type->getName());

    fiu_do_on(DB::FailPoints::delta_kernel_fail_literal_visitor,
    {
        throw DB::Exception(DB::ErrorCodes::FAULT_INJECTED, "Injecting fault for visitLiteralValue");
    });

    switch (type_index)
    {
        case DB::TypeIndex::String:
        case DB::TypeIndex::FixedString:
        {
            const auto & value_str = value.safeGet<String>();
            auto value_delta_str = KernelUtils::toDeltaString(value_str);
            return KernelUtils::unwrapResult(
                ::visit_expression_literal_string(
                    state,
                    value_delta_str,
                    &KernelUtils::allocateError), "visit_expression_literal_string");
        }
        case DB::TypeIndex::Int8:
        {
            auto result = value.safeGet<Int8>();
            return ::visit_expression_literal_byte(state, static_cast<int8_t>(result));
        }
        case DB::TypeIndex::UInt8:
        {
            if (isBool(data_type))
            {
                bool result = value.safeGet<UInt8>();
                return ::visit_expression_literal_bool(state, result); /// Accepts bool
            }
            else
            {
                auto result = value.safeGet<Int16>();
                return ::visit_expression_literal_short(state, static_cast<int16_t>(result));
            }
        }
        case DB::TypeIndex::Int16:
        {
            auto result = value.safeGet<Int16>();
            return ::visit_expression_literal_short(state, static_cast<int16_t>(result));
        }
        case DB::TypeIndex::UInt16:
        {
            auto result = value.safeGet<Int32>();
            return ::visit_expression_literal_int(state, static_cast<int32_t>(result));
        }
        case DB::TypeIndex::Int32:
        {
            auto result = value.safeGet<Int32>();
            return ::visit_expression_literal_int(state, static_cast<int32_t>(result));
        }
        case DB::TypeIndex::UInt32:
        {
            auto result = value.safeGet<Int64>();
            return ::visit_expression_literal_long(state, result); /// Accepts int64
        }
        case DB::TypeIndex::Int64:
        {
            auto result = value.safeGet<Int64>();
            return ::visit_expression_literal_long(state, result); /// Accepts int64
        }
        case DB::TypeIndex::Date:
        {
            auto result = value.safeGet<Int32>();
            return ::visit_expression_literal_date(state, static_cast<int32_t>(result));
        }
        case DB::TypeIndex::Date32:
        {
            auto result = value.safeGet<Int32>();
            return ::visit_expression_literal_date(state, static_cast<int32_t>(result));
        }
        default:
        {
            return EngineIterator::VISITOR_FAILED_OR_UNSUPPORTED;
        }
    }
}

enum class Junction { And, Or };

/// Builds an AND / OR over two predicate IDs.
static uintptr_t visitJunction(
    ::KernelExpressionVisitorState * state,
    Junction junction,
    std::array<uintptr_t, 2> ids)
{
    /// The kernel consumes the IDs synchronously and does not retain the iterator.
    struct Cursor
    {
        const std::array<uintptr_t, 2> & ids;
        size_t next = 0;
    };
    Cursor cursor{ids};

    ::EngineIterator iterator
    {
        .data = &cursor,
        .get_next = [](void * data) -> const void *
        {
            auto & current = *static_cast<Cursor *>(data);
            if (current.next == current.ids.size())
                return nullptr;
            return reinterpret_cast<const void *>(current.ids[current.next++]);
        },
    };
    return junction == Junction::And
        ? ::visit_predicate_and(state, &iterator)
        : ::visit_predicate_or(state, &iterator);
}

/// Builds predicates for one column and validates every kernel ID.
struct ColumnPredicateBuilder
{
    ::KernelExpressionVisitorState * visitor_state;
    const DB::ActionsDAG::Node * column_node;
    DB::DataTypePtr column_type;

    uintptr_t compare(ComparisonVisitor visitor, Int32 day) const
    {
        /// Comparisons consume expression IDs, so register a fresh column and literal each time.
        auto column_id = assertValid(
            visitColumn(visitor_state, column_node->result_name),
            "column");
        auto literal_id = assertValid(
            visitLiteralValue(
                DB::Field(Int64(day)), column_type->getTypeId(), column_type, visitor_state),
            "date literal");
        return assertValid(visitor(visitor_state, column_id, literal_id), "date comparison");
    }

    [[nodiscard]] uintptr_t andOf(uintptr_t left, uintptr_t right) const
    {
        return junction(Junction::And, left, right, "AND");
    }

    [[nodiscard]] uintptr_t orOf(uintptr_t left, uintptr_t right) const
    {
        return junction(Junction::Or, left, right, "OR");
    }

private:
    [[nodiscard]] uintptr_t junction(
        Junction kind, uintptr_t left, uintptr_t right, std::string_view description) const
    {
        /// A zero child would end the iterator early and silently shrink the junction.
        assertValid(left, description);
        assertValid(right, description);
        return assertValid(
            visitJunction(visitor_state, kind, {left, right}), description);
    }

    uintptr_t assertValid(uintptr_t id, std::string_view description) const /// NOLINT(modernize-use-nodiscard): often called only for its side effect
    {
        if (!id || id == EngineIterator::VISITOR_FAILED_OR_UNSUPPORTED)
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "delta-kernel rejected {} predicate on column `{}`",
                description, column_node->result_name);
        return id;
    }
};

uintptr_t EngineIterator::visitComparisonOverDateConversion(
    EngineIteratorData & iterator_data,
    const DateComparison & comparison)
{
    ColumnPredicateBuilder predicates{
        iterator_data.state, comparison.column, getTypeOrNestedType(comparison.column)};

    auto compared = predicates.compare(comparison.visitor, comparison.day);
    if (!comparison.narrows_to_date)
        return compared;

    /// `Date32` -> `Date` can wrap, saturate, or throw outside the Date domain.
    /// Preserve outside-domain rows: (inside AND comparison) OR (outside AND Unknown).
    auto is_date_range = predicates.andOf(
        predicates.compare(::visit_predicate_ge, 0),
        predicates.compare(::visit_predicate_le, DATE_LUT_MAX_DAY_NUM));
    auto outside_date_range = predicates.orOf(
        predicates.compare(::visit_predicate_lt, 0),
        predicates.compare(::visit_predicate_gt, DATE_LUT_MAX_DAY_NUM));
    auto unknown_outside_range =
        predicates.andOf(outside_date_range, visitUntranslated(iterator_data));
    return predicates.orOf(
        predicates.andOf(is_date_range, compared), unknown_outside_range);
}

uintptr_t EngineIterator::getNextImpl(EngineIteratorData & iterator_data, const DB::ActionsDAG::Node * node)
{
    if (iterator_data.hasException())
    {
        LOG_TEST(iterator_data.log(), "Exception during processing, returning from getNextImpl");
        return VISITOR_FAILED_OR_UNSUPPORTED;
    }

    switch (node->type)
    {
        case DB::ActionsDAG::ActionType::FUNCTION:
        {
            const auto func_name = node->function_base->getName();
            LOG_TEST(iterator_data.log(), "Function: {}", func_name);

            if (func_name == DB::NameAnd::name)
            {
                EngineIteratorData current_iterator_data(
                        iterator_data.state,
                        node->children,
                        iterator_data.predicate);

                EngineIterator current_engine_iterator(current_iterator_data);

                return ::visit_predicate_and(iterator_data.state, &current_engine_iterator);
            }
            else if (func_name == DB::NameNot::name)
            {
                if (node->children.size() != 1)
                {
                    throw DB::Exception(
                        DB::ErrorCodes::LOGICAL_ERROR,
                        "Expected function `{}` to have 1 child node, got {}",
                        func_name, node->children.size());
                }

                if (isColumnNode(node->children[0]))
                {
                    if (!iterator_data.predicate.canReferenceColumn(node->children[0]->result_name))
                        return VISITOR_FAILED_OR_UNSUPPORTED;

                    uintptr_t column = visitColumn(iterator_data.state, node->children[0]->result_name);
                    return ::visit_predicate_not(iterator_data.state, column);
                }

                if (isFunctionNode(node->children[0]))
                {
                    EngineIteratorData current_iterator_data(
                            iterator_data.state,
                            node->children,
                            iterator_data.predicate);

                    EngineIterator current_engine_iterator(current_iterator_data);
                    auto column = ::visit_predicate_and(iterator_data.state, &current_engine_iterator);
                    return ::visit_predicate_not(iterator_data.state, column);
                }
            }
            else if (auto op = parseComparisonOperator(func_name))
            {
                if (node->children.size() != 2)
                {
                    throw DB::Exception(
                        DB::ErrorCodes::LOGICAL_ERROR,
                        "Expected function `{}` to have 2 child nodes, got {}",
                        func_name, node->children.size());
                }

                auto print_node_info = [&](const DB::ActionsDAG::Node * node_)
                {
                    LOG_TEST(getLogger("test"),
                             "Left node type: {}, result name: {}, result type: {}, "
                             "is constant: {}, column: {}, column type: {}",
                             node_->type,
                             node_->result_name,
                             node_->result_type,
                             node_->is_deterministic_constant,
                             bool(node_->column),
                             node_->column ? DB::toString(node_->column->getDataType()) : "None");
                };
                print_node_info(node->children[0]);
                print_node_info(node->children[1]);

                const DB::ActionsDAG::Node * column_node = nullptr;
                const DB::ActionsDAG::Node * literal_node = nullptr;
                if (isConstNode(node->children[0]) && isColumnNode(node->children[1]))
                {
                    literal_node = node->children[0];
                    column_node = node->children[1];
                }
                else if (isConstNode(node->children[1]) && isColumnNode(node->children[0]))
                {
                    literal_node = node->children[1];
                    column_node = node->children[0];
                }

                if (literal_node && column_node)
                {
                    if (!iterator_data.predicate.canReferenceColumn(column_node->result_name))
                        return VISITOR_FAILED_OR_UNSUPPORTED;

                    /// A Delta timestamp column never takes the non-accurate cast below,
                    /// which would truncate a literal finer than microseconds.
                    if (const auto * delta_column = iterator_data.predicate.getTimestampColumn(column_node->result_name))
                    {
                        const auto comparison = matchTimestampComparison(
                            *node, *column_node, *literal_node, *delta_column, *op, iterator_data.predicate.getContext());
                        if (!comparison)
                            return VISITOR_FAILED_OR_UNSUPPORTED;

                        uintptr_t column = visitColumn(iterator_data.state, column_node->result_name);
                        uintptr_t constant = delta_column->kind == DeltaTimestampKind::TimestampNtz
                            ? ::visit_expression_literal_timestamp_ntz(iterator_data.state, comparison->micros)
                            : ::visit_expression_literal_timestamp(iterator_data.state, comparison->micros);
                        return comparison->visitor(iterator_data.state, column, constant);
                    }

                    /// If literal node has a different type from column's,
                    /// cast it to column's type.
                    if (!column_node->result_type->equals(*literal_node->result_type))
                    {
                        auto column_name = column_node->result_type->getName();
                        auto column_type = DB::make_intrusive<DB::DataTypeString>();
                        auto column = assert_cast<const DB::ColumnConst &>(*column_type->createColumnConst(0, column_name)).getPtr();

                        /// TODO: get rid of const_cast.
                        DB::ActionsDAG & dag = const_cast<DB::ActionsDAG &>(iterator_data.predicate.getFilterDAG());

                        const auto * right_arg = &dag.addColumn(std::move(column), std::move(column_type), std::move(column_name));
                        const auto * left_arg = literal_node;

                        DB::CastDiagnostic diagnostic = {literal_node->result_name, column_node->result_name};
                        DB::ColumnWithTypeAndName left_column{nullptr, literal_node->result_type, {}};
                        auto func_base_cast = DB::createInternalCast(
                            /* from */std::move(left_column),
                            /* to */column_node->result_type,
                            DB::CastType::nonAccurate,
                            std::move(diagnostic),
                            iterator_data.predicate.getContext());

                        DB::ActionsDAG::NodeRawConstPtrs children = { left_arg, right_arg };
                        literal_node = &dag.addFunction(func_base_cast, std::move(children), {});

                        print_node_info(literal_node);
                    }

                    uintptr_t column = visitColumn(iterator_data.state, column_node->result_name);

                    const auto comparison_type_index = getTypeIndex(column_node);

                    DB::Field value = literal_node->column->getField();

                    uintptr_t constant = visitLiteralValue(
                        value,
                        comparison_type_index,
                        getTypeOrNestedType(column_node),
                        iterator_data.state);

                    if (!constant || constant == VISITOR_FAILED_OR_UNSUPPORTED)
                    {
                        LOG_TEST(iterator_data.log(), "Unsupported literal type: {}", comparison_type_index);
                        return VISITOR_FAILED_OR_UNSUPPORTED;
                    }

                    auto visitor = getComparisonVisitor(isConstNode(node->children[0]) ? mirror(*op) : *op);
                    return visitor(iterator_data.state, column, constant);
                }

                if (auto comparison = matchDateComparison(
                        node, *op, iterator_data.predicate.getFormatSettings());
                    comparison && iterator_data.predicate.canReferenceColumn(comparison->column->result_name))
                    return visitComparisonOverDateConversion(iterator_data, *comparison);
            }

            break;
        }
        default:
        {
            break;
        }
    }
    return VISITOR_FAILED_OR_UNSUPPORTED;
}

}

#endif
