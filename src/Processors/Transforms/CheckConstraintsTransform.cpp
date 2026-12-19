#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Processors/Transforms/CheckConstraintsTransform.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/FieldVisitorToString.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <Common/UTF8Helpers.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/ConstraintsDescription.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>

#include <algorithm>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int VIOLATED_CONSTRAINT;
    extern const int UNSUPPORTED_METHOD;
}

namespace
{

/// TODO: analyze constraints with the analyzer and pass the restriction as an argument.
ContextPtr makeStoredDefinitionContext(const ContextPtr & context)
{
    if (!context->isCompoundTableIdentifierQualificationAllowed())
        return context;
    auto copy = Context::createCopy(context);
    copy->setAllowCompoundTableIdentifierQualification(false);
    return copy;
}

/// A position selects a physical input from the original chunk. An empty entry
/// keeps that check on the shared block, in the original evaluation order.
VectorWithMemoryTracking<std::optional<size_t>> getIndependentInputPositions(
    const Block & header, const ASTs & constraints, const ConstraintsExpressions & expressions)
{
    if (expressions.size() < 2 || !header.columns() || header.getIndexByName().size() != header.columns())
        return {};

    if (std::ranges::none_of(constraints, [](const ASTPtr & ast) { return ast->as<ASTConstraintDeclaration &>().from_local_type; }))
        return {};

    VectorWithMemoryTracking<std::optional<size_t>> positions(expressions.size());
    UnorderedMapWithMemoryTracking<std::string_view, size_t> first_producer;
    first_producer.reserve(expressions.size());
    for (size_t i = 0; i < expressions.size(); ++i)
    {
        const auto & dag = expressions[i]->getActionsDAG();
        const auto & inputs = dag.getInputs();
        const auto & outputs = dag.getOutputs();
        const auto & declaration = constraints[i]->as<const ASTConstraintDeclaration &>();

        /// An expanded expression such as `untuple(t)` may read another column
        /// under its original name. Preserve the entire block for that lookup.
        if (dag.hasArrayJoin() || outputs.empty() || outputs.front()->result_name != declaration.expr->getColumnName())
            return {};

        if (declaration.from_local_type && inputs.size() == 1 && outputs.size() == 2 && outputs.back() == inputs.front())
        {
            positions[i] = header.findPositionByName(inputs.front()->result_name);
            if (!positions[i])
                return {};
        }
        else
        {
            /// Shared checks may reorder physical columns, but must preserve them.
            for (const auto * input : inputs)
                if (!header.has(input->result_name) || !expressions[i]->getSampleBlock().has(input->result_name))
                    return {};
        }

        for (const auto * output : outputs)
        {
            if (output->type == ActionsDAG::ActionType::INPUT)
                continue;
            const auto & name = output->result_name;
            if (header.has(name))
                return {};

            /// Keep all producers of a repeated name together for Block::insert
            /// to check types and constant values. Other checks remain independent.
            auto [it, inserted] = first_producer.emplace(name, i);
            if (!inserted)
            {
                positions[it->second].reset();
                positions[i].reset();
            }
        }
    }
    return positions;
}

}

CheckConstraintsTransform::CheckConstraintsTransform(
    const StorageID & table_id_,
    SharedHeader header,
    const ConstraintsDescription & constraints_,
    ContextPtr context_)
    : ExceptionKeepingTransform(header, header)
    , table_id(table_id_)
    , constraints_to_check(constraints_.filterConstraints(ConstraintsDescription::ConstraintType::CHECK))
    /// Constraints are stored SQL: read table names in them as written.
    , context(makeStoredDefinitionContext(context_))
    , expressions(constraints_.getExpressions(context, header->getNamesAndTypesList()))
    , independent_input_positions(getIndependentInputPositions(*header, constraints_to_check, expressions))
{
}


void CheckConstraintsTransform::onCancel() noexcept
{
    ExceptionKeepingTransform::onCancel();

    /// A `CHECK` constraint can contain an arbitrarily long-running function, so cancellation has
    /// to reach the function that is being evaluated right now.
    for (const auto & expression : expressions)
        for (const auto & node : expression->getNodes())
            if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
                node.function->cancelExecution();
}


void CheckConstraintsTransform::onConsume(Chunk chunk)
{
    if (chunk.getNumRows() > 0)
    {
        /// The task could have been dispatched before the cancellation and picked up after it.
        /// There is nothing to check for a query that is not going to write anything.
        if (isCancelled())
        {
            cur_chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
            return;
        }

        if (rows_written == 0)
            for (const auto & expression : expressions)
                VirtualColumnUtils::buildSetsForDAG(expression->getActionsDAG(), context);

        const auto & header = getInputPort().getHeader();
        const bool can_project = !independent_input_positions.empty() && chunk.getColumns().size() == header.columns();
        std::optional<Block> shared;
        for (size_t i = 0; i < expressions.size(); ++i)
        {
            /// A cancellation could have landed while the previous constraint was being validated.
            /// `ExpressionActions::execute` polls the cancellation flag only after its first action,
            /// so without this guard the next constraint would still evaluate one whole action, and
            /// that action can be an arbitrarily long-running function.
            if (isCancelled())
            {
                cur_chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
                return;
            }

            /// Avoid carrying all columns and all previous `CHECK` results through every expression.
            Block projected;
            const bool independent = can_project && independent_input_positions[i].has_value();
            if (independent)
            {
                const auto position = *independent_input_positions[i];
                const auto & column = header.getByPosition(position);
                projected.insert({chunk.getColumns()[position], column.type, column.name});
            }
            else if (!shared)
                shared.emplace(header.cloneWithColumns(chunk.getColumns()));

            Block & block_to_calculate = independent ? projected : *shared;
            const auto & constraint_expr = expressions[i];
            constraint_expr->execute(block_to_calculate, false, false, &getCancellationFlag());

            /// `execute` stops between actions when cancelled, so the result column of the
            /// constraint is not necessarily there any more.
            if (isCancelled())
            {
                cur_chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
                return;
            }

            auto * constraint_ptr = constraints_to_check[i]->as<ASTConstraintDeclaration>();

            const auto & res_column = independent
                ? projected.getByName(constraint_expr->getActionsDAG().getOutputs().front()->result_name)
                : shared->getByName(constraint_ptr->expr->getColumnName());

            auto result_type = removeNullable(removeLowCardinality(res_column.type));

            if (!isUInt8(result_type))
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Constraint {} does not return a value of type UInt8",
                    backQuote(constraint_ptr->name));

            auto result_column = res_column.column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();

            /// A constraint is checked row by row: the result is scanned for the first value that is not
            /// 1, and the block's own columns are then read at that index to report the offending row. So
            /// the result has to have exactly as many values as the block has rows. `arrayJoin` is the one
            /// thing that breaks this, and it is rejected when a constraint is declared - but a constraint
            /// stored before that check existed still loads, so the size is verified here rather than
            /// trusted, and a read past the end of a block column is reported instead of performed.
            if (result_column->size() != chunk.getNumRows())
                throw Exception(
                    ErrorCodes::UNSUPPORTED_METHOD,
                    "Constraint {} for table {} returned {} values for a block of {} rows. Expression: ({}). "
                    "An expression that changes the number of rows, such as `arrayJoin`, cannot be checked "
                    "as a constraint; drop the constraint to be able to insert into the table",
                    backQuote(constraint_ptr->name),
                    table_id.getNameForLogs(),
                    result_column->size(),
                    chunk.getNumRows(),
                    constraint_ptr->expr->formatForErrorMessage());

            if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(&*result_column))
            {
                const auto & nested_column = column_nullable->getNestedColumnPtr();

                /// Check if constraint value is nullable
                auto null_map_data = column_nullable->tryGetNullMapData();
                bool null_map_contains_null = null_map_data
                    && !memoryIsZero(null_map_data->data(), 0, null_map_data->size() * sizeof(UInt8));

                if (null_map_contains_null)
                    throw Exception(
                        ErrorCodes::VIOLATED_CONSTRAINT,
                        "Constraint {} for table {} is violated. Expression: ({})."\
                        "Constraint expression returns nullable column that contains null value",
                        backQuote(constraint_ptr->name),
                        table_id.getNameForLogs(),
                        constraint_ptr->expr->formatForErrorMessage());

                result_column = nested_column;
            }

            const ColumnUInt8 & res_column_uint8 = assert_cast<const ColumnUInt8 &>(*result_column);

            const UInt8 * res_data = res_column_uint8.getData().data();
            size_t size = res_column_uint8.size();

            /// Is violated.
            if (!memoryIsByte(res_data, 0, size, 1))
            {
                size_t row_idx = 0;
                for (; row_idx < size; ++row_idx)
                    if (res_data[row_idx] != 1)
                        break;

                Names related_columns = constraint_expr->getRequiredColumns();

                bool first = true;
                String column_values_msg;
                constexpr size_t approx_bytes_for_col = 32;
                column_values_msg.reserve(approx_bytes_for_col * related_columns.size());
                for (const auto & name : related_columns)
                {
                    const IColumn & column = *chunk.getColumns()[getInputPort().getHeader().getPositionByName(name)];
                    chassert(row_idx < column.size());

                    if (!first)
                        column_values_msg.append(", ");
                    column_values_msg.append(backQuoteIfNeed(name));
                    column_values_msg.append(" = ");

                    String value = applyVisitor(FieldVisitorToString(), column[row_idx]);
                    /// Limit the length, as we don't want too long exception messages.
                    static constexpr size_t max_value_length = 100;
                    size_t value_max_bytes = UTF8::computeBytesBeforeWidth(
                        reinterpret_cast<const UInt8 *>(value.data()), value.size(), 0, max_value_length);
                    if (value_max_bytes < value.size())
                    {
                        value.resize(value_max_bytes);
                        value.append("…");
                        /// Cosmetics.
                        if (value.starts_with("'"))
                            value.append("'");
                    }

                    column_values_msg.append(value);
                    first = false;
                }

                throw Exception(
                    ErrorCodes::VIOLATED_CONSTRAINT,
                    "Constraint {} for table {} is violated at row {}. Expression: ({}). Column values: {}",
                    backQuote(constraint_ptr->name),
                    table_id.getNameForLogs(),
                    rows_written + row_idx + 1,
                    constraint_ptr->expr->formatForErrorMessage(),
                    column_values_msg);
            }
        }
    }

    rows_written += chunk.getNumRows();
    cur_chunk = std::move(chunk);
}

}
