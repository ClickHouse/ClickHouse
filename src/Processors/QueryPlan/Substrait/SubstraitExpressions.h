#pragma once

#include "config.h"

#if USE_SUBSTRAIT

#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/Substrait/SubstraitTypes.h>
#include <substrait/algebra.pb.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

/// How Substrait vocabulary maps to ClickHouse.
/// * Expression. The counterpart of an ActionsDAG node, computed once per row.
/// * Relation (substrait::Rel - ReadRel, FilterRel, ProjectRel). The counterpart of a query plan step.
///   A plan is a tree of relations, each consuming its input relation.
/// * Projection. The relational operation that shapes the columns (select, reorder, compute) and keeps the rows (ProjectRel).
///   Not the MergeTree feature.

namespace DB
{

/// Substrait expressions refer to input columns by position, not name. Creates the expression that reads input column `position`.
substrait::Expression makeColumnReference(size_t position);

/// A complete relation together with the schema of the columns it produces.
struct ConvertedRelation
{
    substrait::Rel rel;
    SubstraitSchema schema;
};

/// Converts ActionsDAG expressions to substrait::Expression over a fixed input schema. Used by the step converters in SubstraitSerializer.
/// When a conversion is not possible, we fail with the blocking reason instead of approximating.
///
/// ClickHouse widens arithmetic results (`plus(Int32, Int32)` -> `Int64`) but Substrait doesn't, so we cast the arguments to CH result type.
/// Unsigned arguments cannot widen for now (https://github.com/substrait-io/substrait/issues/1289).
class SubstraitExpressionConverter
{
public:
    SubstraitExpressionConverter(
        const SubstraitSchema & input_schema_, SubstraitPlanExtensions & extensions_, size_t & expression_nodes_left_)
        : input_schema(input_schema_)
        , extensions(extensions_)
        , expression_nodes_left(expression_nodes_left_)
    {
    }

    /// Pairs the `inputs` of a DAG with the columns they read and returns the positions of the columns that no input reads.
    /// `first_position` is where the first column of `header` sits among the input columns. It is 0, except for the right side of a join.
    VectorWithMemoryTracking<size_t>
    bindInputs(const ActionsDAG::NodeRawConstPtrs & inputs, const Block & header, size_t first_position = 0);

    /// The same for inputs with known positions: `inputs[i]` reads column `i`, or is nullptr when no input reads it.
    void bindInputsByPosition(const ActionsDAG::NodeRawConstPtrs & inputs, size_t first_position = 0);

    /// Puts a projection on top of `child` that returns the computed `outputs` first, then the untouched `child` columns at `passing_by`.
    /// If nothing would change, as with a rename, it makes no projection and returns `child` as is.
    SubstraitResult<ConvertedRelation> convertProjection(
        const ActionsDAG::NodeRawConstPtrs & outputs, const VectorWithMemoryTracking<size_t> & passing_by, substrait::Rel child);

    /// Converts boolean conditions and combines them with `and`.
    SubstraitResult<substrait::Expression> convertConjunction(const VectorWithMemoryTracking<const ActionsDAG::Node *> & nodes);

private:
    /// One converted expression, the type it emitted, and the DAG node it came from.
    struct ConvertedExpression
    {
        substrait::Expression expression;
        SubstraitType type;
        const ActionsDAG::Node * node = nullptr;
    };

    SubstraitResult<ConvertedExpression> convert(const ActionsDAG::Node & node);
    SubstraitResult<ConvertedExpression> convertNodeImpl(const ActionsDAG::Node & node);
    SubstraitResult<ConvertedExpression> convertFunction(const ActionsDAG::Node & node);

    /// Converts a function argument. A constant gets only its type here, its literal comes from `encodeConstantArgument`.
    SubstraitResult<ConvertedExpression> convertArgument(const ActionsDAG::Node & node);

    /// Writes the literal of a constant argument once, in the kind `desired` if given.
    SubstraitResult<void> encodeConstantArgument(ConvertedExpression & arg, std::optional<SubstraitType::Kind> desired);

    /// Casts a non-constant `arg` to the kind `desired`. Only lossless casts are allowed (signed int or float widening).
    SubstraitResult<void> coerceArgument(ConvertedExpression & arg, SubstraitType::Kind desired);

    /// Raises a signed result type to the widest argument as Substrait arithmetic is same-type (`Int64 % UInt8` is Int16 in ClickHouse).
    static SubstraitType::Kind
    raiseToWidestArgument(SubstraitType::Kind result, const VectorWithMemoryTracking<ConvertedExpression> & args);

    /// The widest type among the non-constant arguments. Substrait compares only equal types, so every argument is brought to it.
    static SubstraitType::Kind pickCommonType(const VectorWithMemoryTracking<ConvertedExpression> & args);

    const SubstraitSchema & input_schema;

    /// The per-plan registry. Conversion adds declarations to it, the plan serializer owns it.
    SubstraitPlanExtensions & extensions;

    /// The column that each INPUT node reads. Two columns can have the same name, so the key is the node.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> input_positions;

    /// How many more expression nodes the plan can hold.
    size_t & expression_nodes_left;
};

/// `is_nan` over input column `position`, which has the float `type`.
substrait::Expression makeIsNan(size_t position, const SubstraitType & type, SubstraitPlanExtensions & extensions);

}

#endif
