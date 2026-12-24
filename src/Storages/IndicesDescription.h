#pragma once

#include <base/types.h>

#include <vector>
#include <Core/Field.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Common/NamePrompter.h>

constexpr auto IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX = "auto_minmax_index_";
constexpr auto TEXT_INDEX_NAME = "text";

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
class ASTIndexDeclaration;

/// Description of non-primary index for Storage
struct IndexDescription
{
    /// Definition AST of index
    ASTPtr definition_ast;

    /// List of expressions for index calculation
    ASTPtr expression_list_ast;

    /// Index name
    String name;

    /// Index type (minmax, set, bloom filter, etc.)
    String type;

    /// Prepared expressions for index calculations
    ExpressionActionsPtr expression;

    /// Index arguments, for example probability for bloom filter.
    /// Stored as ASTExpressionList with children being ASTLiteral or ASTIdentifier nodes.
    ASTPtr arguments;

    /// Names of index columns (not to be confused with required columns)
    Names column_names;

    /// Data types of index columns
    DataTypes data_types;

    /// Sample block with index columns. (NOTE: columns in block are empty, but not nullptr)
    Block sample_block;

    /// Index granularity, make sense for skip indices
    size_t granularity{};

    /// Condition of a partial index (`WHERE` clause): only rows satisfying it are indexed. Null if absent.
    ASTPtr where_ast;
    ExpressionActionsPtr where_expression;
    String where_column_name;
    /// The indexed expressions, analysed like the condition. The writer runs them only on the rows the condition selects.
    ExpressionActionsPtr selected_rows_expression;
    /// `queryConditionCacheSettingsSalt` of the settings the condition's functions were built with: they decide
    /// what the condition evaluated to when the index was written, and the name and types of a function do not.
    UInt64 where_settings_salt = 0;
    /// Identity of the condition: its AST and the settings above. Parts of a partial index are written with a
    /// marker that holds it, so granules built for another condition are never read as this one's.
    UInt128 where_identity = 0;
    /// The time zone the condition was analysed in. Constants of the condition are folded during the analysis, and
    /// a function such as `toDateTime` folds differently under another zone, so the condition can be matched
    /// only by a query that is analysed in the same zone.
    String where_timezone;
    /// True if neither the settings salt nor the time zone above can change what the condition and the indexed
    /// expressions evaluate to.
    bool where_is_session_independent = false;

    /// True if index is created implicitly using settings:
    /// add_minmax_index_for_numeric_columns, add_minmax_index_for_string_columns, or add_minmax_index_for_temporal_columns
    bool is_implicitly_created{};

    /// This is here for compatibility reasons. Prior to 26.1 index filenames weren't escaped, which could lead to issues with some
    /// characters in index names producing broken parts. We have this flag to maintain compatibility and be able to load older indices
    /// (if using the `escape_index_filenames`).
    bool escape_filenames{};

    /// Parse index from definition AST.
    /// `validate_expressions` enables the checks that only fresh user input (`CREATE TABLE`,
    /// `ALTER TABLE ... ADD INDEX`) has to pass. Metadata read back from disk is loaded without them,
    /// so a table created before a check existed keeps loading - see `initExpressionInfo`.
    static IndexDescription getIndexFromAST(
        const ASTPtr & definition_ast,
        const ColumnsDescription & columns,
        bool is_implicitly_created,
        bool escape_filenames,
        ContextPtr context,
        bool validate_expressions);

    /// The expression list `getIndexFromAST` would compile for `definition_ast`, with SQL UDFs and
    /// `ALIAS` columns expanded, but without analyzing it - so it neither builds sets nor reads tables.
    /// Returns `nullptr` if the definition has no expression.
    static ASTPtr getExpandedExpressionList(const ASTPtr & definition_ast, const ColumnsDescription & columns, ContextPtr context);

    IndexDescription() = default;

    /// We need custom copy constructors because we don't want
    /// unintentionaly share AST variables and modify them.
    IndexDescription(const IndexDescription & other);
    IndexDescription & operator=(const IndexDescription & other);

    /// Recalculate index with new columns because index expression may change
    /// if something change in columns.
    void recalculateWithNewColumns(const ColumnsDescription & new_columns, ContextPtr context);

    [[nodiscard]] bool isImplicitlyCreated() const { return is_implicitly_created; }

    void initExpressionInfo(ASTPtr index_expression, const ColumnsDescription & columns, ContextPtr context, bool validate_expressions);

    [[nodiscard]] bool isSimpleSingleColumnIndex() const;

    /// Columns needed to calculate the index, including the ones of its `WHERE` condition.
    [[nodiscard]] Names getRequiredColumns() const;
};

/// Analyses the indexed expression and the `WHERE` condition of a partial index with the permissions of `context`. `getIndexFromAST`
/// analyses them with the privileges of the server, so call this first, where a user declares the index: they must not reach what
/// they can't access (for example `hasColumnInTable` of a protected table). Stored metadata is not re-checked.
/// Whether a skip index of this type can have a `WHERE` condition (be a partial index).
bool skipIndexTypeSupportsWhere(const String & index_type);

void checkPartialIndexConditionAsUser(const ASTPtr & definition_ast, const ColumnsDescription & columns, const ContextPtr & context);

/// Checks that the functions referenced by the text index preprocessor and postprocessor expressions
/// may run with the permissions of `context`, and that they read no table, set or dictionary. Call only
/// where a user declares an index, on the node they submitted it to; elsewhere these resolve under the
/// global context, and stored metadata is not re-checked.
void checkTextIndexPreAndPostProcessorPermissions(const IndexDescription & index, const ContextPtr & context);

/// Refuses a transform when the other hosts of an `ON CLUSTER` query do not run it as the initiator.
void rejectTextIndexTransformWithoutInitiatorUser(const ASTIndexDeclaration & declaration);
void rejectTextIndexTransformWithoutInitiatorUser(const IndexDescription & index);

/// Refuses a partial index condition that the hosts of an `ON CLUSTER` query would resolve without the user.
void rejectPartialIndexConditionWithoutInitiatorUser(const ASTPtr & definition_ast);

/// Whether the declaration is a text index with a `preprocessor` or a `postprocessor` argument.
bool hasTextIndexPreOrPostProcessor(const ASTIndexDeclaration & declaration);
bool hasTextIndexPreOrPostProcessor(const IndexDescription & index);

/// All secondary indices in storage
struct IndicesDescription : public std::vector<IndexDescription>, IHints<>
{
    /// Index with name exists
    [[nodiscard]] bool has(const String & name) const;
    /// Get index by name; throws if not found
    [[nodiscard]] const IndexDescription & getByName(const String & name) const;
    /// Index with type exists
    [[nodiscard]] bool hasType(const String & type) const;

    /// Convert description to string. Includes only explicitly created indices
    [[nodiscard]] String explicitToString() const;

    /// Convert description to string. Includes all indices.
    /// It should only used for compatibility or debugging. Otherwise prefer explicitToString()
    [[nodiscard]] String allToString() const;

    /// Parse description from string
    static IndicesDescription
    parse(const String & str, const ColumnsDescription & columns, bool escape_index_filenames, ContextPtr context);

    /// Return common expression for all stored indices
    [[nodiscard]] ExpressionActionsPtr getSingleExpressionForIndices(const ColumnsDescription & columns, ContextPtr context) const;

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override;
};

/// Extract Field value from an index argument AST node.
/// ASTLiteral yields its value; ASTIdentifier yields its name as a String.
Field getFieldFromIndexArgumentAST(const ASTPtr & ast);

/// Convert all children of an index arguments AST (ASTExpressionList) to a FieldVector.
FieldVector getFieldsFromIndexArgumentsAST(const ASTPtr & arguments);

ASTPtr createImplicitMinMaxIndexAST(const String & column_name);
IndexDescription createImplicitMinMaxIndexDescription(
    const String & column_name, const ColumnsDescription & columns, bool escape_index_filenames, ContextPtr context);
}
