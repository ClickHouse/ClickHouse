#pragma once

#include <TableFunctions/ITableFunction.h>
#include <Core/Names.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST_fwd.h>

#include <Storages/checkAndGetLiteralArgument.h>
#include <Interpreters/evaluateConstantExpression.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

class ColumnsDescription;
class Context;

/*
 * function(source, [format, structure, compression_method]) - creates a temporary storage from formatted source
 */
class ITableFunctionFileLike : public ITableFunction
{
public:
    static constexpr auto max_number_of_arguments = 4;
    static constexpr auto signature = " - filename\n"
                                      " - filename, format\n"
                                      " - filename, format, structure\n"
                                      " - filename, format, structure, compression_method\n";
    virtual String getSignature() const
    {
        return signature;
    }

    bool needStructureHint() const override { return structure == "auto"; }

    void setStructureHint(const ColumnsDescription & structure_hint_) override { structure_hint = structure_hint_; }

    /// `StorageFile`, `StorageURL` and the storages of the functions that `url` delegates to read subcolumns, and building them
    /// may read the source.
    std::optional<bool> storageSupportsSubcolumns() const override { return true; }

    bool supportsReadingSubsetOfColumns(const ContextPtr & context) override;

    NameSet getVirtualsToCheckBeforeUsingStructureHint() const override;

    static size_t getMaxNumberOfArguments() { return max_number_of_arguments; }

    static void updateStructureAndFormatArgumentsIfNeeded(ASTs & args, const String & structure, const String & format, const ContextPtr & context, bool with_structure)
    {
        if (args.empty() || args.size() > getMaxNumberOfArguments())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Expected 1 to {} arguments in table function, got {}", getMaxNumberOfArguments(), args.size());

        auto format_literal = make_intrusive<ASTLiteral>(format);
        auto structure_literal = make_intrusive<ASTLiteral>(structure);

        for (auto & arg : args)
            arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

        /// f(filename)
        if (args.size() == 1)
        {
            args.push_back(format_literal);
            if (with_structure)
                args.push_back(structure_literal);
        }
        /// f(filename, format)
        else if (args.size() == 2)
        {
            if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
                args.back() = format_literal;
            if (with_structure)
                args.push_back(structure_literal);
        }
        /// f(filename, format, structure) or f(filename, format, structure, compression) or f(filename, format, compression)
        else if (args.size() >= 3)
        {
            if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
                args[1] = format_literal;
            if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
                args[2] = structure_literal;
        }
    }

protected:

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;
    virtual void parseArgumentsImpl(ASTs & args, const ContextPtr & context);

    virtual void parseFirstArguments(const ASTPtr & arg, const ContextPtr & context);
    virtual std::optional<String> tryGetFormatFromFirstArgument();

    /// Protected (rather than private) so that wrappers like TableFunctionURL can fall back to the
    /// default file-like behavior when they do not dispatch to another engine.
    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    String filename;
    String format = "auto";
    String structure = "auto";
    String compression_method = "auto";
    ColumnsDescription structure_hint;

private:
    /// `cached_columns` are the columns of the table for `CREATE TABLE ... AS f(...)`, else empty. Such a table is read under
    /// the grants on the table instead of the grants on the source, which only an ad-hoc call of the function is checked against.
    virtual StoragePtr getStorage(
        const String & source, const String & format, const ColumnsDescription & columns, ContextPtr global_context,
        const std::string & table_name, const String & compression_method, bool is_insert_query, const ColumnsDescription & cached_columns) const = 0;

    bool hasStaticStructure() const override { return structure != "auto"; }
};

}
