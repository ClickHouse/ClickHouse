#include <base/pathToString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Access/Common/AccessFlags.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Common/filesystemHelpers.h>
#include <filesystem>
#include <Functions/FunctionHelpers.h>
#include <Core/ColumnWithTypeAndName.h>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int DATABASE_ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
}


/// A function to read file as a string.
class FunctionFile final : public IFunction
{
public:
    static constexpr auto name = "file";
    static FunctionPtr create(ContextPtr context)
    {
        auto function = std::make_shared<FunctionFile>(context);

        if (context && context->isAnalyzingBackgroundExpressions())
        {
            /// A user without access to files gets `ACCESS_DENIED`, so the error does not depend on where the function is used.
            function->checkAccessOnBuild();
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Function `file` cannot be used in expressions executed in the background: mutations, keys, TTL, skip indexes and projections");
        }

        return function;
    }

    explicit FunctionFile(const ContextPtr & context)
    {
        if (context && context->getApplicationType() != Context::ApplicationType::LOCAL)
            access_check.emplace(context);
    }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] String getName() const override { return name; }

    void checkAccessOnBuild() const override
    {
        if (access_check)
            access_check->check(AccessType::READ, toStringSource(AccessTypeObjects::Source::FILE));
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String, NULL) -> Nullable(String) OR (String, [const String]) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const ColumnPtr column = arguments[0].column;
        const ColumnString * column_src = checkAndGetColumn<ColumnString>(column.get());
        if (!column_src)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of argument of function {}", arguments[0].column->getName(), getName());

        String default_result;

        ColumnUInt8::MutablePtr col_null_map_to;
        ColumnUInt8::Container * vec_null_map_to [[maybe_unused]] = nullptr;

        if (arguments.size() == 2)
        {
            if (result_type->isNullable())
            {
                col_null_map_to = ColumnUInt8::create(input_rows_count, false);
                vec_null_map_to = &col_null_map_to->getData();
            }
            else
            {
                const auto & default_column = arguments[1].column;
                const ColumnConst * default_col = checkAndGetColumn<ColumnConst>(default_column.get());

                if (!default_col)
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}",
                        arguments[1].column->getName(), getName());

                default_result = default_col->getValue<String>();
            }
        }

        auto result = ColumnString::create();
        auto & res_chars = result->getChars();
        auto & res_offsets = result->getOffsets();

        res_offsets.resize(input_rows_count);

        const auto & context = Context::getGlobalContextInstance();
        fs::path user_files_absolute_path = fs::canonical(pathFromString(context->getUserFilesPath()));
        std::string user_files_absolute_path_string = pathToGenericString(user_files_absolute_path);

        // If run in Local mode, no need for path checking.
        bool need_check = context->getApplicationType() != Context::ApplicationType::LOCAL;

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            std::string_view filename = column_src->getDataAt(row);
            fs::path file_path = pathFromString(filename);

            if (file_path.is_relative())
                file_path = user_files_absolute_path / file_path;

            /// Do not use fs::canonical or fs::weakly_canonical.
            /// Otherwise it will not allow to work with symlinks in `user_files_path` directory.
            file_path = fs::absolute(file_path).lexically_normal();

            try
            {
                if (need_check && !fileOrSymlinkPathStartsWith(pathToGenericString(file_path), user_files_absolute_path_string))
                    throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "File is not inside {}", pathToGenericString(user_files_absolute_path));

                ReadBufferFromFile in(pathToGenericString(file_path));
                auto out = WriteBufferFromVector<ColumnString::Chars>(res_chars, AppendModeTag{});
                copyData(in, out);
            }
            catch (...)
            {
                if (arguments.size() == 1)
                    throw;

                if (vec_null_map_to)
                    (*vec_null_map_to)[row] = true;
                else
                    res_chars.insert(default_result.data(), default_result.data() + default_result.size());
            }

            res_offsets[row] = res_chars.size();
        }

        if (vec_null_map_to)
            return ColumnNullable::create(std::move(result), std::move(col_null_map_to));

        return result;
    }

private:
    /// Not set for `clickhouse-local` and for the creation without a context.
    std::optional<FunctionAccessCheck> access_check;
};


REGISTER_FUNCTION(File)
{
    FunctionDocumentation::Description description = R"(
Reads a file as a string and loads the data into the specified column.
The file content is not interpreted.

Also see the [`file`](/reference/functions/table-functions/file) table function.
        )";
    FunctionDocumentation::Syntax syntax = "file(path[, default])";
    FunctionDocumentation::Arguments arguments = {
        {"path", "The path of the file relative to the `user_files_path`. Supports wildcards `*`, `**`, `?`, `{abc,def}` and `{N..M}` where `N`, `M` are numbers and `'abc', 'def'` are strings.", {"String"}},
        {"default", "The value returned if the file does not exist or cannot be accessed.", {"String", "NULL"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the file content as a string.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {
            "Insert files into a table",
            R"(
INSERT INTO FUNCTION file('a.txt', 'RawBLOB') SELECT 'Hello' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file('b.txt', 'RawBLOB') SELECT 'World!' SETTINGS engine_file_truncate_on_insert = 1;

CREATE TABLE data (a String, b String) ENGINE = Memory;
INSERT INTO data SELECT file('a.txt'), file('b.txt');

SELECT * FROM data;
            )",
            R"(
┌─a─────┬─b──────┐
│ Hello │ World! │
└───────┴────────┘
            )"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 3};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionFile>(documentation);
}

}
