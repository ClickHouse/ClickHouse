#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeObject.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Common/FunctionDocumentation.h>
#include <Common/UnorderedMapWithMemoryTracking.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int INCORRECT_DATA;
}

namespace
{

[[noreturn]] void throwPathIsReservedForSource(std::string_view path)
{
    throw Exception(
        ErrorCodes::INCORRECT_DATA,
        "Path '{}' is not allowed in JSON types with 'with_source=1' because the name '{}' and paths nested in it are reserved for the subcolumn with JSON source",
        path,
        DataTypeObject::SOURCE_SUBCOLUMN_NAME);
}

/// `__jsonWithSource(object, text)`: a value of a JSON type with the source made of the object (a value of the same type
/// without the source) and the text. A constant with the source is sent to remote servers this way, because its text is
/// not always what parsing gives its object. The text is not checked, as in `Native` input.
class FunctionJSONWithSource final : public IFunction
{
public:
    static constexpr auto name = "__jsonWithSource";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionJSONWithSource>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto * object_type = typeid_cast<const DataTypeObject *>(arguments[0].get());
        if (!object_type || object_type->getSchemaFormat() != DataTypeObject::SchemaFormat::JSON || object_type->hasSource())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The first argument of function {} must be of a JSON type without the source, got {}",
                getName(),
                arguments[0]->getName());

        if (!isString(arguments[1]))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The second argument of function {} must be String, got {}", getName(), arguments[1]->getName());

        return object_type->getTypeWithSource(true);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t) const override
    {
        auto object_column = arguments[0].column->convertToFullColumnIfConst();
        const auto & object = assert_cast<const ColumnObject &>(*object_column);

        UnorderedMapWithMemoryTracking<String, ColumnPtr> typed_paths;
        typed_paths.reserve(object.getTypedPaths().size());
        for (const auto & [path, column] : object.getTypedPaths())
            typed_paths[path] = column;

        /// The paths of the source subcolumn are reserved, as in the parser: a path with a value is rejected, and a dynamic
        /// path with only NULLs (e.g. after a filter) is dropped.
        UnorderedMapWithMemoryTracking<String, ColumnPtr> dynamic_paths;
        dynamic_paths.reserve(object.getDynamicPaths().size());
        for (const auto & [path, column] : object.getDynamicPaths())
        {
            if (DataTypeObject::isSourceSubcolumnPath(path))
            {
                for (size_t i = 0; i != column->size(); ++i)
                {
                    if (!column->isNullAt(i))
                        throwPathIsReservedForSource(path);
                }
                continue;
            }
            dynamic_paths[path] = column;
        }

        const auto [shared_data_paths, _] = object.getSharedDataPathsAndValues();
        for (size_t i = 0; i != shared_data_paths->size(); ++i)
        {
            if (DataTypeObject::isSourceSubcolumnPath(shared_data_paths->getDataAt(i)))
                throwPathIsReservedForSource(shared_data_paths->getDataAt(i));
        }

        return ColumnObject::create(
            typed_paths,
            dynamic_paths,
            object.getSharedDataPtr(),
            object.getMaxDynamicPaths(),
            object.getMaxDynamicPathsUpperBound(),
            object.getGlobalMaxDynamicPaths(),
            object.getMaxDynamicTypes(),
            object.getStatistics(),
            result_type,
            arguments[1].column->convertToFullColumnIfConst());
    }
};

}

REGISTER_FUNCTION(JSONWithSource)
{
    factory.registerFunction<FunctionJSONWithSource>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS, FunctionFactory::Case::Sensitive);
}

}
