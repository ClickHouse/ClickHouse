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
}

namespace
{

/// `__jsonWithSource(object, text)`: a value of a JSON type with the source made of the object (a value of the same type
/// without the source) and the text. A constant with the source is sent to remote servers this way, because its text is
/// not always what parsing gives its object. The text is not checked, as in `Native` input.
class FunctionJSONWithSource final : public IFunction
{
public:
    static constexpr auto name = "__jsonWithSource";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionJSONWithSource>(); }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 2; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    bool useDefaultImplementationForConstants() const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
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

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t) const override
    {
        auto object_column = arguments[0].column->convertToFullColumnIfConst();
        const auto & object = assert_cast<const ColumnObject &>(*object_column);

        UnorderedMapWithMemoryTracking<String, ColumnPtr> typed_paths;
        typed_paths.reserve(object.getTypedPaths().size());
        for (const auto & [path, column] : object.getTypedPaths())
            typed_paths[path] = column;

        UnorderedMapWithMemoryTracking<String, ColumnPtr> dynamic_paths;
        dynamic_paths.reserve(object.getDynamicPaths().size());
        for (const auto & [path, column] : object.getDynamicPaths())
            dynamic_paths[path] = column;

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
