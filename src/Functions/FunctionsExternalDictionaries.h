#pragma once

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/MaskOperations.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnFunction.h>
#include <Functions/FunctionFactory.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>

#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/castColumn.h>

#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <base/range.h>
#include <base/defines.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int UNSUPPORTED_METHOD;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_COLUMN;
    extern const int TYPE_MISMATCH;
}

/// The range value passed to `dictGet`/`dictHas` for a `range_hashed` dictionary is cast to the
/// dictionary's range type before the lookup (see `RangeHashedDictionary::getColumn`). The accepted
/// classes mirror the range types that `range_hashed`/`complex_key_range_hashed` itself accepts (see
/// `impl::callOnRangeType`): integer-represented types (integers, `Date`/`DateTime`, `Enum`),
/// floating point, `DateTime64` and `Decimal`. `DateTime64` and `Decimal` are not "represented by
/// integer", so they must be checked explicitly; otherwise such an argument would be rejected even
/// though it is a valid range type.
inline bool isValidRangeArgumentType(const DataTypePtr & range_col_type)
{
    /// The type class must be checked before the in-memory size: variable-size types such as
    /// `String` have no fixed value size and would make `getSizeOfValueInMemory` throw a
    /// `LOGICAL_ERROR` instead of producing the intended `ILLEGAL_COLUMN` message below.
    if (!(range_col_type->isValueRepresentedByInteger()
          || isFloat(range_col_type)
          || isDateTime64(range_col_type)
          || isDecimal(range_col_type)))
        return false;

    /// A range cannot be of a type of more than 256 bits, see `DictionaryStructure::parseRangeConfiguration`.
    return range_col_type->getSizeOfValueInMemory() <= sizeof(Int256);
}


/** Functions that use plug-ins (external) dictionaries_loader.
  *
  * Get the value of the attribute of the specified type.
  *     dictGetType(dictionary, attribute, id),
  *         Type - placeholder for the type name, any numeric and string types are currently supported.
  *        The type must match the actual attribute type with which it was declared in the dictionary structure.
  *
  * Get an array of identifiers, consisting of the source and parents chain.
  *  dictGetHierarchy(dictionary, id).
  *
  * Is the first identifier the child of the second.
  *  dictIsIn(dictionary, child_id, parent_id).
  */


class FunctionDictHelper
{
public:
    explicit FunctionDictHelper(ContextPtr context_) : context(context_) {}

    [[nodiscard]] const ContextPtr & getContext() const { return context; }

    std::shared_ptr<const IDictionary> getDictionary(const String & dictionary_name)
    {
        /// Check access before loading the dictionary, because loading contacts the dictionary source,
        /// and load the dictionary that passed the check.
        const auto & external_loader = context->getExternalDictionariesLoader();
        return external_loader.getDictionary(external_loader.resolveDictionaryCheckingAccess(dictionary_name, context), context);
    }

    std::shared_ptr<const IDictionary> getDictionary(const ColumnPtr & column)
    {
        const auto * dict_name_col = checkAndGetColumnConst<ColumnString>(column.get());

        if (!dict_name_col)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Expected const String column");

        return getDictionary(dict_name_col->getValue<String>());
    }

    static void checkDictionaryHierarchySupport(const std::shared_ptr<const IDictionary> & dictionary)
    {
        const auto & dictionary_structure = dictionary->getStructure();
        auto hierarchical_attribute_index_optional = dictionary_structure.hierarchical_attribute_index;

        if (!dictionary->hasHierarchy() || !hierarchical_attribute_index_optional.has_value())
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Dictionary {} does not support hierarchy",
                dictionary->getFullName());
    }

    static const DictionaryAttribute & getDictionaryHierarchicalAttribute(const std::shared_ptr<const IDictionary> & dictionary)
    {
        checkDictionaryHierarchySupport(dictionary);

        const auto & dictionary_structure = dictionary->getStructure();
        auto hierarchical_attribute_index_optional = dictionary_structure.hierarchical_attribute_index;

        size_t hierarchical_attribute_index = *hierarchical_attribute_index_optional;
        const auto & hierarchical_attribute = dictionary_structure.attributes[hierarchical_attribute_index];

        return hierarchical_attribute;
    }

    bool isDictGetFunctionInjective(const Block & sample_columns)
    {
        /// Assume non-injective by default
        if (sample_columns.empty())
            return false;

        if (sample_columns.columns() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Wrong arguments count");

        const auto * dict_name_col = checkAndGetColumnConst<ColumnString>(sample_columns.getByPosition(0).column.get());
        if (!dict_name_col)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "First argument of function dictGet must be a constant string");

        const auto * attr_name_col = checkAndGetColumnConst<ColumnString>(sample_columns.getByPosition(1).column.get());
        if (!attr_name_col)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Second argument of function dictGet must be a constant string");

        const auto & dictionary_name = dict_name_col->getValue<String>();
        const auto & attribute_name = attr_name_col->getValue<String>();

        return getDictionary(dictionary_name)->isInjective(attribute_name);
    }

    DictionaryStructure getDictionaryStructure(const String & dictionary_name)
    {
        /// Check access before reading the definition, so that a user without access learns nothing about the dictionary.
        const auto & external_loader = context->getExternalDictionariesLoader();
        return external_loader.getDictionaryStructure(external_loader.resolveDictionaryCheckingAccess(dictionary_name, context));
    }

    /// Checks access to the dictionary named by a constant argument, without loading the dictionary.
    /// A stored expression is executed later without the user, so functions call it from `checkArgumentsAccessOnBuild`.
    void checkDictionaryAccess(const ColumnsWithTypeAndName & arguments, size_t name_position = 0, bool analysis_needs_dictionary = false) const
    {
        if (arguments.size() <= name_position)
            return;

        const auto & name_column = arguments[name_position].column;
        if (!name_column || !isColumnConst(*name_column))
        {
            /// The function rejects such a name itself, unless an adaptor defers that to execution, as the one for `Dynamic` does.
            if (std::ranges::any_of(arguments, [](const auto & argument) { return isDynamic(argument.type) || isVariant(argument.type); }))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "The name of a dictionary must be a constant string");
            return;
        }

        /// `NULL`, an empty string or a value of another type names no dictionary.
        const Field name_field = (*name_column)[0];
        if (name_field.getType() != Field::Types::String || name_field.safeGet<String>().empty())
            return;

        const auto & name = name_field.safeGet<String>();
        const auto & loader = context->getExternalDictionariesLoader();
        auto dictionary = loader.resolveDictionary(name, context);

        /// A name without a database that names no dictionary here is resolved where the function is executed: on a shard,
        /// or by the server itself for a stored expression. Both resolve it in the default database of the server.
        const auto qualified_name = QualifiedTableName::tryParseFromString(name);
        if (!analysis_needs_dictionary && dictionary.key.empty() && qualified_name && qualified_name->database.empty())
        {
            const auto in_default_database = loader.resolveDictionary(name, context->getGlobalContext()->getCurrentDatabase(), context);

            /// Without the right for either name the error names the current database, as it does for a dictionary that exists there.
            const auto & id = in_default_database.id;
            if (!context->getAccess()->isGranted(AccessType::dictGet, IDictionary::getDatabaseOrNoDatabaseTag(id), id.getTableName()))
                context->checkAccess(AccessType::dictGet, IDictionary::getDatabaseOrNoDatabaseTag(dictionary.id), dictionary.id.getTableName());

            dictionary = in_default_database;
        }

        context->checkAccess(AccessType::dictGet, IDictionary::getDatabaseOrNoDatabaseTag(dictionary.id), dictionary.id.getTableName());
    }

    const ContextPtr context;

private:
    /// We must not cache dictionary or dictionary's structure here, because there are places
    /// where ExpressionActionsPtr is cached (StorageDistributed caching it for sharding_key_expr and
    /// optimize_skip_unused_shards), and if the dictionary will be cached within "query" then
    /// cached ExpressionActionsPtr will always have first version of the query and the dictionary
    /// will not be updated after reload (see https://github.com/ClickHouse/ClickHouse/pull/16205)
};


class FunctionDictHas final : public IFunction
{
public:
    static constexpr auto name = "dictHas";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictHas>(context);
    }

    explicit FunctionDictHas(ContextPtr context_) : helper(context_) {}

    String getName() const override { return name; }

    size_t getNumberOfArguments() const override { return 0; }

    bool isVariadic() const override { return true; }

    bool isDeterministic() const override { return false; }

    /// A dictionary reload during the query can change the result for the same arguments.
    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    bool useDefaultImplementationForConstants() const final { return true; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const final { return {0}; }

    String getSignatureString() const override
    {
        return "(const String, Any, ...) -> UInt8";
    }

    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { helper.checkDictionaryAccess(arguments); }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /** Do not require existence of the dictionary if the function is called for empty columns.
          * This is needed to allow successful query analysis on a server,
          *  that is the initiator of a distributed query,
          *  in the case when the function will be invoked for real data only at the remote servers.
          * This feature is controversial and implemented specially
          *  for backward compatibility with the case in the Banner System application.
          */
        if (input_rows_count == 0)
            return result_type->createColumn();

        String dictionary_name;

        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
            dictionary_name = name_col->getValue<String>();
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of first argument of function {}, expected a const string.",
                arguments[0].type->getName(),
                getName());

        auto dictionary = helper.getDictionary(dictionary_name);
        auto dictionary_key_type = dictionary->getKeyType();
        auto dictionary_special_key_type = dictionary->getSpecialKeyType();

        const auto & key_column_with_type = arguments[1];
        auto key_column = key_column_with_type.column;
        auto key_column_type = key_column_with_type.type;

        ColumnPtr range_col;
        DataTypePtr range_col_type;

        if (dictionary_special_key_type == DictionarySpecialKeyType::Range)
        {
            if (arguments.size() != 3)
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Wrong argument count for function {} when dictionary has key type range",
                    getName());

            range_col = arguments[2].column;
            range_col_type = arguments[2].type;

            if (!isValidRangeArgumentType(range_col_type))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal type {} of the range argument of function {}: it should be an Integer, Float, Decimal, Date, Date32, "
                    "DateTime, DateTime64 or Enum of at most 256 bits.",
                    range_col_type->getName(),
                    getName());
        }

        Columns key_columns;
        DataTypes key_types;

        if (dictionary_key_type == DictionaryKeyType::Simple)
        {
            key_columns = {key_column};
            key_types = {key_column_with_type.type};
        }
        else if (dictionary_key_type == DictionaryKeyType::Complex)
        {
            /// Functions in external dictionaries_loader only support full-value (not constant) columns with keys.
            key_column = key_column->convertToFullColumnIfConst();

            if (isTuple(key_column_type))
            {
                key_columns = assert_cast<const ColumnTuple &>(*key_column).getColumnsCopy();
                key_types = assert_cast<const DataTypeTuple &>(*key_column_type).getElements();
            }
            else
            {
                size_t keys_size = dictionary->getStructure().getKeysSize();

                if (keys_size > 1)
                {
                    throw Exception(
                        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Third argument of function {} must be tuple when dictionary is complex and key contains more than 1 attribute. "
                        "Actual type {}.",
                        getName(),
                        key_column_type->getName());
                }

                key_columns = {key_column};
                key_types = {key_column_type};
            }
        }

        dictionary->convertKeyColumns(key_columns, key_types);

        if (dictionary_special_key_type == DictionarySpecialKeyType::Range)
        {
            key_columns.emplace_back(range_col);
            key_types.emplace_back(range_col_type);
        }

        return dictionary->hasKeys(key_columns, key_types);
    }

private:
    mutable FunctionDictHelper helper;
};

enum class DictionaryGetFunctionType : uint8_t
{
    get,
    getOrDefault,
    getAll
};

/// This variant of function derives the result type automatically.
template <DictionaryGetFunctionType dictionary_get_function_type>
class FunctionDictGetNoType final : public IFunction
{
public:
    // Kind of gross but we need a static field called "name" for FunctionFactory::registerFunction, and this is the easiest way
    static constexpr auto name = (dictionary_get_function_type == DictionaryGetFunctionType::get)
        ? "dictGet"
        : ((dictionary_get_function_type == DictionaryGetFunctionType::getOrDefault) ? "dictGetOrDefault" : "dictGetAll");

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictGetNoType>(context);
    }

    explicit FunctionDictGetNoType(ContextPtr context_) : helper(context_) {}

    String getName() const override { return name; }

    bool isVariadic() const override { return true; }
    bool isShortCircuit(ShortCircuitSettings & settings, size_t number_of_arguments) const override
    {
        if constexpr (dictionary_get_function_type != DictionaryGetFunctionType::getOrDefault)
            return false;

        /// We execute lazily only last argument with default expression.
        for (size_t i = 0; i != number_of_arguments - 1; ++i)
            settings.arguments_with_disabled_lazy_execution.insert(i);

        settings.enable_lazy_execution_for_common_descendants_of_arguments = false;
        settings.force_enable_lazy_execution = false;
        return true;
    }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }

    bool useDefaultImplementationForConstants() const final { return true; }
    bool useDefaultImplementationForNulls() const final { return false; }

    /// For a `LowCardinality` argument the function runs on the values of its dictionary, which always
    /// holds the type's default value. A default argument of `dictGetOrDefault` is converted to the
    /// attribute type, and the type's default value (such as an empty `String` for a numeric attribute)
    /// may be impossible to convert, though no row uses it.
    bool canBeExecutedOnDefaultArguments() const override
    {
        return dictionary_get_function_type != DictionaryGetFunctionType::getOrDefault;
    }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const final
    {
        if constexpr (dictionary_get_function_type == DictionaryGetFunctionType::getAll)
            return {0, 1, 3};
        else
            return {0, 1};
    }

    bool isDeterministic() const override { return false; }

    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    bool isInjective(const ColumnsWithTypeAndName & sample_columns) const override
    {
        return helper.isDictGetFunctionInjective(sample_columns);
    }

    /// Documentation-only — the result type comes from the dictionary
    /// schema's `attribute_name` column, which can't be expressed in the
    /// DSL since it requires runtime access to the dictionary registry.
    String getSignatureString() const override
    {
        if constexpr (dictionary_get_function_type == DictionaryGetFunctionType::getOrDefault)
            return "(const String, const String | Tuple, Any, Any) -> Any";
        if constexpr (dictionary_get_function_type == DictionaryGetFunctionType::getAll)
            return "(const String, const String | Tuple, Any, [UInt64]) -> Array(Any)";
        return "(const String, const String | Tuple, Any) -> Any";
    }

    /// The analysis reads the structure of the dictionary, unless an adaptor for `Dynamic` defers the analysis to execution.
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override
    {
        checkDictionaryAccess(arguments, !std::ranges::any_of(arguments, [](const auto & argument) { return isDynamic(argument.type); }));
    }

    void checkDictionaryAccess(const ColumnsWithTypeAndName & arguments, bool analysis_needs_dictionary) const
    {
        helper.checkDictionaryAccess(arguments, 0, analysis_needs_dictionary);
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Wrong argument count for function {}",
                getName());

        String dictionary_name;
        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
            dictionary_name = name_col->getValue<String>();
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of first argument of function {}, expected a const string.",
                arguments[0].type->getName(),
                getName());

        Strings attribute_names = getAttributeNamesFromColumn(arguments[1].column, arguments[1].type);

        auto dictionary_structure = helper.getDictionaryStructure(dictionary_name);

        DataTypes attribute_types;
        attribute_types.reserve(attribute_names.size());
        for (auto & attribute_name : attribute_names)
        {
            /// We're extracting the return type from the dictionary's config, without loading the dictionary.
            const auto & attribute = dictionary_structure.getAttribute(attribute_name);
            attribute_types.emplace_back(attribute.type);
        }

        bool key_is_nullable = arguments[2].type->isNullable();
        if constexpr (dictionary_get_function_type == DictionaryGetFunctionType::getAll)
        {
            if (key_is_nullable)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Function {} does not support nullable keys", getName());

            // Wrap all the attribute types in Array()
            for (auto & attr_type : attribute_types)
                attr_type = make_intrusive<DataTypeArray>(attr_type);
        }
        if (attribute_types.size() > 1)
        {
            if (key_is_nullable)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Function {} support nullable key only for single dictionary attribute", getName());

            return make_intrusive<DataTypeTuple>(attribute_types, attribute_names);
        }

        if (key_is_nullable)
            return makeNullable(attribute_types.front());
        return attribute_types.front();
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        String dictionary_name;

        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
            dictionary_name = name_col->getValue<String>();
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of first argument of function {}, expected a const string.",
                arguments[0].type->getName(),
                getName());

        Strings attribute_names = getAttributeNamesFromColumn(arguments[1].column, arguments[1].type);

        auto dictionary = helper.getDictionary(dictionary_name);
        auto dictionary_key_type = dictionary->getKeyType();
        auto dictionary_special_key_type = dictionary->getSpecialKeyType();

        size_t current_arguments_index = 3;

        ColumnPtr range_col = nullptr;
        DataTypePtr range_col_type = nullptr;

        if (dictionary_special_key_type == DictionarySpecialKeyType::Range)
        {
            if (current_arguments_index >= arguments.size())
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Number of arguments for function {} doesn't match: passed {} should be {}",
                    getName(),
                    arguments.size(),
                    arguments.size() + 1);

            range_col = arguments[current_arguments_index].column;
            range_col_type = arguments[current_arguments_index].type;

            if (!isValidRangeArgumentType(range_col_type))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal type {} of the range argument of function {}: it should be an Integer, Float, Decimal, Date, Date32, "
                    "DateTime, DateTime64 or Enum of at most 256 bits.",
                    range_col_type->getName(),
                    getName());

            ++current_arguments_index;
        }

        Columns default_cols;
        size_t collect_values_limit = std::numeric_limits<size_t>::max();

        if (dictionary_get_function_type == DictionaryGetFunctionType::getOrDefault)
        {
            if (current_arguments_index >= arguments.size())
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Number of arguments for function {} doesn't match: passed {} should be {}",
                    getName(),
                    arguments.size(),
                    arguments.size() + 1);

            const auto & column_before_cast = arguments[current_arguments_index];
            const auto * column_function = checkAndGetShortCircuitArgument(column_before_cast.column);
            /// If we have shortcircuit (column_function exists), default_cols is empty.
            if (!column_function)
            {
                ColumnWithTypeAndName column_to_cast = {column_before_cast.column->convertToFullColumnIfConst(), column_before_cast.type, column_before_cast.name};

                auto result = castColumnAccurate(column_to_cast, result_type);

                if (attribute_names.size() > 1)
                {
                    const auto * tuple_column = checkAndGetColumn<ColumnTuple>(result.get());

                    if (!tuple_column)
                        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Wrong argument for function {} default values column must be tuple",
                            getName());

                    if (tuple_column->tupleSize() != attribute_names.size())
                        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Wrong argument for function {} default values tuple column must contain same column size as requested attributes",
                            getName());

                    default_cols = tuple_column->getColumnsCopy();
                }
                else
                {
                    default_cols.emplace_back(result);
                }
            }

            ++current_arguments_index;
        }
        else
        {
            if (dictionary_get_function_type == DictionaryGetFunctionType::getAll && current_arguments_index < arguments.size())
            {
                auto limit_col = arguments[current_arguments_index].column;
                // The getUInt later attempts to cast and throws on a type mismatch, so skip actual type checking here
                if (!limit_col || !isColumnConst(*limit_col))
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal type {} of fourth argument of function {}. Expected const unsigned integer.",
                        arguments[current_arguments_index].type->getName(),
                        getName());

                collect_values_limit = limit_col->getUInt(0);
                ++current_arguments_index;
            }

            for (size_t i = 0; i < attribute_names.size(); ++i)
                default_cols.emplace_back(nullptr);
        }

        if (current_arguments_index < arguments.size())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Number of arguments for function {} doesn't match: passed {} should be {}",
                    getName(),
                    arguments.size(),
                    current_arguments_index);

        auto key_col_with_type = arguments[2];

        bool key_is_only_null = key_col_with_type.type->onlyNull();
        if (key_is_only_null)
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        bool key_is_nullable = key_col_with_type.type->isNullable();
        if (key_is_nullable)
            key_col_with_type = columnGetNested(key_col_with_type);

        auto key_column = key_col_with_type.column;

        Columns key_columns;
        DataTypes key_types;

        if (dictionary_key_type == DictionaryKeyType::Simple)
        {
            key_columns = {key_column};
            key_types = {key_col_with_type.type};
        }
        else if (dictionary_key_type == DictionaryKeyType::Complex)
        {
            /// Functions in external dictionaries_loader only support full-value (not constant) columns with keys.
            key_column = key_column->convertToFullColumnIfConst();
            DataTypePtr key_column_type = key_col_with_type.type;

            if (isTuple(key_column_type))
            {
                key_columns = assert_cast<const ColumnTuple &>(*key_column).getColumnsCopy();
                key_types = assert_cast<const DataTypeTuple &>(*key_column_type).getElements();
            }
            else
            {
                size_t keys_size = dictionary->getStructure().getKeysSize();

                if (keys_size > 1)
                {
                    throw Exception(
                         ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                         "Third argument of function {} must be tuple when dictionary is complex and key contains more than 1 attribute. "
                         "Actual type {}.",
                         getName(),
                         key_col_with_type.type->getName());
                }

                key_columns = {std::move(key_column)};
                key_types = {std::move(key_column_type)};
            }
        }

        dictionary->convertKeyColumns(key_columns, key_types);

        if (dictionary_special_key_type == DictionarySpecialKeyType::Range)
        {
            key_columns.emplace_back(range_col);
            key_types.emplace_back(range_col_type);
        }

        DataTypePtr attribute_type = result_type;
        if (key_is_nullable)
        {
            DataTypes attribute_types;
            attribute_types.reserve(attribute_names.size());
            for (auto & attribute_name : attribute_names)
            {
                const auto & attribute = dictionary->getStructure().getAttribute(attribute_name);
                attribute_types.emplace_back(attribute.type);
            }

            attribute_type = attribute_types.front();

            /// The dictionary may have been replaced after the analysis.
            auto nullable_attribute_type = makeNullableSafe(attribute_type);
            if (!nullable_attribute_type->equals(*result_type))
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Function {} dictionary attribute has different type {} expected {}",
                    getName(),
                    nullable_attribute_type->getName(),
                    result_type->getName());
        }

        return executeDictionaryRequest(
            dictionary, attribute_names, key_columns, key_types, attribute_type, default_cols,
            collect_values_limit, arguments[current_arguments_index-1], result_type, arguments[2], input_rows_count);
    }

private:

    /// When maskedExecute evaluates a short-circuit argument only on the rows where the
    /// dictionary key was not found (mask == 1), it expands the result back to full size by
    /// filling mask == 0 rows with NULLs via ColumnNullable::expand. Those rows are about to
    /// be overwritten by the dictionary result, but castColumnAccurate rejects the column if
    /// it contains any NULLs while casting to a non-Nullable type.
    /// This helper clears the spurious null-map bits at mask == 0 positions so the cast only
    /// fails when the user-provided default genuinely evaluates to NULL on a row that needs it.
    static void clearMaskedNullsBeforeCast(
        IColumn & column,
        IColumn::FilterView mask,
        const DataTypePtr & result_type)
    {
        if (result_type->isNullable())
            return;

        if (auto * nullable = typeid_cast<ColumnNullable *>(&column))
        {
            auto & null_map = nullable->getNullMapData();
            chassert(null_map.size() == mask.size());
            for (size_t i = 0; i < null_map.size(); ++i)
            {
                if (!mask[i])
                    null_map[i] = 0;
            }
            /// Recurse in case nested is e.g. Tuple(Nullable(...)).
            clearMaskedNullsBeforeCast(nullable->getNestedColumn(), mask, result_type);
        }
        else if (auto * tuple_col = typeid_cast<ColumnTuple *>(&column))
        {
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(result_type.get()))
            {
                const size_t n = std::min(tuple_col->tupleSize(), tuple_type->getElements().size());
                for (size_t col_idx = 0; col_idx < n; ++col_idx)
                {
                    clearMaskedNullsBeforeCast(
                        tuple_col->getColumn(col_idx), mask, tuple_type->getElements()[col_idx]);
                }
            }
        }
    }

    static bool hasNullValues(const IColumn & column)
    {
        const auto * nullable = checkAndGetColumn<ColumnNullable>(&column);
        if (!nullable)
            return false;

        auto null_map = nullable->tryGetNullMapData();
        return null_map && !memoryIsZero(null_map->data(), 0, null_map->size());
    }

    std::pair<ColumnPtr, ColumnPtr> getDefaultsShortCircuit(
        IColumn::Filter && default_mask,
        const DataTypePtr & result_type,
        const ColumnWithTypeAndName & last_argument,
        const ColumnPtr & nullable_key_column) const
    {
        /// A NULL key takes NULL from the key's null map after the lookup, so it never takes the default.
        if (const auto * nullable_key = checkAndGetColumn<ColumnNullable>(nullable_key_column.get()))
        {
            if (auto null_map = nullable_key->tryGetNullMapData())
            {
                chassert(null_map->size() == default_mask.size());
                for (size_t i = 0; i < default_mask.size(); ++i)
                    if ((*null_map)[i])
                        default_mask[i] = 0;
            }
        }
        else if (nullable_key_column && nullable_key_column->isNullAt(0))
        {
            /// A constant key is NULL in every row or in none of them.
            std::fill(default_mask.begin(), default_mask.end(), 0);
        }

        ColumnWithTypeAndName column_before_cast = last_argument;
        maskedExecute(column_before_cast, default_mask);

        auto mutable_col = IColumn::mutate(column_before_cast.column->convertToFullColumnIfConst());
        clearMaskedNullsBeforeCast(*mutable_col, default_mask, result_type);

        /// `maskedExecute` fills the rows that do not need the default with the argument type's default value.
        /// An identity conversion can neither reject that value nor turn it into a NULL.
        const bool identity_conversion = column_before_cast.type->equals(*result_type);
        const size_t rows_needing_default = identity_conversion ? default_mask.size() : countBytesInFilter(default_mask);
        const bool skip_unused_rows = rows_needing_default != default_mask.size();

        ColumnPtr column_to_convert = std::move(mutable_col);
        if (skip_unused_rows)
            column_to_convert = column_to_convert->filter(default_mask, static_cast<ssize_t>(rows_needing_default));

        ColumnWithTypeAndName column_to_cast = {
            column_to_convert,
            column_before_cast.type,
            column_before_cast.name};

        auto cast = IColumn::mutate(castColumnAccurate(column_to_cast, result_type));

        if (skip_unused_rows)
            cast->expand(default_mask, /* inverted= */ false);

        auto mask_col = ColumnUInt8::create();
        mask_col->getData() = std::move(default_mask);
        return {std::move(cast), std::move(mask_col)};
    }

    void restoreShortCircuitColumn(
        ColumnPtr & result_column,
        ColumnPtr defaults_column,
        ColumnPtr mask_column,
        const DataTypePtr & result_type) const
    {
        /// `if` creates its result from the type, which brings back the dynamic paths the dictionary column avoids.
        if (result_type->hasDynamicSubcolumns())
        {
            const auto & mask = assert_cast<const ColumnUInt8 &>(*mask_column).getData();
            auto merged = result_column->cloneEmpty();
            merged->reserve(mask.size());
            for (size_t start = 0; start < mask.size();)
            {
                size_t end = start + 1;
                while (end < mask.size() && mask[end] == mask[start])
                    ++end;
                merged->insertRangeFrom(mask[start] ? *defaults_column : *result_column, start, end - start);
                start = end;
            }
            result_column = std::move(merged);
            return;
        }

        auto if_func = FunctionFactory::instance().get("if", helper.context);
        ColumnsWithTypeAndName if_args =
        {
            {mask_column, make_intrusive<DataTypeUInt8>(), {}},
            {defaults_column, result_type, {}},
            {result_column, result_type, {}},
        };

        auto rows = mask_column->size();
        result_column = if_func->build(if_args)->execute(if_args, result_type, rows, /* dry_run = */ false);
    }


    ColumnPtr executeDictionaryRequest(
        std::shared_ptr<const IDictionary> & dictionary,
        const Strings & attribute_names,
        const Columns & key_columns,
        const DataTypes & key_types,
        const DataTypePtr & attribute_type,
        const Columns & default_cols,
        size_t collect_values_limit,
        const ColumnWithTypeAndName & last_argument,
        const DataTypePtr & result_type,
        const ColumnWithTypeAndName & key_argument,
        size_t input_rows_count) const
    {
        const bool key_is_nullable = key_argument.type->isNullable();
        chassert(!key_is_nullable || (attribute_names.size() == 1 && dictionary_get_function_type != DictionaryGetFunctionType::getAll));
        const ColumnPtr nullable_key_column = key_is_nullable ? key_argument.column : nullptr;

        ColumnPtr result;

        if (attribute_names.size() > 1)
        {
            const auto & attribute_tuple_type = assert_cast<const DataTypeTuple &>(*attribute_type);

            Columns result_columns;
            if constexpr (dictionary_get_function_type == DictionaryGetFunctionType::getAll)
            {
                result_columns = dictionary->getColumnsAllValues(
                    attribute_names, attribute_tuple_type.getElements(), key_columns, key_types, default_cols, collect_values_limit);
            }
            else if (dictionary_get_function_type == DictionaryGetFunctionType::getOrDefault && default_cols.empty())
            {
                IDictionary::Filters default_masks;
                result_columns = dictionary->getColumns(attribute_names, attribute_tuple_type.getElements(), key_columns, key_types, default_masks);

                chassert(default_masks.size() == 1 || default_masks.size() == attribute_names.size());
                const bool has_mask_for_each_attribute = default_masks.size() > 1;

                /// The default is one tuple for all attributes: it is calculated for a row if any of them needs it.
                IColumn::Filter any_default_mask;
                if (has_mask_for_each_attribute)
                {
                    const size_t rows = default_masks.front().size();
                    any_default_mask.resize_fill(rows);
                    for (const auto & default_mask : default_masks)
                        for (size_t row = 0; row < rows; ++row)
                            any_default_mask[row] |= default_mask[row];
                }
                else
                {
                    any_default_mask = std::move(default_masks.front());
                }

                auto [defaults_column, mask_column] =
                    getDefaultsShortCircuit(std::move(any_default_mask), result_type, last_argument, nullable_key_column);

                const auto & tuple_defaults = assert_cast<const ColumnTuple &>(*defaults_column);
                const auto & result_tuple_type = assert_cast<const DataTypeTuple &>(*result_type);

                for (size_t col = 0; col < result_columns.size(); ++col)
                {
                    ColumnPtr attribute_mask_column = mask_column;
                    if (has_mask_for_each_attribute)
                    {
                        auto mask_col = ColumnUInt8::create();
                        mask_col->getData() = std::move(default_masks[col]);
                        attribute_mask_column = std::move(mask_col);
                    }

                    restoreShortCircuitColumn(
                        result_columns[col],
                        tuple_defaults.getColumnPtr(col),
                        attribute_mask_column,
                        result_tuple_type.getElements()[col]);
                }
            }
            else
            {
                result_columns = dictionary->getColumns(
                    attribute_names, attribute_tuple_type.getElements(), key_columns, key_types, default_cols);
            }

            result = ColumnTuple::create(std::move(result_columns));
        }
        else
        {
            if constexpr (dictionary_get_function_type == DictionaryGetFunctionType::getAll)
            {
                result = dictionary->getColumnAllValues(
                    attribute_names[0], attribute_type, key_columns, key_types, default_cols.front(), collect_values_limit);
            }
            else if (dictionary_get_function_type == DictionaryGetFunctionType::getOrDefault
                && (default_cols.empty() || (key_is_nullable && hasNullValues(*default_cols.front()))))
            {
                IColumn::Filter default_mask;
                result = dictionary->getColumn(attribute_names[0], attribute_type, key_columns, key_types, default_mask);

                /// The key's NULLs go in before the defaults, so a NULL default stays NULL.
                if (key_is_nullable)
                    result = wrapInNullable(result, {key_argument}, result_type, input_rows_count);

                const ColumnWithTypeAndName default_argument = default_cols.empty()
                    ? last_argument
                    : ColumnWithTypeAndName{default_cols.front(), result_type, last_argument.name};

                auto [defaults_column, mask_column] =
                    getDefaultsShortCircuit(std::move(default_mask), result_type, default_argument, nullable_key_column);

                restoreShortCircuitColumn(result, defaults_column, mask_column, result_type);
            }
            else
            {
                result = dictionary->getColumn(
                    attribute_names[0], attribute_type, key_columns, key_types, default_cols.front());

                if (key_is_nullable)
                    result = wrapInNullable(result, {key_argument}, result_type, input_rows_count);
            }
        }

        return result;
    }

    Strings getAttributeNamesFromColumn(const ColumnPtr & column, const DataTypePtr & type) const
    {
        Strings attribute_names;

        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(column.get()))
        {
            attribute_names.emplace_back(name_col->getValue<String>());
        }
        else if (const auto * tuple_col_const = checkAndGetColumnConst<ColumnTuple>(column.get()))
        {
            const ColumnTuple & tuple_col = assert_cast<const ColumnTuple &>(tuple_col_const->getDataColumn());
            size_t tuple_size = tuple_col.tupleSize();

            if (tuple_size < 1)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Tuple second argument of function {} must contain multiple constant string columns", getName());

            for (size_t i = 0; i < tuple_col.tupleSize(); ++i)
            {
                const auto * tuple_column = tuple_col.getColumnPtr(i).get();

                const auto * attribute_name_column = checkAndGetColumn<ColumnString>(tuple_column);

                if (!attribute_name_column)
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Tuple second argument of function {} must contain multiple constant string columns",
                        getName());

                attribute_names.emplace_back(attribute_name_column->getDataAt(0));
            }
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of second argument of function {}, expected a const string or const tuple of const strings.",
                type->getName(),
                getName());
        }

        return attribute_names;
    }

    mutable FunctionDictHelper helper;
};

template <typename DataType, typename Name, DictionaryGetFunctionType dictionary_get_function_type>
class FunctionDictGetImpl final : public IFunction
{
    using Type = typename DataType::FieldType;

public:
    static constexpr auto name = Name::name;

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictGetImpl>(context);
    }

    explicit FunctionDictGetImpl(ContextPtr context_) : impl(context_) {}

    [[nodiscard]] String getName() const override { return name; }

private:
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const final { return true; }

    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return impl.canBeExecutedOnDefaultArguments(); }

    [[nodiscard]] bool isDeterministic() const override { return false; }

    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfExecution() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const final { return {0, 1}; }

    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName & sample_columns) const override
    {
        return impl.isInjective(sample_columns);
    }

    [[nodiscard]] String getSignatureString() const override
    {
        /// dictGetUInt8/Int64/Date/UUID/IPv4/String/... - the typed variants always return
        /// the type embedded in the function name. Arguments mirror dictGet: at minimum
        /// (dict, attr, key); a default-value tuple may follow.
        DataTypePtr result;
        if constexpr (IsDataTypeDecimal<DataType>)
            result = make_intrusive<DataType>(DataType::maxPrecision(), 0);
        else
            result = make_intrusive<DataType>();
        return "(const String, const String, Any, ...) -> " + result->getName();
    }

    /// The analysis of a function with a fixed result type does not read the dictionary.
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override
    {
        impl.checkDictionaryAccess(arguments, /*analysis_needs_dictionary=*/ false);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        auto return_type = impl.getReturnTypeImpl(arguments);

        if (!return_type->equals(*result_type))
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Function {} dictionary attribute has different type {} expected {}",
                    getName(),
                    return_type->getName(),
                    result_type->getName());

        return impl.executeImpl(arguments, return_type, input_rows_count);
    }

    const FunctionDictGetNoType<dictionary_get_function_type> impl;
};

template<typename DataType, typename Name>
using FunctionDictGet = FunctionDictGetImpl<DataType, Name, DictionaryGetFunctionType::get>;

struct NameDictGetUInt8 { static constexpr auto name = "dictGetUInt8"; };
struct NameDictGetUInt16 { static constexpr auto name = "dictGetUInt16"; };
struct NameDictGetUInt32 { static constexpr auto name = "dictGetUInt32"; };
struct NameDictGetUInt64 { static constexpr auto name = "dictGetUInt64"; };
struct NameDictGetInt8 { static constexpr auto name = "dictGetInt8"; };
struct NameDictGetInt16 { static constexpr auto name = "dictGetInt16"; };
struct NameDictGetInt32 { static constexpr auto name = "dictGetInt32"; };
struct NameDictGetInt64 { static constexpr auto name = "dictGetInt64"; };
struct NameDictGetFloat32 { static constexpr auto name = "dictGetFloat32"; };
struct NameDictGetFloat64 { static constexpr auto name = "dictGetFloat64"; };
struct NameDictGetDate { static constexpr auto name = "dictGetDate"; };
struct NameDictGetDateTime { static constexpr auto name = "dictGetDateTime"; };
struct NameDictGetUUID { static constexpr auto name = "dictGetUUID"; };
struct NameDictGetIPv4 { static constexpr auto name = "dictGetIPv4"; };
struct NameDictGetIPv6 { static constexpr auto name = "dictGetIPv6"; };
struct NameDictGetString { static constexpr auto name = "dictGetString"; };

using FunctionDictGetUInt8 = FunctionDictGet<DataTypeUInt8, NameDictGetUInt8>;
using FunctionDictGetUInt16 = FunctionDictGet<DataTypeUInt16, NameDictGetUInt16>;
using FunctionDictGetUInt32 = FunctionDictGet<DataTypeUInt32, NameDictGetUInt32>;
using FunctionDictGetUInt64 = FunctionDictGet<DataTypeUInt64, NameDictGetUInt64>;
using FunctionDictGetInt8 = FunctionDictGet<DataTypeInt8, NameDictGetInt8>;
using FunctionDictGetInt16 = FunctionDictGet<DataTypeInt16, NameDictGetInt16>;
using FunctionDictGetInt32 = FunctionDictGet<DataTypeInt32, NameDictGetInt32>;
using FunctionDictGetInt64 = FunctionDictGet<DataTypeInt64, NameDictGetInt64>;
using FunctionDictGetFloat32 = FunctionDictGet<DataTypeFloat32, NameDictGetFloat32>;
using FunctionDictGetFloat64 = FunctionDictGet<DataTypeFloat64, NameDictGetFloat64>;
using FunctionDictGetDate = FunctionDictGet<DataTypeDate, NameDictGetDate>;
using FunctionDictGetDateTime = FunctionDictGet<DataTypeDateTime, NameDictGetDateTime>;
using FunctionDictGetUUID = FunctionDictGet<DataTypeUUID, NameDictGetUUID>;
using FunctionDictGetIPv4 = FunctionDictGet<DataTypeIPv4, NameDictGetIPv4>;
using FunctionDictGetIPv6 = FunctionDictGet<DataTypeIPv6, NameDictGetIPv6>;
using FunctionDictGetString = FunctionDictGet<DataTypeString, NameDictGetString>;

template<typename DataType, typename Name>
using FunctionDictGetOrDefault = FunctionDictGetImpl<DataType, Name, DictionaryGetFunctionType::getOrDefault>;

struct NameDictGetUInt8OrDefault { static constexpr auto name = "dictGetUInt8OrDefault"; };
struct NameDictGetUInt16OrDefault { static constexpr auto name = "dictGetUInt16OrDefault"; };
struct NameDictGetUInt32OrDefault { static constexpr auto name = "dictGetUInt32OrDefault"; };
struct NameDictGetUInt64OrDefault { static constexpr auto name = "dictGetUInt64OrDefault"; };
struct NameDictGetInt8OrDefault { static constexpr auto name = "dictGetInt8OrDefault"; };
struct NameDictGetInt16OrDefault { static constexpr auto name = "dictGetInt16OrDefault"; };
struct NameDictGetInt32OrDefault { static constexpr auto name = "dictGetInt32OrDefault"; };
struct NameDictGetInt64OrDefault { static constexpr auto name = "dictGetInt64OrDefault"; };
struct NameDictGetFloat32OrDefault { static constexpr auto name = "dictGetFloat32OrDefault"; };
struct NameDictGetFloat64OrDefault { static constexpr auto name = "dictGetFloat64OrDefault"; };
struct NameDictGetDateOrDefault { static constexpr auto name = "dictGetDateOrDefault"; };
struct NameDictGetDateTimeOrDefault { static constexpr auto name = "dictGetDateTimeOrDefault"; };
struct NameDictGetUUIDOrDefault { static constexpr auto name = "dictGetUUIDOrDefault"; };
struct NameDictGetIPv4OrDefault { static constexpr auto name = "dictGetIPv4OrDefault"; };
struct NameDictGetIPv6OrDefault { static constexpr auto name = "dictGetIPv6OrDefault"; };
struct NameDictGetStringOrDefault { static constexpr auto name = "dictGetStringOrDefault"; };

using FunctionDictGetUInt8OrDefault = FunctionDictGetOrDefault<DataTypeUInt8, NameDictGetUInt8OrDefault>;
using FunctionDictGetUInt16OrDefault = FunctionDictGetOrDefault<DataTypeUInt16, NameDictGetUInt16OrDefault>;
using FunctionDictGetUInt32OrDefault = FunctionDictGetOrDefault<DataTypeUInt32, NameDictGetUInt32OrDefault>;
using FunctionDictGetUInt64OrDefault = FunctionDictGetOrDefault<DataTypeUInt64, NameDictGetUInt64OrDefault>;
using FunctionDictGetInt8OrDefault = FunctionDictGetOrDefault<DataTypeInt8, NameDictGetInt8OrDefault>;
using FunctionDictGetInt16OrDefault = FunctionDictGetOrDefault<DataTypeInt16, NameDictGetInt16OrDefault>;
using FunctionDictGetInt32OrDefault = FunctionDictGetOrDefault<DataTypeInt32, NameDictGetInt32OrDefault>;
using FunctionDictGetInt64OrDefault = FunctionDictGetOrDefault<DataTypeInt64, NameDictGetInt64OrDefault>;
using FunctionDictGetFloat32OrDefault = FunctionDictGetOrDefault<DataTypeFloat32, NameDictGetFloat32OrDefault>;
using FunctionDictGetFloat64OrDefault = FunctionDictGetOrDefault<DataTypeFloat64, NameDictGetFloat64OrDefault>;
using FunctionDictGetDateOrDefault = FunctionDictGetOrDefault<DataTypeDate, NameDictGetDateOrDefault>;
using FunctionDictGetDateTimeOrDefault = FunctionDictGetOrDefault<DataTypeDateTime, NameDictGetDateTimeOrDefault>;
using FunctionDictGetUUIDOrDefault = FunctionDictGetOrDefault<DataTypeUUID, NameDictGetUUIDOrDefault>;
using FunctionDictGetIPv4OrDefault = FunctionDictGetOrDefault<DataTypeIPv4, NameDictGetIPv4OrDefault>;
using FunctionDictGetIPv6OrDefault = FunctionDictGetOrDefault<DataTypeIPv6, NameDictGetIPv6OrDefault>;
using FunctionDictGetStringOrDefault = FunctionDictGetOrDefault<DataTypeString, NameDictGetStringOrDefault>;

class FunctionDictGetOrNull final : public IFunction
{
public:
    static constexpr auto name = "dictGetOrNull";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictGetOrNull>(context);
    }

    explicit FunctionDictGetOrNull(ContextPtr context_)
        : dictionary_get_func_impl(context_)
        , dictionary_has_func_impl(context_)
    {}

    String getName() const override { return name; }

private:

    size_t getNumberOfArguments() const override { return 0; }

    bool isVariadic() const override { return true; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    bool useDefaultImplementationForConstants() const override { return true; }

    bool useDefaultImplementationForNulls() const override { return false; }

    bool isDeterministic() const override { return false; }

    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }

    /// Documentation-only — same shape as `dictGet`, with `Nullable` result
    /// (or `Tuple(Nullable, ...)` when multiple attributes are requested).
    String getSignatureString() const override
    {
        return "(const String, const String | Tuple, Any) -> Nullable(Any)";
    }

    bool isInjective(const ColumnsWithTypeAndName & sample_columns) const override
    {
        return dictionary_get_func_impl.isInjective(sample_columns);
    }

    static DataTypePtr makeResultType(DataTypePtr result_type)
    {
        WhichDataType result_data_type(result_type);
        if (result_data_type.isTuple())
        {
            const auto & data_type_tuple = static_cast<const DataTypeTuple &>(*result_type);
            auto elements_types_copy = data_type_tuple.getElements();
            for (auto & element_type : elements_types_copy)
                element_type = makeNullable(element_type);

            result_type = make_intrusive<DataTypeTuple>(elements_types_copy, data_type_tuple.getElementNames());
        }
        else
            result_type = makeNullable(result_type);

        return result_type;
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return makeResultType(dictionary_get_func_impl.getReturnTypeImpl(arguments));
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        /** We call dictHas function to get which map is key presented in dictionary.
            For key that presented in dictionary dict has result for that key index value will be 1. Otherwise 0.
            We invert result, and then for key that is not presented in dictionary value will be 1. Otherwise 0.
            This inverted result will be used as null column map.
            After that we call dict get function, by contract for key that are not presented in dictionary we
            return default value.
            We create nullable column from dict get result column and null column map.

            2 additional implementation details:
            1. Result from dict get can be tuple if client requested multiple attributes we apply such operation on each result column.
            2. If column is already nullable we merge column null map with null map that we get from dict has.
          */

        /// `dictGet` expects a nullable result for `Nullable` keys. A constant `NULL` of type
        /// `Dynamic` or `Variant` also satisfies `onlyNull`, but does not make the result nullable.
        if (arguments[2].type->isNullable() && arguments[2].column->onlyNull())
            return dictionary_get_func_impl.executeImpl(arguments, result_type, input_rows_count);

        auto dict_has_arguments = filterAttributeNameArgumentForDictHas(arguments);
        /// `dictHas` expects a key that is not `Nullable`. `NULL` keys are already `NULL` in the `dictGet` result below.
        dict_has_arguments[1] = columnGetNested(dict_has_arguments[1]);
        auto is_key_in_dictionary_column = dictionary_has_func_impl.executeImpl(dict_has_arguments, make_intrusive<DataTypeUInt8>(), input_rows_count);
        auto is_key_in_dictionary_column_mutable = IColumn::mutate(std::move(is_key_in_dictionary_column));
        ColumnVector<UInt8> & is_key_in_dictionary_column_typed = assert_cast<ColumnVector<UInt8> &>(*is_key_in_dictionary_column_mutable);
        PaddedPODArray<UInt8> & is_key_in_dictionary_data = is_key_in_dictionary_column_typed.getData();
        for (auto & key : is_key_in_dictionary_data)
            key = !key;

        auto dictionary_get_result_type = dictionary_get_func_impl.getReturnTypeImpl(arguments);

        /// The dictionary may have been replaced after the analysis.
        auto current_result_type = makeResultType(dictionary_get_result_type);
        if (!current_result_type->equals(*result_type))
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Function {} dictionary attribute has different type {} expected {}",
                getName(),
                current_result_type->getName(),
                result_type->getName());

        auto dictionary_get_result_column = dictionary_get_func_impl.executeImpl(arguments, dictionary_get_result_type, input_rows_count);

        ColumnPtr result;

        WhichDataType dictionary_get_result_data_type(dictionary_get_result_type);

        /// We need to mutate the result column's null map below (via `addNullMap`).
        /// `IColumn::mutate` performs a deep clone of any shared sub-columns, while
        /// `assumeMutable` only casts away const without checking for sharing.
        /// This matters when the dictionary key argument is `Nullable`: in that case
        /// `FunctionDictGetNoType::executeImpl` calls `wrapInNullable`, which produces a
        /// `ColumnNullable` whose null map shares storage with the input key column's
        /// null map. Mutating that shared null map would corrupt the input column —
        /// see issue #73633 where `dictGetOrNull` with a `Nullable` key column was
        /// silently overwriting other columns in the SELECT projection with `NULL`.
        auto dictionary_get_result_column_mutable = IColumn::mutate(std::move(dictionary_get_result_column));

        if (dictionary_get_result_data_type.isTuple())
        {
            /// Release the tuple, so that each element is owned only by `columns` and can be mutated.
            Columns columns = assert_cast<const ColumnTuple &>(*dictionary_get_result_column_mutable).getColumnsCopy();
            dictionary_get_result_column_mutable.reset();
            size_t tuple_size = columns.size();

            MutableColumns new_columns(tuple_size);
            for (size_t tuple_column_index = 0; tuple_column_index < tuple_size; ++tuple_column_index)
            {
                auto nullable_column_map = ColumnVector<UInt8>::create();
                auto & nullable_column_map_data = nullable_column_map->getData();
                nullable_column_map_data.assign(is_key_in_dictionary_data);

                auto mutable_column = IColumn::mutate(std::move(columns[tuple_column_index]));
                if (ColumnNullable * nullable_column = typeid_cast<ColumnNullable *>(mutable_column.get()))
                {
                    auto & null_map_data = nullable_column->getNullMapData();
                    addNullMap(null_map_data, is_key_in_dictionary_data);
                    new_columns[tuple_column_index] = std::move(mutable_column);
                }
                else
                    new_columns[tuple_column_index] = ColumnNullable::create(std::move(mutable_column), std::move(nullable_column_map));
            }

            result = ColumnTuple::create(std::move(new_columns));
        }
        else
        {
            if (ColumnNullable * nullable_column = typeid_cast<ColumnNullable *>(dictionary_get_result_column_mutable.get()))
            {
                auto & null_map_data = nullable_column->getNullMapData();
                addNullMap(null_map_data, is_key_in_dictionary_data);
                result = std::move(dictionary_get_result_column_mutable);
            }
            else
            {
                result = ColumnNullable::create(std::move(dictionary_get_result_column_mutable), std::move(is_key_in_dictionary_column_mutable));
            }
        }

        return result;
    }

    static void addNullMap(PaddedPODArray<UInt8> & null_map, PaddedPODArray<UInt8> & null_map_to_add)
    {
        chassert(null_map.size() == null_map_to_add.size());

        for (size_t i = 0; i < null_map.size(); ++i)
            null_map[i] = null_map[i] || null_map_to_add[i];
    }

    static ColumnsWithTypeAndName filterAttributeNameArgumentForDictHas(const ColumnsWithTypeAndName & arguments)
    {
        ColumnsWithTypeAndName dict_has_arguments;
        dict_has_arguments.reserve(arguments.size() - 1);
        size_t attribute_name_argument_index = 1;

        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (i == attribute_name_argument_index)
                continue;

            dict_has_arguments.emplace_back(arguments[i]);
        }

        return dict_has_arguments;
    }

    const FunctionDictGetNoType<DictionaryGetFunctionType::get> dictionary_get_func_impl;
    const FunctionDictHas dictionary_has_func_impl;
};

/// Functions to work with hierarchies.

class FunctionDictGetHierarchy final : public IFunction
{
public:
    static constexpr auto name = "dictGetHierarchy";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictGetHierarchy>(context);
    }

    explicit FunctionDictGetHierarchy(ContextPtr context_) : helper(context_) {}

    String getName() const override { return name; }

private:
    size_t getNumberOfArguments() const override { return 2; }
    /// Not injective: every key that is absent from the dictionary maps to the same empty array,
    /// so two distinct absent keys collide. The claim would only hold for keys the dictionary has.
    bool isInjective(const ColumnsWithTypeAndName & /*sample_columns*/) const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    bool useDefaultImplementationForConstants() const final { return true; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const final { return {0}; }
    bool isDeterministic() const override { return false; }
    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    /// Documentation-only — returns an array of ancestor keys from a
    /// hierarchical dictionary. The key column type matches the dictionary's
    /// hierarchical-attribute type (typically `UInt64`).
    String getSignatureString() const override
    {
        return "(const String, UInt64) -> Array(UInt64)";
    }

    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { helper.checkDictionaryAccess(arguments); }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        String dictionary_name;
        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
            dictionary_name = name_col->getValue<String>();
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of first argument of function {}, expected a const string.",
                arguments[0].type->getName(),
                getName());

        auto dictionary = helper.getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        return make_intrusive<DataTypeArray>(removeNullable(hierarchical_attribute.type));
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        auto dictionary = helper.getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        auto key_column = ColumnWithTypeAndName{arguments[1].column, arguments[1].type, arguments[1].name};
        auto key_column_cast = castColumnAccurate(key_column, removeNullable(hierarchical_attribute.type));

        ColumnPtr result = dictionary->getHierarchy(key_column_cast, hierarchical_attribute.type);

        return result;
    }

    mutable FunctionDictHelper helper;
};


/// Returns the topmost ancestor (the root) of a key in a hierarchical dictionary.
/// It is equivalent to taking the last element of dictGetHierarchy, i.e. dictGetHierarchy(dict_name, key)[-1],
/// but returns the root directly as a scalar instead of the whole hierarchy array.
class FunctionDictGetRoot final : public IFunction
{
public:
    static constexpr auto name = "dictGetRoot";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictGetRoot>(context);
    }

    explicit FunctionDictGetRoot(ContextPtr context_) : helper(context_) {}

    String getName() const override { return name; }

private:
    size_t getNumberOfArguments() const override { return 2; }
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { helper.checkDictionaryAccess(arguments); }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    bool useDefaultImplementationForConstants() const final { return true; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const final { return {0}; }
    bool isDeterministic() const override { return false; }
    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of first argument of function {}, expected a const string.",
                arguments[0].type->getName(),
                getName());

        auto dictionary = helper.getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        return removeNullable(hierarchical_attribute.type);
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        auto dictionary = helper.getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        auto key_column = ColumnWithTypeAndName{arguments[1].column, arguments[1].type, arguments[1].name};
        auto key_column_cast = castColumnAccurate(key_column, removeNullable(hierarchical_attribute.type));

        ColumnPtr hierarchy = dictionary->getHierarchy(key_column_cast, hierarchical_attribute.type);
        const auto & hierarchy_array = assert_cast<const ColumnArray &>(*hierarchy);
        const auto & hierarchy_offsets = hierarchy_array.getOffsets();
        const auto & hierarchy_elements = hierarchy_array.getData();

        auto result = result_type->createColumn();
        result->reserve(input_rows_count);

        IColumn::Offset previous_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            IColumn::Offset current_offset = hierarchy_offsets[i];

            /// The hierarchy of a key starts with the key itself and ends with its topmost ancestor.
            /// Therefore the last element of the hierarchy is the root.
            /// The hierarchy is empty only for keys that are absent from the dictionary; for them we return the default value.
            if (current_offset > previous_offset)
                result->insertFrom(hierarchy_elements, current_offset - 1);
            else
                result->insertDefault();

            previous_offset = current_offset;
        }

        return result;
    }

    mutable FunctionDictHelper helper;
};


class FunctionDictIsIn final : public IFunction
{
public:
    static constexpr auto name = "dictIsIn";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictIsIn>(context);
    }

    explicit FunctionDictIsIn(ContextPtr context_)
        : helper(context_) {}

    String getName() const override { return name; }

private:
    size_t getNumberOfArguments() const override { return 3; }

    bool useDefaultImplementationForConstants() const final { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const final { return {0}; }

    String getSignatureString() const override
    {
        return "(const String, Any, Any) -> UInt8";
    }

    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { helper.checkDictionaryAccess(arguments); }

    bool isDeterministic() const override { return false; }

    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        auto dictionary = helper.getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        auto key_column = ColumnWithTypeAndName{arguments[1].column->convertToFullColumnIfConst(), arguments[1].type, arguments[2].name};
        auto in_key_column = ColumnWithTypeAndName{arguments[2].column->convertToFullColumnIfConst(), arguments[2].type, arguments[2].name};

        auto hierarchical_attribute_non_nullable = removeNullable(hierarchical_attribute.type);
        auto key_column_cast = castColumnAccurate(key_column, hierarchical_attribute_non_nullable);
        auto in_key_column_cast = castColumnAccurate(in_key_column, hierarchical_attribute_non_nullable);

        ColumnPtr result = dictionary->isInHierarchy(key_column_cast, in_key_column_cast, hierarchical_attribute.type);

        return result;
    }

    mutable FunctionDictHelper helper;
};

class FunctionDictGetDescendantsExecutable final : public IExecutableFunction
{
public:
    FunctionDictGetDescendantsExecutable(
        String name_,
        size_t level_,
        DictionaryHierarchicalParentToChildIndexPtr hierarchical_parent_to_child_index_,
        std::shared_ptr<FunctionDictHelper> dictionary_helper_)
        : name(std::move(name_))
        , level(level_)
        , hierarchical_parent_to_child_index(std::move(hierarchical_parent_to_child_index_))
        , dictionary_helper(std::move(dictionary_helper_))
    {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 2}; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        auto dictionary = dictionary_helper->getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        auto key_column = ColumnWithTypeAndName{arguments[1].column->convertToFullColumnIfConst(), arguments[1].type, arguments[1].name};
        auto key_column_cast = castColumnAccurate(key_column, removeNullable(hierarchical_attribute.type));

        return dictionary->getDescendants(key_column_cast, removeNullable(hierarchical_attribute.type), level, hierarchical_parent_to_child_index);
    }

    String name;
    size_t level;
    DictionaryHierarchicalParentToChildIndexPtr hierarchical_parent_to_child_index;
    std::shared_ptr<FunctionDictHelper> dictionary_helper;
};

class FunctionDictGetDescendantsBase final : public IFunctionBase
{
public:
    FunctionDictGetDescendantsBase(
        String name_,
        const DataTypes & argument_types_,
        const DataTypePtr & result_type_,
        size_t level_,
        DictionaryHierarchicalParentToChildIndexPtr hierarchical_parent_to_child_index_,
        std::shared_ptr<FunctionDictHelper> helper_)
        : name(std::move(name_))
        , argument_types(argument_types_)
        , result_type(result_type_)
        , level(level_)
        , hierarchical_parent_to_child_index(std::move(hierarchical_parent_to_child_index_))
        , helper(std::move(helper_))
    {}

    String getName() const override { return name; }

    const DataTypes & getArgumentTypes() const override { return argument_types; }

    const DataTypePtr & getResultType() const override { return result_type; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// `isDeterministic` stays true: a table with this function in a sorting or partition key must still load.
    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_shared<FunctionDictGetDescendantsExecutable>(name, level, hierarchical_parent_to_child_index, helper);
    }

    String name;
    DataTypes argument_types;
    DataTypePtr result_type;
    size_t level;
    DictionaryHierarchicalParentToChildIndexPtr hierarchical_parent_to_child_index;
    std::shared_ptr<FunctionDictHelper> helper;
};

struct FunctionDictGetDescendantsStrategy
{
    static constexpr auto name = "dictGetDescendants";
    static constexpr size_t default_level = 0;
    static constexpr size_t number_of_arguments = 0;
    static constexpr bool is_variadic = true;
};

struct FunctionDictGetChildrenStrategy
{
    static constexpr auto name = "dictGetChildren";
    static constexpr size_t default_level = 1;
    static constexpr size_t number_of_arguments = 2;
    static constexpr bool is_variadic = false;
};

template <typename Strategy>
class FunctionDictGetDescendantsOverloadResolverImpl final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = Strategy::name;

    String getName() const override { return name; }

    size_t getNumberOfArguments() const override { return Strategy::number_of_arguments; }

    bool isVariadic() const override { return Strategy::is_variadic; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 2}; }

    bool isDeterministic() const override { return false; }

    bool isDeterministicInScopeOfQuery() const override { return false; }
    bool isDeterministicInScopeOfExecution() const override { return true; }

    /// Documentation-only — covers `dictGetDescendants` (variadic, with
    /// optional const-UInt level) and `dictGetChildren` (fixed level=1).
    String getSignatureString() const override
    {
        if constexpr (Strategy::is_variadic)
            return "(const String, UInt64, [const UInt]) -> Array(UInt64)";
        return "(const String, UInt64) -> Array(UInt64)";
    }

    explicit FunctionDictGetDescendantsOverloadResolverImpl(ContextPtr context)
        : dictionary_helper(std::make_shared<FunctionDictHelper>(std::move(context)))
    {}

    static FunctionOverloadResolverPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionDictGetDescendantsOverloadResolverImpl>(std::move(context));
    }

    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { dictionary_helper->checkDictionaryAccess(arguments); }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
    {
        auto dictionary = dictionary_helper->getDictionary(arguments[0].column);

        FunctionDictHelper::checkDictionaryHierarchySupport(dictionary);

        auto hierarchical_parent_to_child_index = dictionary->getHierarchicalIndex();

        size_t level = Strategy::default_level;

        if (arguments.size() == 3)
        {
            if (!arguments[2].column || !isColumnConst(*arguments[2].column))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type of third argument of function {}. Expected const unsigned integer.",
                    getName());

            Int64 value = arguments[2].column->getInt(0);
            if (value < 0)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type of third argument of function {}. Expected const unsigned integer.",
                    getName());

            level = static_cast<size_t>(value);
        }

        DataTypes argument_types;
        argument_types.reserve(arguments.size());

        for (const auto & argument : arguments)
            argument_types.emplace_back(argument.type);

        return std::make_shared<FunctionDictGetDescendantsBase>(name, argument_types, result_type, level, hierarchical_parent_to_child_index, dictionary_helper);
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        size_t arguments_size = arguments.size();
        if (arguments_size < 2 || arguments_size > 3)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Illegal arguments size of function {}. Expects 2 or 3 arguments size. Actual size {}",
                getName(),
                arguments_size);
        }

        if (!isString(arguments[0].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type of first argument of function {}. Expected const String. Actual type {}",
                getName(),
                arguments[0].type->getName());

        if (arguments.size() == 3 && !isInteger(arguments[2].type))
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type of third argument of function {}. Expected const unsigned integer. Actual type {}",
                getName(),
                arguments[2].type->getName());
        }

        auto dictionary = dictionary_helper->getDictionary(arguments[0].column);
        const auto & hierarchical_attribute = FunctionDictHelper::getDictionaryHierarchicalAttribute(dictionary);

        return make_intrusive<DataTypeArray>(removeNullable(hierarchical_attribute.type));
    }

    std::shared_ptr<FunctionDictHelper> dictionary_helper;
};

using FunctionDictGetDescendantsOverloadResolver = FunctionDictGetDescendantsOverloadResolverImpl<FunctionDictGetDescendantsStrategy>;
using FunctionDictGetChildrenOverloadResolver = FunctionDictGetDescendantsOverloadResolverImpl<FunctionDictGetChildrenStrategy>;

}
