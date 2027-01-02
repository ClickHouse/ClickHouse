#include <Storages/MergeTree/MergeTreeIndexBloomFilterText.h>

#include <Columns/ColumnArray.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/RegexpUtils.h>
#include <Common/isValidUTF8.h>
#include <Common/likePatternToRegexp.h>
#include <Common/quoteString.h>
#include <Functions/Regexps.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/TokenizerFactory.h>
#include <Core/Defines.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Interpreters/Set.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTSelectQuery.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/RPNBuilder.h>

#include <Poco/Logger.h>
#include <Common/StringUtils.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

MergeTreeIndexGranuleBloomFilterText::MergeTreeIndexGranuleBloomFilterText(
    const String & index_name_,
    size_t columns_number,
    const BloomFilterParameters & params_)
    : index_name(index_name_)
    , params(params_)
    , bloom_filters(
        columns_number, BloomFilter(params))
    , has_elems(false)
{
}

void MergeTreeIndexGranuleBloomFilterText::serializeBinary(WriteBuffer & ostr) const
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty fulltext index {}.", backQuote(index_name));

    for (const auto & bloom_filter : bloom_filters)
        ostr.write(reinterpret_cast<const char *>(bloom_filter.getFilter().data()), params.filter_size);
}

void MergeTreeIndexGranuleBloomFilterText::deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version)
{
    if (version != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);

    for (auto & bloom_filter : bloom_filters)
    {
        istr.readStrict(reinterpret_cast<char *>(bloom_filter.getFilter().data()), params.filter_size);
    }
    has_elems = true;
}


size_t MergeTreeIndexGranuleBloomFilterText::memoryUsageBytes() const
{
    size_t sum = 0;
    for (const auto & bloom_filter : bloom_filters)
        sum += bloom_filter.memoryUsageBytes();
    return sum;
}


MergeTreeIndexAggregatorBloomFilterText::MergeTreeIndexAggregatorBloomFilterText(
    const Names & index_columns_,
    const String & index_name_,
    const BloomFilterParameters & params_,
    TokenizerPtr tokenizer_)
    : index_columns(index_columns_)
    , index_name (index_name_)
    , params(params_)
    , owned_tokenizer(tokenizer_ && tokenizer_->isStateful() ? tokenizer_->clone() : nullptr)
    , tokenizer(owned_tokenizer ? owned_tokenizer.get() : tokenizer_)
    , granule(
        std::make_shared<MergeTreeIndexGranuleBloomFilterText>(
            index_name, index_columns.size(), params))
{
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorBloomFilterText::getGranuleAndReset()
{
    auto new_granule = std::make_shared<MergeTreeIndexGranuleBloomFilterText>(
        index_name, index_columns.size(), params);
    new_granule.swap(granule);
    return new_granule;
}

void MergeTreeIndexAggregatorBloomFilterText::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The provided position is not less than the number of block rows. "
                "Position: {}, Block rows: {}.", *pos, block.rows());

    size_t rows_read = std::min(limit, block.rows() - *pos);

    for (size_t col = 0; col < index_columns.size(); ++col)
    {
        const auto & column_with_type = block.getByName(index_columns[col]);
        const auto & column = column_with_type.column;
        size_t current_position = *pos;

        if (isArray(column_with_type.type))
        {
            const auto & column_array = assert_cast<const ColumnArray &>(*column);
            const auto & column_offsets = column_array.getOffsets();
            const auto & column_key = column_array.getData();

            for (size_t i = 0; i < rows_read; ++i)
            {
                size_t element_start_row = column_offsets[static_cast<ssize_t>(current_position) - 1];
                size_t elements_size = column_offsets[current_position] - element_start_row;

                for (size_t row_num = 0; row_num < elements_size; ++row_num)
                {
                    auto ref = column_key.getDataAt(element_start_row + row_num);
                    forEachTokenToBloomFilter(*tokenizer, ref.data(), ref.size(), granule->bloom_filters[col]);
                }

                current_position += 1;
            }
        }
        else
        {
            for (size_t i = 0; i < rows_read; ++i)
            {
                auto ref = column->getDataAt(current_position + i);
                forEachTokenToBloomFilter(*tokenizer, ref.data(), ref.size(), granule->bloom_filters[col]);
            }
        }
    }

    granule->has_elems = true;
    *pos += rows_read;
}

MergeTreeConditionBloomFilterText::MergeTreeConditionBloomFilterText(
    const ActionsDAG::Node * predicate,
    ContextPtr context,
    const Block & index_sample_block,
    const BloomFilterParameters & params_,
    TokenizerPtr token_extactor_,
    IsShadowingColumn is_column_shadowing_map_subcolumn_,
    JSONIndexArgumentTypes json_argument_types_)
    : index_columns(index_sample_block.getNames())
    , json_argument_types(std::move(json_argument_types_))
    , index_data_types(index_sample_block.getNamesAndTypesList().getTypes())
    , params(params_)
    , owned_tokenizer(token_extactor_ && token_extactor_->isStateful() ? token_extactor_->clone() : nullptr)
    , tokenizer(owned_tokenizer ? owned_tokenizer.get() : token_extactor_)
    , is_column_shadowing_map_subcolumn(std::move(is_column_shadowing_map_subcolumn_))
{
    if (!predicate)
    {
        rpn.push_back(RPNElement::FUNCTION_UNKNOWN);
        return;
    }

    RPNBuilder<RPNElement> builder(
        predicate,
        context,
        [&](const RPNBuilderTreeNode & node, RPNElement & out)
        {
            if (!extractAtomFromTree(node, out))
                return false;
            out.cannot_reject_granule = !canRejectSomeGranule(out);
            return true;
        });
    rpn = std::move(builder).extractRPN();
}

bool MergeTreeConditionBloomFilterText::canRejectSomeGranule(RPNElement & out)
{
    auto is_unconstraining = [](const BloomFilter & filter) { return filter.isEmpty(); };

    switch (out.function)
    {
        case RPNElement::FUNCTION_EQUALS:
        case RPNElement::FUNCTION_NOT_EQUALS:
        case RPNElement::FUNCTION_HAS:
            return !is_unconstraining(*out.bloom_filter);

        case RPNElement::FUNCTION_MATCH:
            /// When alternatives are present, `bloom_filter` is allocated but empty and unused.
            if (!out.set_bloom_filters.empty())
                return std::ranges::none_of(out.set_bloom_filters[0], is_unconstraining);
            return out.bloom_filter && !is_unconstraining(*out.bloom_filter);

        case RPNElement::FUNCTION_MULTI_SEARCH:
        case RPNElement::FUNCTION_HAS_ANY:
            /// An empty needle list makes the function always false, so it does reject every granule.
            return std::ranges::none_of(out.set_bloom_filters[0], is_unconstraining);

        case RPNElement::FUNCTION_HAS_ALL:
            std::erase_if(out.set_bloom_filters[0], is_unconstraining);
            return !out.set_bloom_filters[0].empty();

        case RPNElement::FUNCTION_IN:
        case RPNElement::FUNCTION_NOT_IN:
        {
            const size_t num_rows = out.set_bloom_filters.back().size();
            for (size_t row = 0; row < num_rows; ++row)
            {
                bool row_unconstraining = true;
                for (const auto & column : out.set_bloom_filters)
                    row_unconstraining = row_unconstraining && is_unconstraining(column[row]);
                if (row_unconstraining)
                    return false;
            }
            return true;
        }

        case RPNElement::FUNCTION_UNKNOWN:
        case RPNElement::FUNCTION_NOT:
        case RPNElement::FUNCTION_AND:
        case RPNElement::FUNCTION_OR:
        case RPNElement::ALWAYS_FALSE:
        case RPNElement::ALWAYS_TRUE:
            return true;
        /// No `default:` to make the compiler warn if not all enum values are handled.
    }
}

bool MergeTreeConditionBloomFilterText::alwaysUnknownOrTrue() const
{
    return rpnEvaluatesAlwaysUnknownOrTrue(
        rpn,
        {RPNElement::FUNCTION_EQUALS,
         RPNElement::FUNCTION_NOT_EQUALS,
         RPNElement::FUNCTION_HAS,
         RPNElement::FUNCTION_IN,
         RPNElement::FUNCTION_NOT_IN,
         RPNElement::FUNCTION_MULTI_SEARCH,
         RPNElement::FUNCTION_MATCH,
         RPNElement::FUNCTION_HAS_ANY,
         RPNElement::FUNCTION_HAS_ALL,
         RPNElement::ALWAYS_FALSE});
}

/// Keep in-sync with MergeTreeIndexConditionGin::mayBeTrueOnGranuleInPart
bool MergeTreeConditionBloomFilterText::mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    std::shared_ptr<MergeTreeIndexGranuleBloomFilterText> granule
            = std::dynamic_pointer_cast<MergeTreeIndexGranuleBloomFilterText>(idx_granule);
    if (!granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "BloomFilter index condition got a granule with the wrong type.");

    /// Check like in KeyCondition.
    std::vector<BoolMask> rpn_stack;
    size_t element_idx = 0;
    for (const auto & element : rpn)
    {
        if (element.cannot_reject_granule)
        {
            /// May-be-true and may-be-false, so that a surrounding NOT does not reject the granule.
            rpn_stack.emplace_back(true, true);
            if (update_partial_disjunction_result_fn)
            {
                update_partial_disjunction_result_fn(element_idx, /*can_be_true=*/ true, /*is_unknown=*/ false);
                ++element_idx;
            }
            continue;
        }

        switch (element.function)
        {
            case RPNElement::FUNCTION_UNKNOWN:
                rpn_stack.emplace_back(true, true);
                break;
            case RPNElement::FUNCTION_EQUALS:
            case RPNElement::FUNCTION_NOT_EQUALS:
            case RPNElement::FUNCTION_HAS:
                rpn_stack.emplace_back(granule->bloom_filters[element.key_column].contains(*element.bloom_filter), true);

                if (element.function == RPNElement::FUNCTION_NOT_EQUALS)
                    rpn_stack.back() = !rpn_stack.back();
                break;
            case RPNElement::FUNCTION_IN:
            case RPNElement::FUNCTION_NOT_IN:
            {
                std::vector<bool> result(element.set_bloom_filters.back().size(), true);

                for (size_t column = 0; column < element.set_key_position.size(); ++column)
                {
                    const size_t key_idx = element.set_key_position[column];

                    const auto & bloom_filters = element.set_bloom_filters[column];
                    for (size_t row = 0; row < bloom_filters.size(); ++row)
                        result[row] = result[row] && granule->bloom_filters[key_idx].contains(bloom_filters[row]);
                }

                rpn_stack.emplace_back(
                        std::find(std::cbegin(result), std::cend(result), true) != std::end(result), true);
                if (element.function == RPNElement::FUNCTION_NOT_IN)
                    rpn_stack.back() = !rpn_stack.back();
                break;
            }
            case RPNElement::FUNCTION_MULTI_SEARCH:
            case RPNElement::FUNCTION_HAS_ANY:
            case RPNElement::FUNCTION_HAS_ALL:
            {
                std::vector<bool> result(element.set_bloom_filters.back().size(), true);

                const auto & bloom_filters = element.set_bloom_filters[0];

                for (size_t row = 0; row < bloom_filters.size(); ++row)
                    result[row] = result[row] && granule->bloom_filters[element.key_column].contains(bloom_filters[row]);

                if (element.function == RPNElement::FUNCTION_HAS_ALL)
                    rpn_stack.emplace_back(std::find(std::cbegin(result), std::cend(result), false) == std::end(result), true);
                else
                    rpn_stack.emplace_back(std::find(std::cbegin(result), std::cend(result), true) != std::end(result), true);
                break;
            }
            case RPNElement::FUNCTION_MATCH:
                if (!element.set_bloom_filters.empty())
                {
                    /// Alternative substrings
                    std::vector<bool> result(element.set_bloom_filters.back().size(), true);

                    const auto & bloom_filters = element.set_bloom_filters[0];

                    for (size_t row = 0; row < bloom_filters.size(); ++row)
                        result[row] = result[row] && granule->bloom_filters[element.key_column].contains(bloom_filters[row]);

                    rpn_stack.emplace_back(std::find(std::cbegin(result), std::cend(result), true) != std::end(result), true);
                }
                else if (element.bloom_filter)
                {
                    /// Required substrings
                    rpn_stack.emplace_back(granule->bloom_filters[element.key_column].contains(*element.bloom_filter), true);
                }
                break;
            case RPNElement::FUNCTION_NOT:
                rpn_stack.back() = !rpn_stack.back();
                break;
            case RPNElement::FUNCTION_AND:
            {
                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();
                rpn_stack.back() = arg1 & arg2;
                break;
            }
            case RPNElement::FUNCTION_OR:
            {
                auto arg1 = rpn_stack.back();
                rpn_stack.pop_back();
                auto arg2 = rpn_stack.back();
                rpn_stack.back() = arg1 | arg2;
                break;
            }
            case RPNElement::ALWAYS_FALSE:
                rpn_stack.emplace_back(false, true);
                break;
            case RPNElement::ALWAYS_TRUE:
                rpn_stack.emplace_back(true, false);
                break;
            /// No `default:` to make the compiler warn if not all enum values are handled.
        }

        if (update_partial_disjunction_result_fn)
        {
            update_partial_disjunction_result_fn(element_idx, rpn_stack.back().can_be_true, element.function == RPNElement::FUNCTION_UNKNOWN);
            ++element_idx;
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in BloomFilterCondition::mayBeTrueOnGranule");

    return rpn_stack[0].can_be_true;
}

std::optional<size_t> MergeTreeConditionBloomFilterText::getKeyIndex(const std::string & key_column_name)
{
    const auto it = std::ranges::find(index_columns, key_column_name);
    return it == index_columns.end() ? std::nullopt : std::make_optional<size_t>(std::ranges::distance(index_columns.cbegin(), it));
}

/// The granule tokenizes the raw bytes of the indexed column, so a probe must be built from bytes of
/// that same encoding. Returns false when the constant cannot be represented there, in which case the
/// caller must not use the index: declining costs pruning, probing foreign bytes loses rows.
static bool convertConstantToIndexDomain(
    const DataTypePtr & indexed_type, const DataTypePtr & constant_type, const Field & constant, String & out_bytes)
{
    const DataTypePtr actual_type = BloomFilter::getPrimitiveType(indexed_type);

    if (WhichDataType(actual_type).isStringOrFixedString())
    {
        if (constant.getType() != Field::Types::String)
            return false;
        out_bytes = constant.safeGet<String>();
        return true;
    }

    /// A `FixedString` constant arrives without the trailing zeros that string comparison ignores, while
    /// this domain deserializes the type's declared width. Zero-extend it back, as the conversion to
    /// `FixedString` does for a shorter value.
    Field widened = constant;
    if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(&removeNullable(removeLowCardinality(*constant_type)));
        fixed_string_type && widened.getType() == Field::Types::String
        && widened.safeGet<String>().size() < fixed_string_type->getN())
    {
        String bytes = widened.safeGet<String>();
        bytes.resize(fixed_string_type->getN());
        widened = std::move(bytes);
    }

    /// `try` because index analysis can run for constants the comparison itself would never evaluate.
    Field converted = tryConvertFieldToType(widened, *actual_type, constant_type.get());
    if (converted.isNull())
        return false;

    auto column = actual_type->createColumn();
    if (!column->tryInsert(converted))
        return false;
    out_bytes = column->getDataAt(0);
    return true;
}

/// True when the constant lands on the index domain's default value. The comparison is on the encoded
/// bytes, so it holds for domains where the default has no textual spelling of its own, such as the 16
/// zero bytes of `IPv6`.
static bool constantIsIndexDomainDefault(
    const DataTypePtr & indexed_type, const DataTypePtr & constant_type, const Field & constant)
{
    String constant_bytes;
    if (!convertConstantToIndexDomain(indexed_type, constant_type, constant, constant_bytes))
        return false;

    auto column = BloomFilter::getPrimitiveType(indexed_type)->createColumn();
    column->insertDefault();
    return constant_bytes == column->getDataAt(0);
}

bool MergeTreeConditionBloomFilterText::extractAtomFromTree(const RPNBuilderTreeNode & node, RPNElement & out)
{
    {
        Field const_value;
        DataTypePtr const_type;

        if (node.tryGetConstant(const_value, const_type))
        {
            /// Check constant like in KeyCondition

            if (const_value.getType() == Field::Types::UInt64)
            {
                out.function = const_value.safeGet<UInt64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }

            if (const_value.getType() == Field::Types::Int64)
            {
                out.function = const_value.safeGet<Int64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }

            if (const_value.getType() == Field::Types::Float64)
            {
                out.function = const_value.safeGet<Float64>() != 0.0 ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }
        }
    }

    if (node.isFunction())
    {
        auto function_node = node.toFunctionNode();
        auto function_name = function_node.getFunctionName();

        size_t arguments_size = function_node.getArgumentsSize();

        /// Handle isNotNull for JSON subcolumns: isNotNull(json.some.path)
        /// When a JSON path is absent, the value is NULL (for Dynamic/Nullable types),
        /// so isNotNull(NULL) = false — always safe to skip granules where path is absent.
        if (function_name == "isNotNull" && arguments_size == 1)
        {
            auto arg = function_node.getArgumentAt(0);
            if (auto json_info = tryMatchNodeToJSONIndex(arg, index_columns, "JSONAllPaths", json_argument_types))
            {
                /// Where a missing path does not read NULL, e.g. for a non-Nullable type, isNotNull holds there.
                auto missing_path_column = createMissingJSONPathColumn(arg);
                if (!missing_path_column || !missing_path_column->isNullAt(0))
                    return false;

                out.key_column = json_info->header_position;
                out.function = RPNElement::FUNCTION_EQUALS;
                out.bloom_filter = std::make_unique<BloomFilter>(params);
                tokenizer->stringToBloomFilter(json_info->path.data(), json_info->path.size(), *out.bloom_filter);
                return true;
            }
        }

        /// `LIKE pattern ESCAPE 'c'` and `NOT LIKE pattern ESCAPE 'c'` arrive here as a 3-argument
        /// call `like(col, pattern, escape_char)` / `notLike(...)`. Fold the escape character into the
        /// pattern and dispatch through the existing 2-argument handler. `ilike` is intentionally not
        /// handled here because this index does not support case-insensitive LIKE.
        if (arguments_size == 3 && (function_name == "like" || function_name == "notLike"))
        {
            auto lhs_argument = function_node.getArgumentAt(0);
            auto pattern_argument = function_node.getArgumentAt(1);
            auto escape_argument = function_node.getArgumentAt(2);

            Field pattern_field;
            DataTypePtr pattern_type;
            Field escape_field;
            DataTypePtr escape_type;
            if (pattern_argument.tryGetConstant(pattern_field, pattern_type)
                && escape_argument.tryGetConstant(escape_field, escape_type)
                && pattern_field.getType() == Field::Types::String
                && escape_field.getType() == Field::Types::String)
            {
                const String & escape_str = escape_field.safeGet<String>();
                /// Mirror the execution-layer validation in `FunctionsStringSearch::executeImpl`, otherwise
                /// skipping the granule would drop a `like` call that should have raised `BAD_ARGUMENTS`.
                if (escape_str.size() != 1 || static_cast<unsigned char>(escape_str[0]) > 0x7F)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The ESCAPE argument of function {} must be a single ASCII character, got '{}'",
                        function_name, escape_str);

                Field rewritten_field(likePatternWithCustomEscapeToLikePattern(
                    pattern_field.safeGet<String>(), escape_str[0]));
                if (traverseTreeEquals(function_name, lhs_argument, pattern_type, rewritten_field, out, function_node.getDAGNode()))
                    return true;
            }
            return false;
        }

        if (arguments_size != 2)
            return false;

        auto left_argument = function_node.getArgumentAt(0);
        auto right_argument = function_node.getArgumentAt(1);

        if (functionIsInOrGlobalInOperator(function_name))
        {
            if (tryPrepareSetBloomFilter(left_argument, right_argument, out))
            {
                /// `transform_null_in = 1` renames the family; a NULL element is refused above.
                const bool negated = function_name == "notIn" || function_name == "globalNotIn"
                    || function_name == "notNullIn" || function_name == "globalNotNullIn";
                out.function = negated ? RPNElement::FUNCTION_NOT_IN : RPNElement::FUNCTION_IN;
                return true;
            }
        }
        else if (function_name == "equals" ||
                 function_name == "notEquals" ||
                 function_name == "has" ||
                 function_name == "mapContains" ||
                 function_name == "mapContainsKey" ||
                 function_name == "mapContainsKeyLike" ||
                 function_name == "mapContainsValue" ||
                 function_name == "mapContainsValueLike" ||
                 function_name == "match" ||
                 function_name == "fullMatch" ||
                 function_name == "like" ||
                 function_name == "notLike" ||
                 function_name.starts_with("hasToken") ||
                 function_name == "startsWith" ||
                 function_name == "endsWith" ||
                 function_name == "multiSearchAny" ||
                 function_name == "hasAny" ||
                 function_name == "hasAll")
        {
            Field const_value;
            DataTypePtr const_type;

            if (right_argument.tryGetConstant(const_value, const_type))
            {
                if (traverseTreeEquals(function_name, left_argument, const_type, const_value, out, function_node.getDAGNode()))
                    return true;
            }
            else if (left_argument.tryGetConstant(const_value, const_type) &&
                (function_name == "equals" || function_name == "has" || function_name == "hasAny" || function_name == "notEquals"))
            {
                if (traverseTreeEquals(function_name, right_argument, const_type, const_value, out, function_node.getDAGNode()))
                    return true;
            }
        }
    }

    return false;
}

namespace
{

bool isLikePatternFunction(const String & function_name)
{
    return function_name == "like"
        || function_name == "notLike"
        || function_name == "mapContainsKeyLike"
        || function_name == "mapContainsValueLike";
}

bool canTokenizeNeedle(const ITokenizer & tokenizer, std::string_view needle)
{
    return !tokenizer.requiresValidUTF8() || UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(needle.data()), needle.size());
}

/// `String = FixedString(N)` ignores the constant's trailing zero padding, so the search terms must be taken from the value without it.
Field stripFixedStringPaddingForTerms(const Field & field, const DataTypePtr & type)
{
    auto inner_type = removeNullable(removeLowCardinality(type));

    if (isFixedString(inner_type) && field.getType() == Field::Types::String)
    {
        String value = field.safeGet<String>();
        trimRight(value, '\0');
        return Field(std::move(value));
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(inner_type.get());
        array_type && field.getType() == Field::Types::Array)
    {
        Array stripped;
        const auto & elements = field.safeGet<Array>();
        stripped.reserve(elements.size());
        for (const auto & element : elements)
            stripped.push_back(stripFixedStringPaddingForTerms(element, array_type->getNestedType()));
        return Field(std::move(stripped));
    }

    return field;
}

/// These functions compare a `FixedString` constant through the `String` supertype, which drops the trailing zero padding.
bool functionIgnoresFixedStringPadding(const String & function_name)
{
    return function_name == "equals" || function_name == "notEquals" || function_name == "hasAny" || function_name == "hasAll";
}

/// A key the row does not have reads as the map value type's default. A matching atom's granule mask claims
/// "nothing here matches" when the key term is absent, a negating atom's claims the mirror, so each is unusable
/// on the opposite condition. A shape this cannot evaluate declines, which only costs pruning.
/// `element_source` is the map or map subcolumn the element is read from: only its default stands for a row without the key.
bool mapElementDefaultBreaksIndex(
    const String & function_name,
    const ActionsDAG::Node * predicate_node,
    const ActionsDAG::Node * element_source,
    const ContextPtr & context)
{
    const bool negating = function_name == "notEquals" || function_name == "notLike";

    if (!predicate_node || !predicate_node->function_base || !predicate_node->isDeterministic()
        || !WhichDataType(removeLowCardinalityAndNullable(predicate_node->result_type)).isUInt8())
        return true;

    auto subdag = ActionsDAG::cloneSubDAG({predicate_node}, /* remove_aliases = */ true);
    const auto required_columns = subdag.getRequiredColumns();
    const auto & outputs = subdag.getOutputs();
    if (required_columns.size() != 1 || outputs.size() != 1)
        return true;

    const auto & required_column = required_columns.front();
    const auto output_name = outputs.front()->result_name;

    while (element_source && element_source->type == ActionsDAG::ActionType::ALIAS)
        element_source = element_source->children.front();
    if (!element_source || element_source->type != ActionsDAG::ActionType::INPUT || element_source->result_name != required_column.name)
        return true;

    /// The evaluation below runs the predicate's own functions, so a predicate holding one that analysis
    /// may not run is declined instead; `sleep` refuses constant folding for exactly that reason.
    for (const auto & node : subdag.getNodes())
    {
        /// It would turn the one default row into several, and only the first is read.
        if (node.type == ActionsDAG::ActionType::ARRAY_JOIN)
            return true;

        if (node.type == ActionsDAG::ActionType::FUNCTION
            && (!node.function_base->isDeterministic() || !node.function_base->isSuitableForConstantFolding()))
            return true;
    }

    if (!prepareSetsForDefaultValueEvaluation(subdag, context))
        return true;

    Block block{{required_column.type->createColumnConstWithDefaultValue(1), required_column.type, required_column.name}};

    /// A function reading the map can throw on the substituted default though no stored row reaches that
    /// input, such as a division by a length only an empty map has. Analysis must raise nothing the scan would not.
    try
    {
        ExpressionActions(std::move(subdag)).execute(block);
    }
    catch (const Exception &)
    {
        /// The check throws for a killed query and for the 'throw' overflow mode; under 'break' it
        /// returns false instead, and that mode asks for a partial result rather than an error.
        if (auto process_list_element = context->getProcessListElementSafe())
            process_list_element->checkTimeLimit();
        return true;
    }

    const bool default_matches = block.getByName(output_name).column->getBool(0);
    return negating ? !default_matches : default_matches;
}

/// Whether the index holds the key as text, so a substring or token of the key's text describes it.
bool indexedKeyIsTextComparable(const DataTypePtr & index_data_type)
{
    DataTypePtr key_type = index_data_type;
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(key_type.get()))
        key_type = array_type->getNestedType();
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(key_type.get()))
        key_type = low_cardinality_type->getDictionaryType();
    return WhichDataType(key_type).isStringOrFixedString();
}

}

bool MergeTreeConditionBloomFilterText::traverseTreeEquals(
    const String & function_name,
    const RPNBuilderTreeNode & wrapped_key_node,
    const DataTypePtr & value_type,
    const Field & value_field,
    RPNElement & out,
    const ActionsDAG::Node * predicate_node)
{
    const auto key_node = unwrapLosslessConversion(wrapped_key_node);

    /// `LIKE` matches the string representation of the whole value. The index stores the raw bytes
    /// of `IPv6` and the individual elements of `Array(String)`, so check the haystack before unwrapping arrays.
    if ((function_name == "like" || function_name == "notLike")
        && !isStringOrFixedString(removeLowCardinalityAndNullable(key_node.getDAGNode()->result_type)))
        return false;

    /// Try JSON subcolumn detection early, before the string-type check.
    /// JSON path comparison values may not be strings (e.g., json.a.b = 1 where value is UInt8),
    /// but we tokenize the *path* string against the JSONAllPaths index, not the value.
    if (function_name == "equals")
    {
        if (auto json_info = tryMatchNodeToJSONIndex(key_node, index_columns, "JSONAllPaths", json_argument_types))
        {
            if (!isJSONPathFilterSafe(key_node, value_field, value_type))
                return false;

            out.key_column = json_info->header_position;
            out.function = RPNElement::FUNCTION_EQUALS;
            out.bloom_filter = std::make_unique<BloomFilter>(params);
            tokenizer->stringToBloomFilter(json_info->path.data(), json_info->path.size(), *out.bloom_filter);
            return true;
        }
    }

    auto value_data_type = WhichDataType(value_type);
    if (!value_data_type.isStringOrFixedString() && !value_data_type.isArray())
        return false;

    /// Every allowed tokenizer `ngrams`, `splitByNonAlpha` and `sparseGrams` emit the terms of the unpadded value as terms of the padded one.
    Field const_value = functionIgnoresFixedStringPadding(function_name)
        ? stripFixedStringPaddingForTerms(value_field, value_type)
        : value_field;
    /// Travels with `const_value`: the map branches below replace the value with the map key, whose
    /// type is not the compared expression's type. `convertFieldToType` dispatches on this.
    DataTypePtr const_source_type = value_type;
    /// An index on `lower` of the compared expression itself is probed with the original value, not the map key.
    const Field original_needle = const_value;

    /// The tokenizer would tokenize such a pattern differently than the scan does and could prune a
    /// granule holding matching rows.
    if (isLikePatternFunction(function_name) && const_value.getType() == Field::Types::String)
    {
        const auto & pattern = const_value.safeGet<String>();
        if (likePatternHasUnknownBackslashEscape(pattern) || !canTokenizeNeedle(*tokenizer, pattern))
            return false;
    }

    const auto column_name = key_node.getColumnName();
    auto key_index = getKeyIndex(column_name);
    bool substituted_map_key = false;
    const auto map_key_index = getKeyIndex(fmt::format("mapKeys({})", column_name));
    const auto map_value_index = getKeyIndex(fmt::format("mapValues({})", column_name));
    bool reads_map_element_against_values_index = false;

    if (key_node.isFunction())
    {
        auto key_function_node = key_node.toFunctionNode();
        auto key_function_node_function_name = key_function_node.getFunctionName();

        if (key_function_node_function_name == "arrayElement")
        {
            auto first_argument = key_function_node.getArgumentAt(0);
            const auto map_column_name = first_argument.getColumnName();
            const auto map_keys_index = getKeyIndex(fmt::format("mapKeys({})", map_column_name));
            const auto map_values_index = getKeyIndex(fmt::format("mapValues({})", map_column_name));
            if (!map_keys_index && !map_values_index)
                return false;

            /// The substituted key replaces the needle, which an array-consuming atom would read as an `Array`.
            if (map_keys_index && value_data_type.isArray())
                return false;

            /// The check below runs the subscript on an empty map, where a nullable one can be NULL while a stored row's is a key.
            const auto subscript = key_function_node.getArgumentAt(1);
            if (!subscript.isConstant() && isNullableOrLowCardinalityNullable(subscript.getDAGNode()->result_type))
                return false;

            /// `arrayElement` returns the map value type's default for a key the row does not have.
            if (mapElementDefaultBreaksIndex(function_name, predicate_node, first_argument.getDAGNode(), key_node.getContext()))
                return false;

            if (map_keys_index)
            {
                auto second_argument = key_function_node.getArgumentAt(1);
                DataTypePtr const_type;
                if (!second_argument.tryGetConstant(const_value, const_type))
                    return false;

                key_index = map_keys_index;
                substituted_map_key = true;

                auto const_data_type = WhichDataType(const_type);
                if (const_value.isNull() || (!const_data_type.isStringOrFixedString() && !const_data_type.isArray()))
                    return false;

                const_source_type = const_type;
            }
            else
            {
                key_index = map_values_index;
                reads_map_element_against_values_index = true;
            }
        }
    }

    /// Try to parse map subcolumn reference like `map.key_<serialized_key>`.
    if (!key_index)
    {
        if (auto parsed = tryParseMapSubcolumnName(column_name, is_column_shadowing_map_subcolumn))
        {
            auto & [map_column_name, serialized_key] = *parsed;
            const auto map_keys_index = getKeyIndex(fmt::format("mapKeys({})", map_column_name));
            const auto map_values_index = getKeyIndex(fmt::format("mapValues({})", map_column_name));
            if (!map_keys_index && !map_values_index)
                return false;

            /// Same restriction as the `arrayElement` branch: the substituted key is not an `Array`.
            if (map_keys_index && value_data_type.isArray())
                return false;

            /// The subcolumn reads the map value type's default for an absent key, as `arrayElement` does.
            if (mapElementDefaultBreaksIndex(function_name, predicate_node, key_node.getDAGNode(), key_node.getContext()))
                return false;

            if (map_keys_index)
            {
                key_index = map_keys_index;
                const_value = serialized_key;
                substituted_map_key = true;
                const_source_type = make_intrusive<DataTypeString>();
            }
            else
            {
                key_index = map_values_index;
                reads_map_element_against_values_index = true;
            }
        }
    }

    /// The default above is the compared expression's, which is the map value type only for a string
    /// valued map. A key the row does not have still reads as the map value type's default, a value the
    /// index does not hold, so such a comparison must not prune.
    if (reads_map_element_against_values_index
        && constantIsIndexDomainDefault(index_data_types[*key_index], const_source_type, const_value))
        return false;

    /// A substituted key is the needle from here on, and the index holds the key column's own bytes. The atoms
    /// that tokenize a substring or token of the needle's text therefore cannot describe a key that is not text.
    if (substituted_map_key && !indexedKeyIsTextComparable(index_data_types[*key_index])
        && function_name != "equals" && function_name != "notEquals" && function_name != "like"
        && function_name != "notLike" && function_name != "match" && function_name != "fullMatch")
        return false;

    const auto is_has_token_case_insensitive = function_name.starts_with("hasTokenCaseInsensitive");
    auto lowercase_key_index = getKeyIndex(fmt::format("lower({})", column_name));
    /// `lowerUTF8` folds ASCII letters as `hasTokenCaseInsensitive` does but non-ASCII ones differently (e.g. final sigma),
    /// so an index on it can only be used for an ASCII needle. Only for `tokenbf_v1`: `lowerUTF8` can change the byte
    /// length of characters, which shifts the n-grams of invalid UTF-8 in `ngrambf_v1`.
    if (is_has_token_case_insensitive && !lowercase_key_index && tokenizer->getType() == ITokenizer::Type::SplitByNonAlpha
        && original_needle.getType() == Field::Types::String
        && std::ranges::all_of(original_needle.safeGet<String>(), [](char c) { return isASCII(c); }))
        lowercase_key_index = getKeyIndex(fmt::format("lowerUTF8({})", column_name));
    if (const auto is_case_insensitive_scenario = is_has_token_case_insensitive && lowercase_key_index;
        function_name.starts_with("hasToken") && ((!is_has_token_case_insensitive && key_index) || is_case_insensitive_scenario))
    {
        out.key_column = is_case_insensitive_scenario ? *lowercase_key_index : *key_index;
        out.function = RPNElement::FUNCTION_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);

        auto value = (is_case_insensitive_scenario ? original_needle : const_value).safeGet<String>();
        if (is_case_insensitive_scenario)
            std::ranges::transform(value, value.begin(), [](const auto & c) { return static_cast<char>(std::tolower(c)); });

        tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }

    if (!key_index && !map_key_index && !map_value_index)
        return false;

    if (map_key_index)
    {
        if (function_name == "has" || function_name == "mapContainsKey" || function_name == "mapContains")
        {
            out.key_column = *map_key_index;
            out.function = RPNElement::FUNCTION_HAS;
            out.bloom_filter = std::make_unique<BloomFilter>(params);
            auto & value = const_value.safeGet<String>();
            tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
            return true;
        }
        if (function_name == "mapContainsKeyLike")
        {
            out.key_column = *map_key_index;
            out.function = RPNElement::FUNCTION_HAS;
            out.bloom_filter = std::make_unique<BloomFilter>(params);
            auto & value = const_value.safeGet<String>();
            tokenizer->stringLikeToBloomFilter(value.data(), value.size(), *out.bloom_filter);
            return true;
        }
        // When map_key_index is set, we shouldn't use ngram/token bf for other functions
        return false;
    }
    if (map_value_index)
    {
        if (function_name == "mapContainsValue")
        {
            out.key_column = *map_value_index;
            out.function = RPNElement::FUNCTION_HAS;
            out.bloom_filter = std::make_unique<BloomFilter>(params);
            auto & value = const_value.safeGet<String>();
            tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
            return true;
        }
        if (function_name == "mapContainsValueLike")
        {
            out.key_column = *map_value_index;
            out.function = RPNElement::FUNCTION_HAS;
            out.bloom_filter = std::make_unique<BloomFilter>(params);
            auto & value = const_value.safeGet<String>();
            tokenizer->stringLikeToBloomFilter(value.data(), value.size(), *out.bloom_filter);
            return true;
        }
        // When map_value_index is set, we shouldn't use ngram/token bf for other functions
        return false;
    }
    if ((function_name == "has" && value_data_type.isArray()) || function_name == "hasAny" || function_name == "hasAll")
    {
        out.key_column = *key_index;
        out.function = function_name == "hasAll" ? RPNElement::FUNCTION_HAS_ALL : RPNElement::FUNCTION_HAS_ANY;

        // 2d vector is not needed here but is used because already exists for FUNCTION_IN
        std::vector<std::vector<BloomFilter>> bloom_filters;
        bloom_filters.emplace_back();
        for (const auto & element : const_value.safeGet<Array>())
        {
            if (element.getType() != Field::Types::String)
                return false;

            bloom_filters.back().emplace_back(params);
            const auto & value = element.safeGet<String>();
            tokenizer->stringToBloomFilter(value.data(), value.size(), bloom_filters.back().back());
        }
        out.set_bloom_filters = std::move(bloom_filters);
        return true;
    }
    if (function_name == "has")
    {
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_HAS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        auto & value = const_value.safeGet<String>();
        tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }
    if (function_name == "notEquals")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;
        String value;
        if (!convertConstantToIndexDomain(index_data_types[*key_index], const_source_type, const_value, value))
            return false;
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_NOT_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }
    if (function_name == "equals")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;
        String value;
        if (!convertConstantToIndexDomain(index_data_types[*key_index], const_source_type, const_value, value))
            return false;
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }
    /// The `mapKeys` probe is the map key, a literal. A pattern tokenizer would consume its escape
    /// characters and build a probe the index cannot hold, pruning the granule that has the key.
    if (substituted_map_key
        && (function_name == "like" || function_name == "notLike" || function_name == "match" || function_name == "fullMatch"))
    {
        String value;
        if (!convertConstantToIndexDomain(index_data_types[*key_index], const_source_type, const_value, value))
            return false;
        out.key_column = *key_index;
        out.function = function_name == "notLike" ? RPNElement::FUNCTION_NOT_EQUALS : RPNElement::FUNCTION_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        tokenizer->stringToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }
    if (function_name == "like")
    {
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        const auto & value = const_value.safeGet<String>();
        tokenizer->stringLikeToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }
    if (function_name == "notLike")
    {
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_NOT_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        const auto & value = const_value.safeGet<String>();
        tokenizer->stringLikeToBloomFilter(value.data(), value.size(), *out.bloom_filter);
        return true;
    }
    if (function_name == "startsWith")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;
        const auto & value = const_value.safeGet<String>();
        if (!canTokenizeNeedle(*tokenizer, value))
            return false;
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        tokenizer->substringToBloomFilter(value.data(), value.size(), *out.bloom_filter, true, false);
        return true;
    }
    if (function_name == "endsWith")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;
        const auto & value = const_value.safeGet<String>();
        if (!canTokenizeNeedle(*tokenizer, value))
            return false;
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_EQUALS;
        out.bloom_filter = std::make_unique<BloomFilter>(params);
        tokenizer->substringToBloomFilter(value.data(), value.size(), *out.bloom_filter, false, true);
        return true;
    }
    if (function_name == "multiSearchAny")
    {
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_MULTI_SEARCH;

        /// 2d vector is not needed here but is used because already exists for FUNCTION_IN
        std::vector<std::vector<BloomFilter>> bloom_filters;
        bloom_filters.emplace_back();
        for (const auto & element : const_value.safeGet<Array>())
        {
            if (element.getType() != Field::Types::String)
                return false;

            const auto & value = element.safeGet<String>();
            if (!canTokenizeNeedle(*tokenizer, value))
                return false;
            bloom_filters.back().emplace_back(params);
            tokenizer->substringToBloomFilter(value.data(), value.size(), bloom_filters.back().back(), false, false);
        }
        out.set_bloom_filters = std::move(bloom_filters);
        return true;
    }
    if (function_name == "match" || function_name == "fullMatch")
    {
        out.key_column = *key_index;
        out.function = RPNElement::FUNCTION_MATCH;
        out.bloom_filter = std::make_unique<BloomFilter>(params);

        /// `fullMatch` is `match` with the pattern anchored at both ends, so its substrings come from the anchored form.
        String value = const_value.safeGet<String>();
        if (function_name == "fullMatch")
            value = anchorRegexpToMatchWholeString(value);

        /// Validate the regexp before using its required substring to build
        /// the skip-index condition.
        Regexps::createRegexp</*like=*/ false, /*similar_to=*/ false, /*no_capture=*/ true, /*case_insensitive=*/ false>(value);
        RegexpAnalysisResult result = OptimizedRegularExpression::analyze(value);

        if (result.required_substring.empty() && result.alternatives.empty())
            return false;

        auto can_tokenize = [&](const String & needle) { return canTokenizeNeedle(*tokenizer, needle); };
        if (result.alternatives.empty() ? !can_tokenize(result.required_substring)
                                        : !std::ranges::all_of(result.alternatives, can_tokenize))
            return false;

        /// out.set_bloom_filters means alternatives exist
        /// out.bloom_filter means required_substring exists
        if (!result.alternatives.empty())
        {
            std::vector<std::vector<BloomFilter>> bloom_filters;
            bloom_filters.emplace_back();
            for (const auto & alternative : result.alternatives)
            {
                bloom_filters.back().emplace_back(params);
                tokenizer->substringToBloomFilter(alternative.data(), alternative.size(), bloom_filters.back().back(), false, false);
            }
            out.set_bloom_filters = std::move(bloom_filters);
        }
        else
        {
            tokenizer->substringToBloomFilter(
                result.required_substring.data(), result.required_substring.size(), *out.bloom_filter, false, false);
        }

        return true;
    }

    return false;
}

bool MergeTreeConditionBloomFilterText::tryPrepareSetBloomFilter(
    const RPNBuilderTreeNode & left_argument,
    const RPNBuilderTreeNode & right_argument,
    RPNElement & out)
{
    std::vector<KeyTuplePositionMapping> key_tuple_mapping;

    auto left_argument_function_node_optional = left_argument.toFunctionNodeOrNull();

    if (left_argument_function_node_optional && left_argument_function_node_optional->getFunctionName() == "tuple")
    {
        const auto & left_argument_function_node = *left_argument_function_node_optional;
        size_t left_argument_function_node_arguments_size = left_argument_function_node.getArgumentsSize();

        for (size_t i = 0; i < left_argument_function_node_arguments_size; ++i)
        {
            if (const auto key = getKeyIndex(unwrapLosslessConversion(left_argument_function_node.getArgumentAt(i)).getColumnName()))
                key_tuple_mapping.emplace_back(i, *key);
        }
    }
    else if (const auto key = getKeyIndex(unwrapLosslessConversion(left_argument).getColumnName()))
        key_tuple_mapping.emplace_back(0, *key);

    if (key_tuple_mapping.empty())
        return false;

    auto future_set = right_argument.tryGetPreparedSet();
    if (!future_set)
        return false;

    auto prepared_set = future_set->buildOrderedSetInplace(right_argument.getContext());
    if (!prepared_set || !prepared_set->hasExplicitSetElements())
        return false;

    for (const auto & prepared_set_data_type : prepared_set->getDataTypes())
    {
        /// A `Nullable` key keeps the wrapper on its elements at `transform_null_in = 1`.
        auto prepared_set_data_type_id = removeNullable(prepared_set_data_type)->getTypeId();
        if (prepared_set_data_type_id != TypeIndex::String && prepared_set_data_type_id != TypeIndex::FixedString)
            return false;
    }

    std::vector<std::vector<BloomFilter>> bloom_filters;
    std::vector<size_t> key_position;

    Columns columns = prepared_set->getSetElements();
    size_t prepared_set_total_row_count = prepared_set->getTotalRowCount();

    for (const auto & elem : key_tuple_mapping)
    {
        bloom_filters.emplace_back();
        key_position.push_back(elem.key_index);

        size_t tuple_idx = elem.tuple_index;
        const auto & column = columns[tuple_idx];

        /// A set element's own bytes are the index encoding only when the indexed column is a string; on
        /// any other domain each element needs the same re-encoding a single constant gets.
        const DataTypePtr & indexed_type = index_data_types[elem.key_index];
        const bool convert = !WhichDataType(BloomFilter::getPrimitiveType(indexed_type)).isStringOrFixedString();
        const DataTypePtr & element_type = prepared_set->getElementsTypes()[tuple_idx];
        const bool is_fixed_string_element = WhichDataType(removeNullable(element_type)).isFixedString();

        for (size_t row = 0; row < prepared_set_total_row_count; ++row)
        {
            /// A NULL element also matches the column's NULL rows, which the filter cannot express.
            if (column->isNullAt(row))
                return false;

            String converted;
            /// One unconvertible element would under-approximate membership, so decline the whole atom.
            if (convert && !convertConstantToIndexDomain(indexed_type, element_type, (*column)[row], converted))
                return false;

            bloom_filters.back().emplace_back(params);

            std::string_view element = converted;
            if (!convert)
            {
                /// `FixedString` element carries its padding, which the comparison ignores but the tokenizer would not.
                element = column->getDataAt(row);
                if (is_fixed_string_element)
                    trimRight(element, '\0');
            }

            forEachTokenToBloomFilter(*tokenizer, element.data(), element.size(), bloom_filters.back().back());
        }
    }

    out.set_key_position = std::move(key_position);
    out.set_bloom_filters = std::move(bloom_filters);

    return true;
}

MergeTreeIndexGranulePtr MergeTreeIndexBloomFilterText::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleBloomFilterText>(index.name, index.column_names.size(), params);
}

MergeTreeIndexAggregatorPtr MergeTreeIndexBloomFilterText::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorBloomFilterText>(index.column_names, index.name, params, tokenizer.get());
}

MergeTreeIndexConditionPtr MergeTreeIndexBloomFilterText::createIndexCondition(
        const ActionsDAG::Node * predicate, ContextPtr context) const
{
    return std::make_shared<MergeTreeConditionBloomFilterText>(
        predicate, context, index.sample_block, params, tokenizer.get(), getMapSubcolumnShadowingCheck(), collectJSONIndexArgumentTypes(*index.expression));
}

MergeTreeIndexPtr bloomFilterIndexTextCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & /*settings*/)
{
    static std::set<ITokenizer::Type> allowed_tokenizers =
    {
        ITokenizer::Type::Ngrams,
        ITokenizer::Type::SplitByNonAlpha,
        ITokenizer::Type::SparseGrams
    };

    FieldVector args = getFieldsFromIndexArgumentsAST(index.arguments);

    size_t num_tokenizer_params = 0;
    /// Depending on tokenizer type, first n params are for tokenizer, then n, n+1, n+2 are for bloom filter
    if (index.type == NgramsTokenizer::getName())
        num_tokenizer_params = 1;
    else if (index.type == SplitByNonAlphaTokenizer::getName())
        num_tokenizer_params = 0;
    else if (index.type == SparseGramsTokenizer::getBloomFilterIndexName())
    {
        if (args.size() == 5)
            num_tokenizer_params = 2;
        else
            num_tokenizer_params = 3;
    }

    FieldVector tokenizer_args(args.begin(), args.begin() + num_tokenizer_params);
    auto tokenizer = TokenizerFactory::instance().get(index.type, tokenizer_args, allowed_tokenizers);

    size_t first_bf_param_idx = num_tokenizer_params;
    BloomFilterParameters params(
        args[first_bf_param_idx].safeGet<size_t>(),
        args[first_bf_param_idx+1].safeGet<size_t>(),
        args[first_bf_param_idx+2].safeGet<size_t>());

    return std::make_shared<MergeTreeIndexBloomFilterText>(std::move(metadata_snapshot), index, params, std::move(tokenizer));
}

void bloomFilterIndexTextValidator(const IndexDescription & index, bool /*is_stored_definition*/, const MergeTreeSettings & /*settings*/)
{
    for (const auto & index_data_type : index.data_types)
    {
        WhichDataType data_type(index_data_type);

        if (data_type.isArray())
        {
            const auto & array_type = assert_cast<const DataTypeArray &>(*index_data_type);
            data_type = WhichDataType(array_type.getNestedType());
        }
        else if (data_type.isLowCardinality())
        {
            const auto & low_cardinality = assert_cast<const DataTypeLowCardinality &>(*index_data_type);
            data_type = WhichDataType(low_cardinality.getDictionaryType());
        }

        if (!data_type.isString() && !data_type.isFixedString() && !data_type.isIPv6())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Ngram and token bloom filter indexes can only be used with column types `String`, `FixedString`, `LowCardinality(String)`, `LowCardinality(FixedString)`, `Array(String)` or `Array(FixedString)`");
    }

    FieldVector args = getFieldsFromIndexArgumentsAST(index.arguments);

    size_t first_bf_param_idx = 0;

    if (index.type == NgramsTokenizer::getName())
    {
        if (args.size() != 4)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`ngrambf` index must have exactly 4 arguments");

        UInt64 ngram_length = args[0].safeGet<UInt64>();
        if (ngram_length < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "ngram length must be at least 1");

        first_bf_param_idx = 1;
    }
    else if (index.type == SplitByNonAlphaTokenizer::getName())
    {
        if (args.size() != 3)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`tokenbf` index must have exactly 3 arguments");

        first_bf_param_idx = 0;
    }
    else if (index.type == SparseGramsTokenizer::getBloomFilterIndexName())
    {
        if (args.size() != 5 && args.size() != 6)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`sparseGrams` index must have exactly 5 or 6 arguments");

        if (args.size() == 5)
            first_bf_param_idx = 2;
        else
            first_bf_param_idx = 3;
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index type: {}", backQuote(index.name));
    }

    for (const auto & arg : args)
        if (arg.getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "All parameters to *bf_v1 index must be unsigned integers");

    /// Just for validation
    BloomFilterParameters params(
        args[first_bf_param_idx].safeGet<size_t>(),
        args[first_bf_param_idx+1].safeGet<size_t>(),
        args[first_bf_param_idx+2].safeGet<size_t>());
}

static size_t bloomFilterIndexTextTotalSize(const IndexDescription & index)
{
    if (index.type != NgramsTokenizer::getName()
        && index.type != SplitByNonAlphaTokenizer::getName()
        && index.type != SparseGramsTokenizer::getBloomFilterIndexName())
        return 0;

    /// The size of bloom filter is the first of the last three arguments, whatever the tokenizer.
    /// The arguments are already checked by `bloomFilterIndexTextValidator`, and the size is at most `MAX_BLOOM_FILTER_SIZE`,
    /// so the multiplication cannot overflow.
    FieldVector args = getFieldsFromIndexArgumentsAST(index.arguments);
    return args.at(args.size() - 3).safeGet<size_t>() * index.column_names.size();
}

void bloomFilterIndexTextCheckTotalSize(const IndexDescription & index, const IndexDescription * old_index)
{
    const size_t total_size = bloomFilterIndexTextTotalSize(index);
    if (total_size <= MAX_BLOOM_FILTER_SIZE)
        return;

    /// An index inherited from the old metadata may have been created before this check, so it is accepted as long as it does not grow.
    if (old_index && bloomFilterIndexTextTotalSize(*old_index) >= total_size)
        return;

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "The total size of bloom filters in a granule of index {} cannot be more than {}: "
        "the index has {} columns and the total size of their bloom filters is {}",
        backQuote(index.name), MAX_BLOOM_FILTER_SIZE, index.column_names.size(), total_size);
}

}
