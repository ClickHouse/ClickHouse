#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <Analyzer/TableQualifiers.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/JSONBuilder.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Common/logger_useful.h>
#include <Common/IntervalKind.h>
#include <Core/Field.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TypeTree.h>

#include <algorithm>
#include <string_view>
#include <unordered_set>

#include "config.h"

#if USE_EMBEDDED_COMPILER
#include <DataTypes/Native.h>
#include <Interpreters/JIT/compileFunction.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

void dumpSortDescription(const SortDescription & description, ExplainFormatSettings & settings)
{
    auto & out = settings.out;
    bool first = true;

    for (const auto & desc : description)
    {
        if (!first)
            out << ", ";
        first = false;

        out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(desc.column_name, settings.pretty_names) : desc.column_name);

        if (desc.direction > 0)
            out << " ASC";
        else
            out << " DESC";

        if (desc.with_fill)
            out << " WITH FILL";
    }
}

void SortColumnDescription::explain(JSONBuilder::JSONMap & map) const
{
    map.add("Column", column_name);
    map.add("Ascending", direction > 0);
    map.add("With Fill", with_fill);
}

template <typename Description>
static bool hasPrefixImpl(const Description & description, const Description & prefix)
{
    return prefix.size() <= description.size() && std::equal(prefix.begin(), prefix.end(), description.begin());
}

bool SortDescription::hasPrefix(const SortDescription & prefix) const
{
    return hasPrefixImpl(*this, prefix);
}

bool PositionalSortDescription::hasPrefix(const PositionalSortDescription & prefix) const
{
    return hasPrefixImpl(*this, prefix);
}

bool PositionalSortDescription::hasCollation() const
{
    return std::ranges::any_of(*this, [](const auto & column) { return column.collator != nullptr; });
}

template <typename Description>
static Description commonPrefixImpl(const Description & lhs, const Description & rhs)
{
    size_t i = 0;
    for (; i < std::min(lhs.size(), rhs.size()); ++i)
    {
        if (lhs[i] != rhs[i])
            break;
    }

    auto res = lhs;
    res.erase(res.begin() + i, res.end());
    return res;
}

SortDescription commonPrefix(const SortDescription & lhs, const SortDescription & rhs)
{
    return commonPrefixImpl(lhs, rhs);
}

PositionalSortDescription commonPrefix(const PositionalSortDescription & lhs, const PositionalSortDescription & rhs)
{
    return commonPrefixImpl(lhs, rhs);
}

PositionalSortDescription bindSortDescription(const SortDescription & description, const Block & header)
{
    PositionalSortDescription result;
    result.min_count_to_compile_sort_description = description.min_count_to_compile_sort_description;
    result.compile_sort_description = description.compile_sort_description;
    result.reserve(description.size());
    for (const auto & column : description)
        result.emplace_back(column, header.getPositionByName(column.column_name));
    return result;
}

SortDescription getNamedSortDescription(const PositionalSortDescription & description, const Block & header)
{
    SortDescription result;
    result.min_count_to_compile_sort_description = description.min_count_to_compile_sort_description;
    result.compile_sort_description = description.compile_sort_description;
    result.reserve(description.size());
    for (const auto & column : description)
        result.emplace_back(column, header.getByPosition(column.column_number).name);
    return result;
}

NameSet getSortColumnNames(const PositionalSortDescription & description, const Block & header)
{
    NameSet names;
    for (const auto & column : description)
        names.insert(header.getByPosition(column.column_number).name);
    return names;
}

PositionalSortDescription
rebindSortDescription(const PositionalSortDescription & description, const Block & old_header, const Block & new_header)
{
    PositionalSortDescription result = description;
    for (auto & column : result)
    {
        const auto & name = old_header.getByPosition(column.column_number).name;
        if (column.column_number >= new_header.columns() || new_header.getByPosition(column.column_number).name != name)
            column.column_number = new_header.getPositionByName(name);
    }
    return result;
}

PositionalSortDescription
removeHeaderColumns(const PositionalSortDescription & description, const VectorWithMemoryTracking<size_t> & removed_positions)
{
    PositionalSortDescription result = description;
    for (auto & column : result)
    {
        const auto it = std::ranges::lower_bound(removed_positions, column.column_number);
        if (it != removed_positions.end() && *it == column.column_number)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove the sort column at position {} from the header", column.column_number);
        column.column_number -= it - removed_positions.begin();
    }
    return result;
}

bool comparisonCanMergeDistinctValues(const IDataType & type)
{
    auto is_ambiguous = [](const IDataType & subtype)
    {
        WhichDataType which(subtype);
        return which.isFloat() || which.isDynamic() || which.isVariant() || which.isObject();
    };

    return anyInTypeTree(type, is_ambiguous);
}

SortDescription getCollationAwareSortPrefixInColumns(const SortDescription & description, const Names & columns, const Block & header)
{
    std::unordered_set<std::string_view> column_set(columns.begin(), columns.end());

    SortDescription prefix;
    for (const auto & sort_column_desc : description)
    {
        if (!column_set.contains(sort_column_desc.column_name))
            break;

        /// A collated column is ordered by its collation key, not by value, so equal values are not
        /// adjacent; in-order grouping (DISTINCT / LIMIT BY) cannot rely on it. Stop the prefix here.
        if (sort_column_desc.collator)
            break;

        /// A group taken from the sort order is a range of rows that compare equal, and comparison
        /// merges `-0.0` with `0.0`. The hash grouping the same steps use otherwise - and `GROUP BY` -
        /// keeps them apart, so a float in the prefix would make the answer depend on which variant the
        /// plan picks. The column keeps being grouped, just by hash.
        const auto * column_in_header = header.findByName(sort_column_desc.column_name);
        if (!column_in_header || !column_in_header->type || comparisonCanMergeDistinctValues(*column_in_header->type))
            break;

        /// A repeated column must not count twice in the size of the prefix.
        if (std::ranges::none_of(prefix, [&](const auto & desc) { return desc.column_name == sort_column_desc.column_name; }))
            prefix.emplace_back(sort_column_desc);
    }

    return prefix;
}

bool sortDescriptionIsAllConstant(const PositionalSortDescription & description, const Block & header)
{
    for (const auto & column_description : description)
    {
        const auto & column = header.getByPosition(column_description.column_number);
        if (!column.column || !isColumnConst(*column.column))
            return false;
    }

    return true;
}

#if USE_EMBEDDED_COMPILER

namespace
{
    std::mutex sort_description_jit_mutex;
    /// See `aggregator_jit_instance` in `Aggregator.cpp` for the rationale of `shared_ptr` ownership.
    std::shared_ptr<CHJIT> sort_description_jit_instance;
}

static std::shared_ptr<CHJIT> getJITInstancePtr()
{
    std::lock_guard lock(sort_description_jit_mutex);
    if (!sort_description_jit_instance)
        sort_description_jit_instance = std::make_shared<CHJIT>();
    return sort_description_jit_instance;
}

void resetSortDescriptionJITInstance()
{
    std::lock_guard lock(sort_description_jit_mutex);
    sort_description_jit_instance.reset();
}

class CompiledSortDescriptionFunctionHolder final : public CompiledExpressionCacheEntry
{
public:
    explicit CompiledSortDescriptionFunctionHolder(CompiledSortDescriptionFunction compiled_function_, std::shared_ptr<CHJIT> jit_owner_)
        : CompiledExpressionCacheEntry(compiled_function_.compiled_module.size)
        , compiled_sort_description_function(std::move(compiled_function_))
        , jit_owner(std::move(jit_owner_))
    {}

    ~CompiledSortDescriptionFunctionHolder() override
    {
        try
        {
            /// Use the JIT instance that compiled this module (see `CompiledAggregateFunctionsHolder`).
            jit_owner->deleteCompiledModule(compiled_sort_description_function.compiled_module);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    CompiledSortDescriptionFunction compiled_sort_description_function;

private:
    std::shared_ptr<CHJIT> jit_owner;
};

static std::string getSortDescriptionDump(const PositionalSortDescription & description, const DataTypes & header_types)
{
    WriteBufferFromOwnString buffer;

    for (size_t i = 0; i < description.size(); ++i)
    {
        if (i != 0)
            buffer << ", ";

        buffer << "(type: " << header_types[i]->getName()
            << ", direction: " << description[i].direction
            << ", nulls_direction: " << description[i].nulls_direction
            << ")";
    }

    return buffer.str();
}

static LoggerPtr getLogger()
{
    return ::getLogger("SortDescription");
}

void compileSortDescriptionIfNeeded(PositionalSortDescription & description, const DataTypes & sort_description_types, bool increase_compile_attempts)
{
    static UnorderedMapWithMemoryTracking<UInt128, UInt64, UInt128Hash> counter;
    static std::mutex mutex;

    if (!description.compile_sort_description || sort_description_types.empty())
        return;

    for (size_t i = 0; i < description.size(); ++i)
    {
        auto nested_type = removeNullable(sort_description_types[i]);
        if (!sort_description_types[i]->createColumn()->isComparatorCompilable() ||
            (!canBeNativeType(*sort_description_types[i]) && !WhichDataType(nested_type).isString() && !WhichDataType(nested_type).isFixedString()))
            return;

        /// JIT comparator does not support collation-aware comparison
        if (description[i].collator)
            return;
    }


    auto description_dump = getSortDescriptionDump(description, sort_description_types);

    SipHash sort_description_dump_hash;
    sort_description_dump_hash.update(description_dump);

    const auto sort_description_hash_key = sort_description_dump_hash.get128();

    {
        std::lock_guard lock(mutex);
        UInt64 & current_counter = counter[sort_description_hash_key];
        if (current_counter < description.min_count_to_compile_sort_description)
        {
            current_counter += static_cast<UInt64>(increase_compile_attempts);
            return;
        }
    }

    std::shared_ptr<CompiledSortDescriptionFunctionHolder> compiled_sort_description_holder;

    if (auto * compilation_cache = CompiledExpressionCacheFactory::instance().tryGetCache())
    {
        auto [compiled_function_cache_entry, _] = compilation_cache->getOrSet(sort_description_hash_key, [&] ()
        {
            LOG_TRACE(getLogger(), "Compile sort description {}", description_dump);

            auto jit_owner = getJITInstancePtr();
            auto compiled_sort_description = compileSortDescription(*jit_owner, description, sort_description_types, description_dump);
            return std::make_shared<CompiledSortDescriptionFunctionHolder>(std::move(compiled_sort_description), std::move(jit_owner));
        });

        compiled_sort_description_holder = std::static_pointer_cast<CompiledSortDescriptionFunctionHolder>(compiled_function_cache_entry);
    }
    else
    {
        LOG_TRACE(getLogger(), "Compile sort description {}", description_dump);
        auto jit_owner = getJITInstancePtr();
        auto compiled_sort_description = compileSortDescription(*jit_owner, description, sort_description_types, description_dump);
        compiled_sort_description_holder = std::make_shared<CompiledSortDescriptionFunctionHolder>(std::move(compiled_sort_description), std::move(jit_owner));
    }

    auto comparator_function = compiled_sort_description_holder->compiled_sort_description_function.comparator_function;
    description.compiled_sort_description = reinterpret_cast<void *>(comparator_function);
    description.compiled_sort_description_holder = std::move(compiled_sort_description_holder);
}

#else

void compileSortDescriptionIfNeeded(PositionalSortDescription & description, const DataTypes & sort_description_types, bool increase_compile_attempts)
{
    (void)(description);
    (void)(sort_description_types);
    (void)(increase_compile_attempts);
}

#endif

std::string dumpSortDescription(const SortDescription & description)
{
    WriteBufferFromOwnString wb;
    ExplainFormatSettings settings{.out = wb, .header_prefix = "", .detail_prefix = "", .pretty_names = {}, .runtime_filter_names = {}};

    dumpSortDescription(description, settings);
    return wb.str();
}

void dumpSortDescription(const PositionalSortDescription & description, const Block & header, ExplainFormatSettings & settings)
{
    dumpSortDescription(getNamedSortDescription(description, header), settings);
}

std::string dumpSortDescription(const PositionalSortDescription & description, const Block & header)
{
    return dumpSortDescription(getNamedSortDescription(description, header));
}

JSONBuilder::ItemPtr explainSortDescription(const PositionalSortDescription & description, const Block & header)
{
    return explainSortDescription(getNamedSortDescription(description, header));
}

JSONBuilder::ItemPtr explainSortDescription(const SortDescription & description)
{
    auto json_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & descr : description)
    {
        auto json_map = std::make_unique<JSONBuilder::JSONMap>();
        descr.explain(*json_map);
        json_array->add(std::move(json_map));
    }

    return json_array;
}

namespace
{

/// A step or staleness bound has to be a number the fill arithmetic can advance by; `getStepFunction`
/// otherwise reaches `Field::safeGet` with the wrong type.
bool isFillArithmeticValue(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::Float64:
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::UInt512:
        case Field::Types::Int512:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
        case Field::Types::Decimal512:
            return true;
        default:
            return false;
    }
}

/// No `WITH FILL` parameter is usable as `NaN` or `Inf`, and each fails in its own way. `NaN` compares
/// greater than every value in the totalized `Field` order, so a `TO` bound of `NaN`, or of the infinity
/// the fill runs towards, leaves the loop's termination test in `FillingRow::next` always true: the query
/// generated fill rows until it hit a time limit, and forever without one. A `TO` bound the fill runs
/// away from is passed at once and nothing is filled. A non-finite `FROM` or `STEP` makes the cursor
/// itself non-finite, which is where the guards inside `FillingRow::next` stop the fill on their own, so
/// nothing is filled either - and for `FROM` the bound has by then been emitted as a row, replacing the
/// fill that a perfectly good `TO` asked for.
bool isNonFiniteFillValue(const Field & value)
{
    return value.isNaN() || value.isInf();
}

}

String checkFillDescription(const FillColumnDescription & fill, int direction)
{
    /// The planners always set a step (`+1`/`-1` when the query gives none), so this only rejects a
    /// forged description. A `Null` step passes every comparison below, hence the explicit check.
    if (!isFillArithmeticValue(fill.fill_step))
        return "WITH FILL STEP value must be a number";

    if (accurateEquals(fill.fill_step, Field{0}))
        return "WITH FILL STEP value cannot be zero";

    if (!fill.fill_staleness.isNull() && !isFillArithmeticValue(fill.fill_staleness))
        return "WITH FILL STALENESS value must be a number";

    if (fill.staleness_kind && fill.fill_staleness.isNull())
        return "WITH FILL STALENESS interval requires a value";

    if (!fill.fill_staleness.isNull() && !fill.fill_from.isNull())
        return "WITH FILL STALENESS cannot be used together with WITH FILL FROM";

    if (isNonFiniteFillValue(fill.fill_from))
        return "WITH FILL FROM value must be finite";

    if (isNonFiniteFillValue(fill.fill_to))
        return "WITH FILL TO value must be finite";

    if (isNonFiniteFillValue(fill.fill_step))
        return "WITH FILL STEP value must be finite";

    /// `STALENESS` reaches the same fill loop as `TO`: `updateConstraintsWithStalenessRow` derives the
    /// loop constraint from it exactly like from `TO`, and writes it into the same `constraints` array.
    if (isNonFiniteFillValue(fill.fill_staleness))
        return "WITH FILL STALENESS value must be finite";

    if (direction > 0)
    {
        if (accurateLess(fill.fill_step, Field{0}))
            return "WITH FILL STEP value cannot be negative for sorting in ascending direction";

        if (accurateLess(fill.fill_staleness, Field{0}))
            return "WITH FILL STALENESS value cannot be negative for sorting in ascending direction";

        if (!fill.fill_from.isNull() && !fill.fill_to.isNull() && accurateLess(fill.fill_to, fill.fill_from))
            return "WITH FILL TO value cannot be less than FROM value for sorting in ascending direction";
    }
    else
    {
        if (accurateLess(Field{0}, fill.fill_step))
            return "WITH FILL STEP value cannot be positive for sorting in descending direction";

        if (accurateLess(Field{0}, fill.fill_staleness))
            return "WITH FILL STALENESS value cannot be positive for sorting in descending direction";

        if (!fill.fill_from.isNull() && !fill.fill_to.isNull() && accurateLess(fill.fill_from, fill.fill_to))
            return "WITH FILL FROM value cannot be less than TO value for sorting in descending direction";
    }

    return {};
}

namespace
{

/// The plan may be client-supplied (`TCPHandler::receiveQueryPlan`), so an out-of-range enum value has
/// to be rejected instead of cast into the enum: `FillingTransform::getStepFunction` switches on it
/// without a default case.
IntervalKind readIntervalKind(ReadBuffer & in)
{
    UInt8 kind = 0;
    readIntBinary(kind, in);
    return IntervalKind::fromBinary(kind);
}

/// The `WITH FILL` bounds of one column. `step_func`/`staleness_step_func` are not written: they are
/// rebuilt from the bounds and the column type by `FillingTransform`, which is where they are set.
void serializeFillColumnDescription(const FillColumnDescription & fill, DataTypeBinaryEncodingVersion type_encoding_version, WriteBuffer & out)
{
    UInt8 flags = 0;
    if (fill.fill_from_type)
        flags |= 1;
    if (fill.fill_to_type)
        flags |= 2;
    if (fill.step_kind)
        flags |= 4;
    if (fill.staleness_kind)
        flags |= 8;

    writeIntBinary(flags, out);

    writeFieldBinary(fill.fill_from, out);
    if (fill.fill_from_type)
        encodeDataType(fill.fill_from_type, out, type_encoding_version);

    writeFieldBinary(fill.fill_to, out);
    if (fill.fill_to_type)
        encodeDataType(fill.fill_to_type, out, type_encoding_version);

    writeFieldBinary(fill.fill_step, out);
    if (fill.step_kind)
        writeIntBinary(fill.step_kind->toBinary(), out);

    writeFieldBinary(fill.fill_staleness, out);
    if (fill.staleness_kind)
        writeIntBinary(fill.staleness_kind->toBinary(), out);
}

void deserializeFillColumnDescription(FillColumnDescription & fill, ReadBuffer & in, size_t max_type_complexity)
{
    UInt8 flags = 0;
    readIntBinary(flags, in);
    /// Reject a flag bit we do not understand before reading the rest of the payload, so that a
    /// malformed stream fails closed instead of desynchronizing (as `NegativeLimitStep` does).
    if (flags & ~UInt8(0x0F))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unsupported flags {0:#04x} in a serialized WITH FILL description", UInt64(flags));

    fill.fill_from = readFieldBinary(in);
    if (flags & 1)
        fill.fill_from_type = decodeDataType(in, max_type_complexity);

    fill.fill_to = readFieldBinary(in);
    if (flags & 2)
        fill.fill_to_type = decodeDataType(in, max_type_complexity);

    fill.fill_step = readFieldBinary(in);
    if (flags & 4)
        fill.step_kind = readIntervalKind(in);

    fill.fill_staleness = readFieldBinary(in);
    if (flags & 8)
        fill.staleness_kind = readIntervalKind(in);
}

}

void serializeSortDescription(
    const SortDescription & sort_description,
    WriteBuffer & out,
    QueryPlanSerializationVersion version,
    bool for_cache_key,
    const Block * input_header)
{
    writeVarUInt(sort_description.size(), out);
    for (const auto & desc : sort_description)
    {
        /// A sort column is a plan-build-local name in a cache key; see `writeCacheKeyColumnName`.
        if (for_cache_key)
            writeCacheKeyColumnName(desc.column_name, input_header, out);
        else
            writeStringBinary(desc.column_name, out);

        UInt8 flags = 0;
        if (desc.direction > 0)
            flags |= 1;
        if (desc.nulls_direction > 0)
            flags |= 2;
        if (desc.collator)
            flags |= 4;
        if (desc.with_fill)
            flags |= 8;

        writeIntBinary(flags, out);

        if (desc.collator)
            writeStringBinary(desc.collator->getLocale(), out);

        if (desc.with_fill)
        {
            /// The alias travels for the `INTERPOLATE` conflict check in `FillingTransform`, which rejects
            /// a fill column that is also an interpolate output under either of its names.
            writeStringBinary(desc.alias, out);
            serializeFillColumnDescription(desc.fill_description, version.dataTypeEncodingVersion(), out);
        }
    }
}

void serializeSortDescription(
    const PositionalSortDescription & sort_description,
    const Block & header,
    WriteBuffer & out,
    QueryPlanSerializationVersion version,
    bool for_cache_key,
    const Block * input_header)
{
    const auto named = getNamedSortDescription(sort_description, header);
    if (bindSortDescription(named, header) != sort_description)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot serialize the sort description ({}), because several columns have the name of a sort column in the header: {}",
            dumpSortDescription(named),
            header.dumpNames());
    serializeSortDescription(named, out, version, for_cache_key, input_header);
}

void deserializeSortDescription(
    SortDescription & sort_description, ReadBuffer & in, size_t max_type_complexity)
{
    size_t size = 0;
    readVarUInt(size, in);
    sort_description.clear();
    for (size_t i = 0; i < size; ++i)
    {
        auto & desc = sort_description.emplace_back();
        readStringBinary(desc.column_name, in);
        UInt8 flags = 0;
        readIntBinary(flags, in);
        if (flags & ~UInt8(0x0F))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Unsupported flags {0:#04x} in a serialized sort description", UInt64(flags));

        desc.direction = (flags & 1) ? 1 : -1;
        desc.nulls_direction = (flags & 2) ? 1 : -1;

        if (flags & 4)
        {
            String collator_locale;
            readStringBinary(collator_locale, in);
            if (!collator_locale.empty())
                desc.collator = std::make_shared<Collator>(collator_locale);
        }

        desc.with_fill = (flags & 8);
        if (desc.with_fill)
        {
            readStringBinary(desc.alias, in);
            deserializeFillColumnDescription(desc.fill_description, in, max_type_complexity);

            /// The planners reject these before building a description, so a legitimate plan always
            /// passes; a forged one would make the filling generate rows without end.
            if (const auto reason = checkFillDescription(desc.fill_description, desc.direction); !reason.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Invalid WITH FILL description for column '{}': {}", desc.column_name, reason);
        }
    }
}

}
