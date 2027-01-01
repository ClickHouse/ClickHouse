#include <array>

#include <base/types.h>
#include <Formats/FormatSettings.h>

#include <IO/ReadBufferFromMemory.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeDynamic.h>

#include <Columns/IColumn.h>
#include <Columns/ColumnDynamic.h>

#include <Common/MemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

#include <Functions/FunctionFactory.h>
#include <Functions/TypeMismatchStrictness.h>
#include <Functions/registerFunctions.h>

#include <Interpreters/Context.h>

#include <AggregateFunctions/registerAggregateFunctions.h>

#include <Parsers/SecretArguments.h>

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

using namespace DB;

static ContextMutablePtr context;
extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    if (context)
        return true;

    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    /// Dynamic type can hold AggregateFunction values, so register them.
    registerAggregateFunctions();
    registerFunctions();

    return 0;
}

/// Auxiliary header at the start of the fuzz input:
///   [0]    max_types_selector: chooses max_dynamic_types (1, 4, 16, ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT)
///   [1]    flags: bit 0 = native_format, bit 1 = use_specialized_prefixes,
///          bit 2 = read_statistics, bit 3 = decode_types_in_binary_format,
///          bit 4 = limit_binary_type_complexity,
///          bit 5 = read as the value of a path in the shared data of a part (only without bit 0, ignores bits 1 and 2)
///   [2]    function_selector: chooses the function to run on the column
///   [3..7] padding
///   [8..15] rows: uint64_t LE, capped at 65536
///
/// SerializationDynamic binary layout (simplified):
///   Prefix stream: [structure_version: VarUInt][num_dynamic_types: VarUInt]
///                  [type_name_0: String] ... [type_name_N: String]
///   Data streams:  each named dynamic type gets its own substream
///   Shared data:   overflow values go into a shared binary blob
///
/// The structure_version controls which serialization path is taken
/// (FLATTENED vs standard), making this fuzzer exercise both branches.
namespace
{
struct AuxiliaryRandomData
{
    uint8_t max_types_selector;
    uint8_t flags;
    uint8_t function_selector;
    uint64_t rows;
};

/// Functions that accept values of many types.
constexpr std::array function_names
    = {"arrayCompact", "arrayDistinct", "arrayFlatten", "arrayReverse", "arraySort", "cityHash64", "length", "toJSONString", "toString"};
}

static size_t selectMaxTypes(uint8_t selector)
{
    switch (selector % 4)
    {
        case 0:  return 1;
        case 1:  return 4;
        case 2:  return 16;
        case 3:
        default: return ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT;
    }
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    try
    {
        total_memory_tracker.resetCounters();
        total_memory_tracker.setHardLimit(1_GiB);
        CurrentThread::get().memory_tracker.resetCounters();
        CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

        if (size < sizeof(AuxiliaryRandomData))
            return 0;

        const auto * aux = reinterpret_cast<const AuxiliaryRandomData *>(data);
        const size_t rows = static_cast<size_t>(aux->rows % 65536);
        const bool use_native_format = (aux->flags & 1) != 0;
        const bool use_specialized_prefixes = (aux->flags & 2) != 0;
        /// The readers of MergeTree parts enable it, and the statistics in the prefix are parsed only then.
        const bool read_statistics = (aux->flags & 4) != 0;
        const bool decode_types_in_binary_format = (aux->flags & 8) != 0;
        /// Both limits are reachable: `input_format_binary_max_type_complexity` is 1000 by default in the Native format,
        /// and a part is read with 0 (unlimited). The `FormatSettings` default is 0, so pick between them explicitly.
        const bool limit_binary_type_complexity = (aux->flags & 16) != 0;
        /// The shared data of `JSON` stores the value of a path in one stream with the layout of a Compact part.
        const bool read_as_path_value = !use_native_format && (aux->flags & 32) != 0;
        const size_t max_dynamic_types = selectMaxTypes(aux->max_types_selector);

        auto dynamic_type = DB::make_intrusive<DataTypeDynamic>(max_dynamic_types);
        auto serialization = dynamic_type->getDefaultSerialization();

        size -= sizeof(AuxiliaryRandomData);
        data += sizeof(AuxiliaryRandomData);

        DB::ReadBufferFromMemory in(data, size);

        FormatSettings format_settings;
        format_settings.binary.max_binary_array_size = 100;
        format_settings.binary.max_binary_string_size = 100;
        format_settings.native.decode_types_in_binary_format = decode_types_in_binary_format;
        format_settings.binary.max_binary_type_complexity = limit_binary_type_complexity ? 1000 : 0;

        ISerialization::DeserializeBinaryBulkSettings settings;
        settings.getter = [&](ISerialization::SubstreamPath) -> ReadBuffer * { return &in; };
        settings.position_independent_encoding = false;
        settings.native_format = use_native_format;
        settings.format_settings = &format_settings;
        if (read_as_path_value)
        {
            settings.position_independent_encoding = true;
            settings.use_specialized_prefixes_and_suffixes_substreams = true;
            settings.data_part_type = MergeTreeDataPartType::Compact;
        }
        else
        {
            settings.use_specialized_prefixes_and_suffixes_substreams = use_specialized_prefixes;
            if (read_statistics)
                settings.read_statistics = ISerialization::DeserializeBinaryBulkSettings::StatisticsMode::READ;
        }

        ISerialization::DeserializeBinaryBulkStatePtr state;
        serialization->deserializeBinaryBulkStatePrefix(settings, state, nullptr);

        MutableColumnPtr column = dynamic_type->createColumn();
        serialization->deserializeBinaryBulkWithMultipleStreams(*column, rows, settings, state, nullptr);

        /// Run a function on the values that were read. A value of an unsuitable type gives NULL, so the others are still processed.
        TypeMismatchStrictnessOverride strictness(/*variant_throw_on_type_mismatch=*/ false, /*dynamic_throw_on_type_mismatch=*/ false);
        const size_t num_rows = column->size();
        const ColumnsWithTypeAndName arguments{{std::move(column), dynamic_type, "value"}};
        const auto function
            = FunctionFactory::instance().get(function_names[aux->function_selector % function_names.size()], context)->build(arguments);
        function->execute(arguments, function->getResultType(), num_rows, /*dry_run=*/ false);
    }
    catch (...)
    {
    }

    return 0;
}
