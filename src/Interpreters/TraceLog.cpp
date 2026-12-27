#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/InstrumentationManager.h>
#include <Interpreters/TraceLog.h>
#include <base/demangle.h>
#include <base/getFQDNOrHostName.h>
#include <Common/AddressToLineCache.h>
#include <Common/config_version.h>
#include <Common/ClickHouseRevision.h>
#include <Common/DateLUTImpl.h>
#include <Common/ErrnoException.h>
#include <Common/SipHash.h>
#include <Common/StackTrace.h>
#include <Common/SymbolIndex.h>

#include <array>
#include <cstring>
#include <unistd.h>

#if defined(OS_LINUX)
#include <sys/syscall.h>
#elif defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#include <bcrypt.h>
#else
#include <sys/random.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int SYSTEM_ERROR;
}

namespace
{

/// A keyed hash of an allocation address: the allocation and the deallocation of a chunk still get the
/// same value, but the heap address is not published. 0 stays 0 (no address).
UInt64 hideAllocationAddress(UInt64 ptr)
{
    /// The key must not be predictable, so it is read from the OS randomness source.
    static const std::array<UInt64, 2> key = []
    {
        std::array<UInt64, 2> words{};
#if defined(OS_LINUX)
        /// Old glibc (e.g. the ppc64le sysroot) has no `getentropy`, so call `getrandom` directly.
        if (::syscall(SYS_getrandom, words.data(), sizeof(words), 0) != static_cast<ssize_t>(sizeof(words)))
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot getrandom");
#elif defined(OS_WINDOWS)
        if (const NTSTATUS status = ::BCryptGenRandom(nullptr, reinterpret_cast<PUCHAR>(words.data()), sizeof(words), BCRYPT_USE_SYSTEM_PREFERRED_RNG); status != 0)
            throw Exception(ErrorCodes::SYSTEM_ERROR, "Cannot BCryptGenRandom, status: {}", static_cast<Int64>(status));
#else
        if (::getentropy(words.data(), sizeof(words)) != 0)
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot getentropy");
#endif
        return words;
    }();

    if (ptr == 0)
        return 0;
    const UInt64 hash = sipHash64Keyed(key[0], key[1], reinterpret_cast<const char *>(&ptr), sizeof(ptr));
    return hash ? hash : 1;
}

}

using TraceDataType = TraceLogElement::TraceDataType;
const TraceDataType::Values TraceLogElement::trace_values =
{
    {"Real", static_cast<UInt8>(TraceType::Real)},
    {"CPU", static_cast<UInt8>(TraceType::CPU)},
    {"Memory", static_cast<UInt8>(TraceType::Memory)},
    {"MemorySample", static_cast<UInt8>(TraceType::MemorySample)},
    {"MemoryPeak", static_cast<UInt8>(TraceType::MemoryPeak)},
    {"ProfileEvent", static_cast<UInt8>(TraceType::ProfileEvent)},
    {"JemallocSample", static_cast<UInt8>(TraceType::JemallocSample)},
    {"MemoryAllocatedWithoutCheck", static_cast<UInt8>(TraceType::MemoryAllocatedWithoutCheck)},
    {"Instrumentation", static_cast<UInt8>(TraceType::Instrumentation)},
    {"MemoryLargeAllocation", static_cast<UInt8>(TraceType::MemoryLargeAllocation)},
};

static_assert(TRACE_MEMORY_CONTEXT_UNKNOWN == -1);
using ContextDataType = TraceLogElement::ContextDataType;
const ContextDataType::Values TraceLogElement::context_values =
{
    {"Unknown", TRACE_MEMORY_CONTEXT_UNKNOWN},
    {"Global", static_cast<Int8>(VariableContext::Global)},
    {"User", static_cast<Int8>(VariableContext::User)},
    {"Process", static_cast<Int8>(VariableContext::Process)},
    {"Thread", static_cast<Int8>(VariableContext::Thread)},
    /// Only for MemoryTrackerBlockerInThread, Max means inactive.
    {"Max", static_cast<Int8>(VariableContext::Max)},
};

ColumnsDescription TraceLogElement::getColumnsDescription()
{
    DataTypePtr symbolized_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()));

    constexpr std::string_view context_description =
        "`Unknown` context is not defined for this trace_type. "
        "`Global` represents server context. "
        "`User` represents user/merge context. "
        "`Process` represents process (i.e. query) context. "
        "`Thread` represents thread (thread of particular process) context. "
        "`Max` this is a special value means that memory tracker is not blocked (for blocked_context column). ";

    auto entry_type_enum = make_intrusive<DataTypeEnum8> (
        DataTypeEnum8::Values
        {
            {"Entry", static_cast<Int8>(Instrumentation::EntryType::ENTRY)},
            {"Exit", static_cast<Int8>(Instrumentation::EntryType::EXIT)},
        });

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of sampling moment."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Timestamp of the sampling moment."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Timestamp of the sampling moment with microseconds precision."},
        {"timestamp_ns", make_intrusive<DataTypeUInt64>(), "Timestamp of the sampling moment in nanoseconds."},
        {"revision", make_intrusive<DataTypeUInt32>(), "ClickHouse server build revision. When connecting to the server by `clickhouse-client`, you see a string similar to `Connected to ClickHouse server version 19.18.1.`. This field contains the `revision`, but not the `version` of a server."},
        {"trace_type", make_intrusive<TraceDataType>(trace_values), "Trace type: "
            "`Real` represents collecting stack traces by wall-clock time. "
            "`CPU` represents collecting stack traces by CPU time. "
            "`Memory` represents collecting allocations and deallocations when memory allocation exceeds the subsequent watermark. "
            "`MemorySample` represents collecting random allocations and deallocations. "
            "`MemoryPeak` represents collecting updates of peak memory usage. "
            "`ProfileEvent` represents collecting of increments of profile events. "
            "`JemallocSample` represents collecting of jemalloc samples. "
            "`MemoryAllocatedWithoutCheck` represents collection of significant allocations (>16MiB) that is done with ignoring any memory limits (for ClickHouse developers only). "
            "`Instrumentation` represents traces collected by the instrumentation performed through XRay."
            " `MemoryLargeAllocation` represents a single charge to the global memory tracker whose size reached `min_allocation_size_to_log_stack_trace`; such a trace is also written to the server log (for ClickHouse developers only)."
        },
        {"cpu_id", make_intrusive<DataTypeUInt64>(), "CPU identifier."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "Thread identifier."},
        {"thread_name", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Thread name."},
        {"query_id", make_intrusive<DataTypeString>(), "Query identifier that can be used to get details about a query that was running from the query_log system table."},
        {"trace", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Stack trace at the moment of sampling. "
            "Except on FreeBSD, addresses inside the main ClickHouse binary are stored as physical file offsets, "
            "and frames outside it (shared libraries, JIT code) are stored as 0."},
        {"size", make_intrusive<DataTypeInt64>(), "For the memory trace types is a size in bytes: the allocated size for Memory and MemoryAllocatedWithoutCheck; "
            "the allocated size, negated on a deallocation, for MemorySample and JemallocSample; the new peak of the tracker for MemoryPeak; "
            "the size of the charge to the global memory tracker for MemoryLargeAllocation. For other trace types is 0."},
        {"ptr", make_intrusive<DataTypeUInt64>(), "An identifier of the allocated chunk, the same for its allocation and deallocation during one run of the server. It is not the address of the chunk, which is not published."},
        {"memory_context", make_intrusive<ContextDataType>(context_values), fmt::format("Memory Tracker context (only for Memory, MemoryPeak and MemoryLargeAllocation): {}", context_description)},
        {"memory_blocked_context", make_intrusive<ContextDataType>(context_values), fmt::format("Context for which memory tracker is blocked (for ClickHouse developers only): {}", context_description)},
        {"event", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "For trace type ProfileEvent is the name of updated profile event, for other trace types is an empty string."},
        {"increment", make_intrusive<DataTypeInt64>(), "For trace type ProfileEvent is the amount of increment of profile event, for other trace types is 0."},
        {"symbols", symbolized_type, "If the symbolization is enabled, contains demangled symbol names, corresponding to the `trace`. Symbolization can be enabled or disabled in the `symbolize` setting under `trace_log` in the server configuration file; the setting applies to profiler-collected trace types, while rows with the `Instrumentation` trace type are symbolized regardless of it. Symbolization is supported on ELF platforms (such as Linux) and macOS; on FreeBSD this column is always empty."},
        {"lines", symbolized_type, "If the symbolization is enabled, contains strings with file names with line numbers, corresponding to the `trace`. The `symbolize` setting applies to profiler-collected trace types, while rows with the `Instrumentation` trace type are symbolized regardless of it. Symbolization is supported on ELF platforms (such as Linux) and macOS; on FreeBSD this column is always empty. Source locations are best-effort: they require debug info (a `.dSYM` bundle on macOS) and are resolved for whichever loaded object (the main ClickHouse binary or a shared library) contains the frame's address; unresolved frames have empty entries."},
        {"function_id", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt32>()), "For trace type Instrumentation, ID assigned to the function in xray_instr_map section of elf-binary."},
        {"function_name", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "For trace type Instrumentation, name of the instrumented function."},
        {"handler", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "For trace type Instrumentation, handler of the instrumented function."},
        {"entry_type", make_intrusive<DataTypeNullable>(entry_type_enum), "For trace type Instrumentation, entry type of the instrumented function."},
        {"duration_nanoseconds", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "For trace type Instrumentation, time the function was running for in nanoseconds."},
    };
}

NamesAndAliases TraceLogElement::getNamesAndAliases()
{
    String build_id_hex;
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    build_id_hex = SymbolIndex::getSelfBuildIDHex();
#endif
    return
    {
        {"build_id", make_intrusive<DataTypeString>(), "\'" + build_id_hex + "\'"},
    };
}

void TraceLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    const auto & hostname = getFQDNOrHostName();
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(hostname.data(), hostname.size());
    ++i;
    const std::string_view version = VERSION_STRING;
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(version.data(), version.size());
    ++i;
    const std::string_view system_processor = SYSTEM_PROCESSOR;
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(system_processor.data(), system_processor.size());
    ++i;
    typeid_cast<ColumnUInt16 &>(*columns[i]).getData().push_back(static_cast<UInt16>(DateLUT::instance().toDayNum(event_time).toUnderType()));
    ++i;
    typeid_cast<ColumnUInt32 &>(*columns[i]).getData().push_back(static_cast<UInt32>(event_time));
    ++i;
    typeid_cast<ColumnDateTime64 &>(*columns[i]).getData().push_back(event_time_microseconds);
    ++i;
    typeid_cast<ColumnUInt64 &>(*columns[i]).getData().push_back(timestamp_ns);
    ++i;
    typeid_cast<ColumnUInt32 &>(*columns[i]).getData().push_back(ClickHouseRevision::getVersionRevision());
    ++i;
    typeid_cast<ColumnInt8 &>(*columns[i]).getData().push_back(static_cast<UInt8>(trace_type));
    ++i;
    typeid_cast<ColumnUInt64 &>(*columns[i]).getData().push_back(cpu_id);
    ++i;
    typeid_cast<ColumnUInt64 &>(*columns[i]).getData().push_back(thread_id);
    ++i;
    auto thread_name_str = toString(thread_name);
    typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(thread_name_str.data(), thread_name_str.size());
    ++i;
    typeid_cast<ColumnString &>(*columns[i]).insertData(query_id.data(), query_id.size());
    ++i;

    auto & column_trace = typeid_cast<ColumnArray &>(*columns[i]);
    ++i;
    auto & column_trace_inner = typeid_cast<ColumnUInt64 &>(column_trace.getData()).getData();
    for (const UInt64 address : trace)
        column_trace_inner.push_back(StackTrace::resolveAddressForStorage(reinterpret_cast<const void *>(address)));
    auto & offsets = column_trace.getOffsets();
    offsets.push_back(offsets.back() + trace.size());

    typeid_cast<ColumnInt64 &>(*columns[i]).getData().push_back(size);
    ++i;
    typeid_cast<ColumnUInt64 &>(*columns[i]).getData().push_back(hideAllocationAddress(ptr));
    ++i;
    if (memory_context.has_value())
    {
        typeid_cast<ColumnInt8 &>(*columns[i]).getData().push_back(static_cast<Int8>(memory_context.value()));
        ++i;
    }
    else
    {
        typeid_cast<ColumnInt8 &>(*columns[i]).getData().push_back(TRACE_MEMORY_CONTEXT_UNKNOWN);
        ++i;
    }
    if (memory_blocked_context.has_value())
    {
        typeid_cast<ColumnInt8 &>(*columns[i]).getData().push_back(static_cast<Int8>(memory_blocked_context.value()));
        ++i;
    }
    else
    {
        typeid_cast<ColumnInt8 &>(*columns[i]).getData().push_back(TRACE_MEMORY_CONTEXT_UNKNOWN);
        ++i;
    }

    if (event != ProfileEvents::end())
    {
        auto event_name = ProfileEvents::getName(event);
        typeid_cast<ColumnLowCardinality &>(*columns[i]).insertData(event_name.data(), event_name.size());
        ++i;
    }
    else
    {
        typeid_cast<ColumnLowCardinality &>(*columns[i]).insertDefault();
        ++i;
    }

    typeid_cast<ColumnInt64 &>(*columns[i]).getData().push_back(increment);
    ++i;

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    if (symbolize)
    {
        /// `system.trace_log` is a high-frequency table, so symbolize directly into the
        /// output columns to avoid per-row temporaries. Note that `trace` stores integer
        /// addresses, so we cast each element to a pointer individually rather than
        /// reinterpreting the whole buffer (which would violate strict aliasing).
        /// The runtime addresses are used, so frames outside the main executable keep their names.
        auto & column_symbols = typeid_cast<ColumnArray &>(*columns[i]);
        ++i;
        auto & column_symbols_inner = typeid_cast<ColumnLowCardinality &>(column_symbols.getData());

        auto & column_lines = typeid_cast<ColumnArray &>(*columns[i]);
        ++i;
        auto & column_lines_inner = typeid_cast<ColumnLowCardinality &>(column_lines.getData());

        const SymbolIndex & symbol_index = SymbolIndex::instance();
        size_t num_frames = trace.size();
        for (size_t frame = 0; frame < num_frames; ++frame)
        {
            /// The symbol name and the source location are looked up independently, exactly as in
            /// `symbolizeTrace` and `StackTrace::forEachFrame`: DWARF line resolution does not depend
            /// on the symbol table, so each column defaults to an empty string only when its own
            /// lookup fails.
            if (const auto * symbol = symbol_index.findSymbolByAddress(reinterpret_cast<const void *>(trace[frame])))
            {
                const char * symbol_name = symbol_index.getSymbolNameCString(*symbol);
                DemangleResult demangled = *symbol_name ? tryDemangle(symbol_name) : DemangleResult{};
                if (*symbol_name && demangled)
                    column_symbols_inner.insertData(demangled.get(), strlen(demangled.get()));
                else if (*symbol_name)
                {
                    /// The cached entry supplies its length without decoding the compact granule again.
                    std::string_view symbol_name_view = symbol_index.getSymbolName(*symbol);
                    column_symbols_inner.insertData(symbol_name_view.data(), symbol_name_view.size());
                }
                else
                    column_symbols_inner.insertDefault();
            }
            else
            {
                column_symbols_inner.insertDefault();
            }

            /// For non-innermost frames the address is a return address; subtract 1 so DWARF
            /// resolves the `call` instruction itself (mirrors `StackTrace::forEachFrame`).
            column_lines_inner.insert(AddressToLineCache::get(trace[frame] - (frame > 0 ? 1 : 0)));
        }

        column_symbols.getOffsets().push_back(column_symbols.getOffsets().back() + num_frames);
        column_lines.getOffsets().push_back(column_lines.getOffsets().back() + num_frames);
    }
    else
#endif
    {
        typeid_cast<ColumnArray &>(*columns[i]).insertDefault();
        ++i;
        typeid_cast<ColumnArray &>(*columns[i]).insertDefault();
        ++i;
    }

    typeid_cast<ColumnNullable &>(*columns[i])
        .insertData(function_id > 0 ? reinterpret_cast<const char *>(&function_id) : nullptr, sizeof(function_id));
    ++i;
    typeid_cast<ColumnNullable &>(*columns[i])
        .insertData(!function_name.empty() > 0 ? function_name.data() : nullptr, function_name.size());
    ++i;
    typeid_cast<ColumnNullable &>(*columns[i]).insertData(!handler.empty() > 0 ? handler.data() : nullptr, handler.size());
    ++i;
    typeid_cast<ColumnNullable &>(*columns[i])
        .insertData(entry_type.has_value() ? reinterpret_cast<const char *>(&entry_type.value()) : nullptr, sizeof(Instrumentation::EntryType));
    ++i;
    typeid_cast<ColumnNullable &>(*columns[i])
        .insertData(duration_nanoseconds.has_value() ? reinterpret_cast<const char *>(&duration_nanoseconds.value()) : nullptr, sizeof(UInt64));
    ++i;
}

}
