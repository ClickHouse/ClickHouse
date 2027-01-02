#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>

#if USE_DELTA_KERNEL_RS
#include "delta_kernel_ffi.hpp"


#include <Common/Hex.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Core/UUID.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Processors/Chunk.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/castColumn.h>
#include <IO/WriteHelpers.h>

#include <Poco/RandomStream.h>
#include <Poco/String.h>
#include <fmt/ranges.h>
#include <filesystem>


namespace DB::ErrorCodes
{
    extern const int DELTA_KERNEL_ERROR;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

namespace DeltaLake
{

std::string generateWritePath(const std::string & prefix, const std::string & format_str)
{
    return std::filesystem::path(prefix) / (DB::toString(DB::UUIDHelpers::generateV4()) + "." + Poco::toLower(format_str));
}

DB::SharedHeader makeDeltaWriteHeader(const DB::Block & sample, const DB::NamesAndTypesList & write_schema)
{
    DB::Block header = sample;
    for (size_t i = 0; i < header.columns(); ++i)
    {
        auto & col = header.getByPosition(i);
        auto schema_col = write_schema.tryGetByName(col.name);
        if (schema_col && !schema_col->type->equals(*col.type))
        {
            col.type = schema_col->type;
            col.column = col.type->createColumn();
        }
    }
    return std::make_shared<const DB::Block>(std::move(header));
}

DB::Chunk castChunkToDeltaWriteSchema(const DB::Chunk & chunk, const DB::Block & in_header, const DB::Block & out_header, bool accurate)
{
    const auto & in_columns = chunk.getColumns();
    DB::Columns out_columns;
    out_columns.reserve(in_columns.size());
    for (size_t i = 0; i < in_columns.size(); ++i)
    {
        const auto & from = in_header.getByPosition(i);
        const auto & to_type = out_header.getByPosition(i).type;
        if (from.type->equals(*to_type))
            out_columns.push_back(in_columns[i]);
        else
            out_columns.push_back(
                accurate
                    ? DB::castColumnAccurate({in_columns[i], from.type, from.name}, to_type)
                    : DB::castColumn({in_columns[i], from.type, from.name}, to_type));
    }
    return DB::Chunk(std::move(out_columns), chunk.getNumRows());
}

::KernelStringSlice KernelUtils::toDeltaString(std::string_view string)
{
    return ::KernelStringSlice{ .ptr = string.data(), .len = string.size() };
}

std::string KernelUtils::fromDeltaString(::KernelStringSlice slice)
{
    return std::string(slice.ptr, slice.len);
}

void * KernelUtils::allocateString(::KernelStringSlice slice)
{
    return new std::string(slice.ptr, slice.len);
}

namespace
{

std::mutex mutex;
[[clang::no_destroy]] std::unordered_map<uintptr_t, std::string> allocated_errors;

uintptr_t ptrToInt(void * error)
{
    return reinterpret_cast<uintptr_t>(error);
}

void recordKernelErrorAllocation(uintptr_t error, std::string error_message)
{
    std::lock_guard guard(mutex);

    const auto [it, inserted] = allocated_errors.emplace(error, error_message);

    if (!inserted)
    {
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Trying to record already allocated error. (Current Message: {}, Previous Message: {})",
            error_message, it->second);
    }
}

std::string forgetKernelErrorAllocation(uintptr_t error)
{
    std::lock_guard guard(mutex);

    const auto it = allocated_errors.find(error);
    if (it == allocated_errors.end())
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Trying to deallocate unregistered error");

    std::string recorded_message = std::move(it->second);
    allocated_errors.erase(it);

    return recorded_message;
}

bool isKernelErrorAllocation(uintptr_t error)
{
    std::lock_guard guard(mutex);
    return allocated_errors.contains(error);
}

constexpr std::string_view callback_exception_marker = "(ClickHouse exception ";
constexpr size_t callback_exception_token_size = 32;

struct CallbackException
{
    const void * owner;
    std::exception_ptr exception;
};

std::mutex callback_exceptions_mutex;
[[clang::no_destroy]] std::unordered_map<std::string, CallbackException> callback_exceptions;

std::string generateCallbackExceptionToken()
{
    Poco::RandomInputStream random;
    std::string token(callback_exception_token_size, '\0');
    for (size_t i = 0; i < callback_exception_token_size / 2; ++i)
        writeHexByteLowercase(static_cast<UInt8>(random.get()), &token[i * 2]);
    return token;
}

std::exception_ptr takeCallbackException(std::string_view message)
{
    std::lock_guard guard(callback_exceptions_mutex);
    for (size_t pos = message.find(callback_exception_marker); pos != std::string_view::npos;
         pos = message.find(callback_exception_marker, pos + 1))
    {
        const auto token = message.substr(pos + callback_exception_marker.size());
        if (token.size() <= callback_exception_token_size || token[callback_exception_token_size] != ')')
            continue;
        if (auto it = callback_exceptions.find(std::string(token.substr(0, callback_exception_token_size)));
            it != callback_exceptions.end())
        {
            auto exception = std::move(it->second.exception);
            callback_exceptions.erase(it);
            return exception;
        }
    }
    return {};
}

}

std::string KernelUtils::rememberCallbackException(const void * owner, std::exception_ptr exception)
{
    auto token = generateCallbackExceptionToken();
    std::lock_guard guard(callback_exceptions_mutex);
    while (callback_exceptions.contains(token))
        token = generateCallbackExceptionToken();
    callback_exceptions.emplace(token, CallbackException{.owner = owner, .exception = std::move(exception)});
    return fmt::format("{}{})", callback_exception_marker, token);
}

void KernelUtils::forgetCallbackExceptions(const void * owner)
{
    std::lock_guard guard(callback_exceptions_mutex);
    std::erase_if(callback_exceptions, [owner](const auto & entry) { return entry.second.owner == owner; });
}

::EngineError * KernelUtils::allocateError(::FFIKernelError etype, ::KernelStringSlice message)
{
    auto * error = new ::EngineError;
    error->etype = etype;

    std::string error_message(message.ptr, message.len);
    recordKernelErrorAllocation(ptrToInt(error), error_message);

    LOG_TRACE(
        getLogger("KernelUtils"),
        "Allocated KernelError (EType: {}, Message: {})",
        etype, error_message);

    return error;
}

[[noreturn]] void KernelUtils::throwError(::EngineError * error, const std::string & from)
{
    if (error == nullptr)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unpacking nullptr DeltaLake kernel error. (in: {})", from);

    uintptr_t error_ptr = ptrToInt(error);

    if (isKernelErrorAllocation(error_ptr))
    {
        LOG_TRACE(
            getLogger("KernelUtils"),
            "Deallocating KernelError (in {})",
            from);

        ::FFIKernelError etype = error->etype;
        delete error;

        std::string error_message = forgetKernelErrorAllocation(error_ptr);

        if (auto exception = takeCallbackException(error_message))
        {
            try
            {
                std::rethrow_exception(exception);
            }
            catch (DB::Exception & e)
            {
                e.addMessage("in {}", from);
                throw;
            }
        }

        throw DB::Exception(
            DB::ErrorCodes::DELTA_KERNEL_ERROR,
            "Received DeltaLake kernel error {}: {} (in {})",
            etype, error_message, from);
    }
    else
    {
        ::FFIKernelError etype = error->etype;
        delete error;

        LOG_ERROR(
            getLogger("KernelUtils"),
            "Received unknown error from DeltaLake kernel. (EType: {}) (in {})",
            etype, from);

        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Received unknown error from DeltaLake kernel. (EType: {}) (in {})",
            etype, from);
    }
}

std::string appendToLogicalPath(const std::string & logical_path, const std::string & field_name)
{
    std::string result = logical_path;
    if (!result.empty())
        result += '.';
    for (char c : field_name)
    {
        if (c == '.' || c == '\\')
            result += '\\';
        result += c;
    }
    return result;
}

std::optional<std::string> tryGetPhysicalName(const std::string & name, const DB::NameToNameMap & physical_names_map)
{
    if (physical_names_map.empty())
        return name;

    auto it = physical_names_map.find(name);
    if (it == physical_names_map.end())
        return std::nullopt;
    return it->second;
}

std::string getPhysicalName(const std::string & name, const DB::NameToNameMap & physical_names_map)
{
    auto physical_name = tryGetPhysicalName(name, physical_names_map);
    if (!physical_name)
    {
        DB::Names keys;
        keys.reserve(physical_names_map.size());
        for (const auto & [key, _] : physical_names_map)
            keys.push_back(key);

        /// The map comes from external Delta metadata; the name comes from the ClickHouse
        /// schema. A miss is external-schema drift (catchable), not an internal invariant.
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA,
            "Column {} is not present in the DeltaLake column mapping. There are only columns: {}. "
            "The column may have been renamed or dropped in the Delta table",
            name, fmt::join(keys, ", "));
    }
    return *physical_name;
}

std::string getPhysicalColumnName(const std::string & column_name, const DB::NameToNameMap & physical_names_map)
{
    if (physical_names_map.empty())
        return column_name;
    return getPhysicalName(appendToLogicalPath({}, column_name), physical_names_map);
}

DB::DataTypePtr replaceTypeNamesToPhysicalRecursively(
    const DB::DataTypePtr & type,
    const std::string & parent_logical_name,
    const std::string & parent_physical_name,
    const DB::NameToNameMap & physical_names_map)
{
    if (physical_names_map.empty())
        return type;

    /// The fields of a struct inside an array or a map have physical names of their own. The schema visitor
    /// stores them under the special names the kernel gives to an array element and to a map key and value,
    /// and, as the element, key and value have no physical names, without a physical parent prefix.
    if (const auto * array_type = typeid_cast<const DB::DataTypeArray *>(type.get()))
    {
        return make_intrusive<DB::DataTypeArray>(replaceTypeNamesToPhysicalRecursively(
            array_type->getNestedType(), appendToLogicalPath(parent_logical_name, "array_element"), "", physical_names_map));
    }

    if (const auto * map_type = typeid_cast<const DB::DataTypeMap *>(type.get()))
    {
        return make_intrusive<DB::DataTypeMap>(
            replaceTypeNamesToPhysicalRecursively(
                map_type->getKeyType(), appendToLogicalPath(parent_logical_name, "map_key"), "", physical_names_map),
            replaceTypeNamesToPhysicalRecursively(
                map_type->getValueType(), appendToLogicalPath(parent_logical_name, "map_value"), "", physical_names_map));
    }

    if (const auto * nullable_type = typeid_cast<const DB::DataTypeNullable *>(type.get()))
    {
        return make_intrusive<DB::DataTypeNullable>(replaceTypeNamesToPhysicalRecursively(
            nullable_type->getNestedType(), parent_logical_name, parent_physical_name, physical_names_map));
    }

    const auto * tuple_type = typeid_cast<const DB::DataTypeTuple *>(type.get());
    if (!tuple_type || !tuple_type->hasExplicitNames())
        return type;

    const auto & element_names = tuple_type->getElementNames();
    const auto & elements = tuple_type->getElements();

    DB::Names result_element_names;
    DB::DataTypes result_elements;
    result_element_names.resize(element_names.size());
    result_elements.resize(element_names.size());

    for (size_t i = 0; i < element_names.size(); ++i)
    {
        const auto & element_name = element_names[i];
        const auto full_element_name = appendToLogicalPath(parent_logical_name, element_name);

        auto physical_name = tryGetPhysicalName(full_element_name, physical_names_map);
        /// full_child_physical_path: the complete "parent.child" physical path as stored in the
        /// map (e.g. "d2.inner" or "d2.inner.a.foo"). Passed to recursive calls so that deeper
        /// levels can correctly strip *their* parent prefix regardless of nesting depth.
        std::string full_child_physical_path;
        if (physical_name)
        {
            full_child_physical_path = *physical_name;
            /// The map value is the full physical path "parent_physical.child_physical".
            /// Strip the parent prefix to get just the child's local physical name.
            /// We cannot use find_last_of('.') because the child physical name may itself
            /// contain dots (e.g. column mapping "name" mode where logical name "a.foo" is
            /// also used as the physical name).
            if (!parent_physical_name.empty() && physical_name->size() > parent_physical_name.size() + 1)
                result_element_names[i] = physical_name->substr(parent_physical_name.size() + 1);
            else
                result_element_names[i] = *physical_name;
        }
        else
        {
            /// Field not in the map (no column mapping). Reconstruct a best-effort full path
            /// so children at deeper levels still have a correct prefix to strip against.
            full_child_physical_path = parent_physical_name.empty()
                ? element_name
                : parent_physical_name + "." + element_name;
            result_element_names[i] = element_name;
        }

        const auto & child_type = elements[i];
        result_elements[i] = replaceTypeNamesToPhysicalRecursively(child_type, full_element_name, full_child_physical_path, physical_names_map);
    }
    return make_intrusive<DB::DataTypeTuple>(result_elements, result_element_names);
}

DB::DataTypePtr useTimeZoneOfFilterColumn(const DB::DataTypePtr & type, const std::string & name, const DB::ActionsDAG & filter)
{
    const auto type_without_nullable = DB::removeNullable(type);
    const auto * datetime64 = typeid_cast<const DB::DataTypeDateTime64 *>(type_without_nullable.get());
    if (!datetime64)
        return type;

    for (const auto * input : filter.getInputs())
    {
        if (input->result_name != name)
            continue;

        const auto filter_type = DB::removeLowCardinalityAndNullable(input->result_type);
        const auto * time_zone = dynamic_cast<const TimezoneMixin *>(filter_type.get());
        if (!time_zone)
            return type;

        DB::DataTypePtr result = DB::make_intrusive<DB::DataTypeDateTime64>(datetime64->getScale(), *time_zone);
        return type->isNullable() ? DB::makeNullable(result) : result;
    }
    return type;
}

}

#endif
