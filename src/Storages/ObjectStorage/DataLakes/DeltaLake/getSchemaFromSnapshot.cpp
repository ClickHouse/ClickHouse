#include "config.h"

#if USE_DELTA_KERNEL_RS
#include <DataTypes/DataTypeFactory.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/getSchemaFromSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaTypeMapping.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelPointerWrapper.h>

#include <base/scope_guard.h>
#include <Core/TypeId.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <string_view>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeDecimalBase.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>

#include <IO/WriteHelpers.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/Dynamic/Var.h>

#include <fmt/format.h>

#include "delta_kernel_ffi.hpp"

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{
    DataTypePtr getSimpleDataTypeFromTypeIndex(TypeIndex type_index)
    {
        std::string_view name = magic_enum::enum_name(type_index);
        return DB::DataTypeFactory::instance().get(std::string(name), nullptr);
    }

    bool isSimpleDataType(TypeIndex type_index)
    {
        switch (type_index)
        {
            case TypeIndex::UInt8: [[fallthrough]];
            case TypeIndex::UInt16: [[fallthrough]];
            case TypeIndex::UInt32: [[fallthrough]];
            case TypeIndex::UInt64: [[fallthrough]];
            case TypeIndex::UInt128: [[fallthrough]];
            case TypeIndex::UInt256: [[fallthrough]];
            case TypeIndex::Int8: [[fallthrough]];
            case TypeIndex::Int16: [[fallthrough]];
            case TypeIndex::Int32: [[fallthrough]];
            case TypeIndex::Int64: [[fallthrough]];
            case TypeIndex::Int128: [[fallthrough]];
            case TypeIndex::Int256: [[fallthrough]];
            case TypeIndex::Float32: [[fallthrough]];
            case TypeIndex::Float64: [[fallthrough]];
            case TypeIndex::Date: [[fallthrough]];
            case TypeIndex::Date32: [[fallthrough]];
            case TypeIndex::DateTime: [[fallthrough]];
            case TypeIndex::DateTime64: [[fallthrough]];
            case TypeIndex::UUID: [[fallthrough]];
            case TypeIndex::String:
                return true;
            default:
                return false;
        }
    }
}
}

namespace DeltaLake
{

/**
 * A helper class for SchemaVisitor.
 * Holds state for SchemaVisitor methods to collect visitor result.
 */
class SchemaVisitorData
{
    friend class SchemaVisitor;

public:
    /// `engine` is required by FFI helpers such as `::get_from_metadata_map`. Pass `nullptr` only
    /// for visit paths that make no engine-bound FFI calls (e.g. partition column extraction).
    explicit SchemaVisitorData(::SharedExternEngine * engine_) : engine(engine_) {}

    struct SchemaResult
    {
        DB::NamesAndTypesList names_and_types;
        DB::NameToNameMap physical_names_map;
        std::unordered_set<String> timestamp_ntz_paths;
        DeltaTimestampColumns timestamp_columns;
        /// A Delta field name may contain a dot, so two leaves can flatten to one writer path: a path
        /// that a Delta `timestamp` leaf also takes is ambiguous and keeps the default annotation.
        std::unordered_set<String> timestamp_writer_paths;
    };
    SchemaResult getSchemaResult();
    [[nodiscard]] const DB::Names & getPartitionColumns() const { return partition_columns; }

private:
    struct Field;
    /// `element`/`key`/`value` are the Parquet writer's words for array and map children; the kernel's differ.
    enum class ParentKind { Struct, Array, Map };

    DB::NamesAndTypesList getNamesAndTypesFromList(
        size_t list_idx,
        const std::string & parent_logical_path,
        const std::string & parent_physical_path,
        const std::string & parent_writer_path,
        ParentKind parent_kind,
        SchemaResult & result);

    struct Field
    {
        Field(
            const std::string & name_,
            const DB::TypeIndex & type_,
            bool nullable_,
            const std::string & physical_name_)
            : name(name_), type(type_), nullable(nullable_), physical_name(physical_name_) {}

        /// Column name.
        const std::string name;
        /// Column type.
        const DB::TypeIndex type;
        /// Column nullability.
        const bool nullable;
        /// In case of columnMapping.mode = 'name',
        /// physical name of the column in parquet metadata
        /// will be different from table schema column name.
        const std::string physical_name;

        /// If type is complex (array, map, struct), whether it can contain nullable values.
        bool value_contains_null{};
        /// If type is complex (array, map, struct), list id of the child list.
        size_t child_list_id{};

        size_t precision = 0; /// For Decimal.
        size_t scale = 0; /// For Decimal.

        /// There is no TypeIndex::Bool, so we need to tell
        /// when it is int8 and when it is bool.
        bool is_bool = false;

        bool is_timestamp_ntz = false;

        /// Whether the field metadata records a type change (`delta.typeChanges`, type widening).
        bool has_type_changes = false;
    };
    using Fields = std::vector<Field>;

    /// See delta-kernel-rs/fii/src/schema.rs for type_lists explanation.
    std::unordered_map<size_t, std::unique_ptr<Fields>> type_lists;
    /// Global counter for type lists.
    size_t list_counter = 0;
    /// A list of partition columns.
    /// Partition columns are not shown in global read schema,
    /// because they are not stored in the actual data,
    /// but instead in data paths directories.
    DB::Names partition_columns;
    /// Engine handle required by FFI helpers such as `::get_from_metadata_map`.
    ::SharedExternEngine * engine;

    std::exception_ptr visitor_exception;

    const LoggerPtr log = getLogger("SchemaVisitor");

    using KernelScan = KernelPointerWrapper<::SharedScan, ::free_scan>;
};

/**
 * A schema visitor class.
 * To get table schema, call visitTableSchema().
 * To get read schema, call visitReadSchema().
 * To get partition columns, call visitPartitionColumns().
 */
class SchemaVisitor
{
    using KernelSharedSchema = KernelPointerWrapper<::SharedSchema, ::free_schema>;
    using KernelStringSliceIterator = KernelPointerWrapper<::StringSliceIterator, ::free_string_slice_data>;
public:
    static void visitTableSchema(::SharedSnapshot * snapshot, SchemaVisitorData & data)
    {
        KernelSharedSchema schema(::logical_schema(snapshot));
        auto visitor = createVisitor(data);
        [[maybe_unused]] size_t result = ::visit_schema(schema.get(), &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (data.visitor_exception)
            std::rethrow_exception(data.visitor_exception);
    }

    static void visitReadSchema(::SharedScan * scan, SchemaVisitorData & data)
    {
        KernelSharedSchema schema(::scan_physical_schema(scan));
        auto visitor = createVisitor(data);
        [[maybe_unused]] size_t result = ::visit_schema(schema.get(), &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (data.visitor_exception)
            std::rethrow_exception(data.visitor_exception);
    }

    static void visitWriteSchema(::SharedWriteContext * write_context, SchemaVisitorData & data)
    {
        KernelSharedSchema schema(::get_write_schema(write_context));
        auto visitor = createVisitor(data);
        [[maybe_unused]] size_t result = ::visit_schema(schema.get(), &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (data.visitor_exception)
            std::rethrow_exception(data.visitor_exception);
    }

    static void visitPartitionColumns(::SharedSnapshot * snapshot, SchemaVisitorData & data)
    {
        KernelStringSliceIterator partition_columns_iter(::get_partition_columns(snapshot));
        while (::string_slice_next(partition_columns_iter.get(), &data, &visitorWrapper<visitPartitionColumn>)) {}

        if (data.visitor_exception)
            std::rethrow_exception(data.visitor_exception);
    }

    static void visitSchema(::SharedSchema * schema, SchemaVisitorData & data)
    {
        auto visitor = createVisitor(data);
        [[maybe_unused]] size_t result = ::visit_schema(schema, &visitor);
        chassert(result == 0, "Unexpected result: " + DB::toString(result));

        if (data.visitor_exception)
            std::rethrow_exception(data.visitor_exception);
    }

private:
    static void setVisitorException(SchemaVisitorData * state)
    {
        if (!state->visitor_exception)
            state->visitor_exception = std::current_exception();
    }

    template <auto Func, typename... Args>
    static std::invoke_result_t<decltype(Func), void*, Args...> visitorWrapper(void * data, Args... args)
    {
        SchemaVisitorData * state = static_cast<SchemaVisitorData *>(data);
        if (!state->visitor_exception)
        {
            try
            {
                return Func(data, args...);
            }
            catch (...)
            {
                LOG_ERROR(state->log, "Error while visiting schema: {}", DB::getCurrentExceptionMessage(true));
                setVisitorException(state);
            }
        }
        if constexpr (std::is_void_v<decltype(Func(data, args...))>)
            return;
        else
            return {};
    }

    static void visitPartitionColumn(void * data, ::KernelStringSlice slice)
    {
        SchemaVisitorData * state = static_cast<SchemaVisitorData *>(data);
        state->partition_columns.push_back(KernelUtils::fromDeltaString(slice));
    }

    static ::EngineSchemaVisitor createVisitor(SchemaVisitorData & data)
    {
        return ::EngineSchemaVisitor{
            .data = &data,
            .make_field_list = &visitorWrapper<makeFieldList>,
            .visit_struct = &visitorWrapper<tupleTypeVisitor>,
            .visit_array = &visitorWrapper<arrayTypeVisitor>,
            .visit_map = &visitorWrapper<mapTypeVisitor>,
            .visit_decimal = &visitorWrapper<decimalTypeVisitor>,
            .visit_string = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::String>>,
            .visit_long = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Int64>>,
            .visit_integer = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Int32>>,
            .visit_short = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Int16>>,
            .visit_byte = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Int8>>,
            .visit_float = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Float32>>,
            .visit_double = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Float64>>,
            .visit_boolean = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Int8, true>>,
            .visit_binary = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::String>>,
            .visit_date = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::Date32>>,
            .visit_timestamp = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::DateTime64>>,
            .visit_timestamp_ntz = &visitorWrapper<simpleTypeVisitor<DB::TypeIndex::DateTime64, false, true>>,
            .visit_interval_year_month = &visitorWrapper<visitIntervalYearMonth>,
            .visit_interval_day_time = &visitorWrapper<visitIntervalDayTime>,
            .visit_void = &visitorWrapper<visitVoid>,
            .visit_variant = &visitorWrapper<visitVariant>,
            .visit_geometry = &visitorWrapper<visitGeometry>,
            .visit_geography = &visitorWrapper<visitGeography>,
            .visit_user_defined = &visitorWrapper<visitUserDefined>,
        };
    }

    static uintptr_t makeFieldList(void * data, uintptr_t capacity_hint)
    {
        SchemaVisitorData * state = static_cast<SchemaVisitorData *>(data);
        size_t id = state->list_counter++;

        auto list = std::make_unique<SchemaVisitorData::Fields>();
        if (capacity_hint > 0)
            list->reserve(capacity_hint);

        state->type_lists.emplace(id, std::move(list));
        return id;
    }

    static std::unique_ptr<std::string> extractPhysicalName(
        const ::CMetadataMap * metadata,
        SchemaVisitorData * state)
    {
        std::string * physical_name = static_cast<std::string *>(KernelUtils::unwrapResult(
            ::get_from_metadata_map(
                metadata,
                KernelUtils::toDeltaString("delta.columnMapping.physicalName"),
                /* kind_out */ nullptr,
                KernelUtils::allocateString,
                state->engine),
            "get_from_metadata_map"));
        return physical_name ? std::unique_ptr<std::string>(physical_name) : nullptr;
    }

    static bool hasTypeChanges(const ::CMetadataMap * metadata, SchemaVisitorData * state)
    {
        std::unique_ptr<std::string> type_changes(static_cast<std::string *>(KernelUtils::unwrapResult(
            ::get_from_metadata_map(
                metadata,
                KernelUtils::toDeltaString("delta.typeChanges"),
                /* kind_out */ nullptr,
                KernelUtils::allocateString,
                state->engine),
            "get_from_metadata_map")));
        return type_changes != nullptr;
    }

    template <DB::TypeIndex type, bool is_bool = false, bool is_timestamp_ntz = false>
    static void simpleTypeVisitor(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name,
        bool nullable,
        const ::CMetadataMap * metadata)
    {
        SchemaVisitorData * state = static_cast<SchemaVisitorData *>(data);
        auto it = state->type_lists.find(sibling_list_id);
        if (it == state->type_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "List with id {} does not exist", sibling_list_id);
        }

        const std::string column_name(name.ptr, name.len);
        const auto physical_name_ptr = extractPhysicalName(metadata, state);
        const std::string physical_name = physical_name_ptr ? *physical_name_ptr : "";

        LOG_TEST(
            state->log,
            "List id: {}, column name: {} (physical name: {}), type: {}, nullable: {}",
            sibling_list_id, column_name, physical_name, type, nullable);

        SchemaVisitorData::Field field(column_name, std::move(type), nullable, physical_name);
        field.is_bool = is_bool;
        field.is_timestamp_ntz = is_timestamp_ntz;
        field.has_type_changes = hasTypeChanges(metadata, state);
        it->second->push_back(std::move(field));
    }

    static void decimalTypeVisitor(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name,
        bool nullable,
        const ::CMetadataMap * metadata,
        uint8_t precision,
        uint8_t scale)
    {
        const auto type = DB::TypeIndex::Decimal32;
        SchemaVisitorData * state = static_cast<SchemaVisitorData *>(data);
        auto it = state->type_lists.find(sibling_list_id);
        if (it == state->type_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "List with id {} does not exist", sibling_list_id);
        }

        const std::string column_name(name.ptr, name.len);
        const auto physical_name_ptr = extractPhysicalName(metadata, state);
        const std::string physical_name = physical_name_ptr ? *physical_name_ptr : "";

        LOG_TEST(
            state->log,
            "List id: {}, column name: {} (physical name: {}), type: {}, nullable: {}",
            sibling_list_id, column_name, physical_name, type, nullable);

        SchemaVisitorData::Field field(column_name, type, nullable, physical_name);
        field.precision = precision;
        field.scale = scale;
        it->second->push_back(std::move(field));
    }

    static void arrayTypeVisitor(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name,
        bool nullable,
        const ::CMetadataMap * metadata,
        uintptr_t child_list_id)
    {
        listBasedTypeVisitor<DB::TypeIndex::Array>(data, sibling_list_id, name, nullable, metadata, child_list_id);
    }

    static void tupleTypeVisitor(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name,
        bool nullable,
        const ::CMetadataMap * metadata,
        uintptr_t child_list_id)
    {
        listBasedTypeVisitor<DB::TypeIndex::Tuple>(data, sibling_list_id, name, nullable, metadata, child_list_id);
    }

    static void mapTypeVisitor(
        void *data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name,
        bool nullable,
        const ::CMetadataMap * metadata,
        uintptr_t child_list_id)
    {
        listBasedTypeVisitor<DB::TypeIndex::Map>(data, sibling_list_id, name, nullable, metadata, child_list_id);
    }

    static void visitVariant(
        [[maybe_unused]] void * data,
        [[maybe_unused]] uintptr_t sibling_list_id,
        [[maybe_unused]] ::KernelStringSlice name,
        [[maybe_unused]] bool nullable,
        [[maybe_unused]] const ::CMetadataMap * metadata)
    {
        /// Not simple to support,
        /// delta lake has its own Variant serialization.
        const std::string column_name(name.ptr, name.len);
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "Unsupported Variant data type: {}", column_name);
    }

    [[noreturn]] static void throwUnsupportedType(std::string_view type_name, ::KernelStringSlice name)
    {
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "Unsupported {} data type: {}", type_name, std::string(name.ptr, name.len));
    }

    static void visitIntervalYearMonth(void *, uintptr_t, ::KernelStringSlice name, bool, const ::CMetadataMap *)
    {
        throwUnsupportedType("interval year to month", name);
    }

    static void visitIntervalDayTime(void *, uintptr_t, ::KernelStringSlice name, bool, const ::CMetadataMap *)
    {
        throwUnsupportedType("interval day to second", name);
    }

    static void visitVoid(void *, uintptr_t, ::KernelStringSlice name, bool, const ::CMetadataMap *)
    {
        throwUnsupportedType("void", name);
    }

    static void visitGeometry(void *, uintptr_t, ::KernelStringSlice name, bool, const ::CMetadataMap *, ::KernelStringSlice /* crs */)
    {
        throwUnsupportedType("geometry", name);
    }

    static void visitGeography(
        void *, uintptr_t, ::KernelStringSlice name, bool, const ::CMetadataMap *, ::KernelStringSlice /* crs */, ::KernelStringSlice /* algorithm */)
    {
        throwUnsupportedType("geography", name);
    }

    static void visitUserDefined(
        void *, uintptr_t, ::KernelStringSlice name, bool, const ::CMetadataMap *, uintptr_t /* child_list_id */, ::FfiNullableStringMap /* annotation */)
    {
        throwUnsupportedType("user-defined", name);
    }

    template <DB::TypeIndex type>
    static void listBasedTypeVisitor(
        void * data,
        uintptr_t sibling_list_id,
        ::KernelStringSlice name,
        bool nullable,
        const ::CMetadataMap * metadata,
        uintptr_t child_list_id)
    {
        SchemaVisitorData * state = static_cast<SchemaVisitorData *>(data);
        auto it = state->type_lists.find(sibling_list_id);
        if (it == state->type_lists.end())
        {
            throw DB::Exception(
                DB::ErrorCodes::LOGICAL_ERROR,
                "List with id {} does not exist", sibling_list_id);
        }

        const std::string column_name(name.ptr, name.len);
        const auto physical_name_ptr = extractPhysicalName(metadata, state);
        const std::string physical_name = physical_name_ptr ? *physical_name_ptr : "";

        LOG_TEST(
            state->log,
            "List id: {}, column name: {} (physical name: {}), type: {}, "
            "nullable: {}, child list id: {}",
            sibling_list_id, column_name, physical_name, type, nullable, child_list_id);

        SchemaVisitorData::Field field(column_name, std::move(type), nullable, physical_name);
        field.child_list_id = child_list_id;
        it->second->push_back(field);
    }
};

SchemaVisitorData::SchemaResult SchemaVisitorData::getSchemaResult()
{
    SchemaResult result;
    result.names_and_types = getNamesAndTypesFromList(0, "", "", "", ParentKind::Struct, result);
    chassert(result.names_and_types.size() == type_lists[0]->size());
    for (const auto & path : result.timestamp_writer_paths)
        result.timestamp_ntz_paths.erase(path);
    return result;
}

DB::NamesAndTypesList SchemaVisitorData::getNamesAndTypesFromList(
    size_t list_idx,
    const std::string & parent_logical_path,
    const std::string & parent_physical_path,
    const std::string & parent_writer_path,
    ParentKind parent_kind,
    SchemaResult & result)
{
    DB::NamesAndTypesList names_and_types;
    size_t child_index = 0;
    for (const auto & field : *type_lists[list_idx])
    {
        std::string writer_component = field.name;
        if (parent_kind == ParentKind::Array)
            writer_component = "element";
        else if (parent_kind == ParentKind::Map)
            writer_component = child_index == 0 ? "key" : "value";
        ++child_index;
        const std::string field_writer_path
            = parent_writer_path.empty() ? writer_component : parent_writer_path + "." + writer_component;

        DB::DataTypePtr type;
        if (field.is_bool)
        {
            type = DB::DataTypeFactory::instance().get("Bool");
            if (field.nullable)
                type = DB::make_intrusive<DB::DataTypeNullable>(type);
        }
        else if (field.type == DB::TypeIndex::Decimal32)
        {
            type = DB::createDecimal<DB::DataTypeDecimal>(field.precision, field.scale);
            if (field.nullable)
                type = DB::make_intrusive<DB::DataTypeNullable>(type);
        }
        else if (field.type == DB::TypeIndex::DateTime64)
        {
            type = DB::make_intrusive<DB::DataTypeDateTime64>(6);
            if (field.nullable)
                type = DB::make_intrusive<DB::DataTypeNullable>(type);
        }
        else if (DB::isSimpleDataType(field.type))
        {
            type = DB::getSimpleDataTypeFromTypeIndex(field.type);
            if (field.nullable)
                type = DB::make_intrusive<DB::DataTypeNullable>(type);
        }
        else
        {
            if (!field.child_list_id)
            {
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "Unsupported simple data type: {}", field.type);
            }

            DB::WhichDataType which(field.type);
            /// Compute full ancestor paths for this field so children at any
            /// depth use the complete logical/physical path as the map key/value.
            const std::string field_logical_path = appendToLogicalPath(parent_logical_path, field.name);
            const std::string field_physical_path = (!field.physical_name.empty() && !parent_physical_path.empty())
                ? parent_physical_path + "." + field.physical_name
                : field.physical_name;

            if (which.isTuple())
            {
                auto child_names_and_types = getNamesAndTypesFromList(
                    field.child_list_id, field_logical_path, field_physical_path, field_writer_path, ParentKind::Struct, result);
                type = DB::make_intrusive<DB::DataTypeTuple>(child_names_and_types.getTypes(), child_names_and_types.getNames());
            }
            else if (which.isArray())
            {
                auto child_types = getNamesAndTypesFromList(
                    field.child_list_id, field_logical_path, field_physical_path, field_writer_path, ParentKind::Array, result);
                if (child_types.size() != 1)
                {
                    throw DB::Exception(
                        DB::ErrorCodes::LOGICAL_ERROR,
                        "Unexpected number of types in array: {}",
                        child_types.size());
                }

                type = DB::make_intrusive<DB::DataTypeArray>(child_types.getTypes()[0]);
            }
            else if (which.isMap())
            {
                auto child_names_and_types = getNamesAndTypesFromList(
                    field.child_list_id, field_logical_path, field_physical_path, field_writer_path, ParentKind::Map, result);
                auto child_types = child_names_and_types.getTypes();
                if (child_types.size() != 2)
                {
                    throw DB::Exception(
                        DB::ErrorCodes::LOGICAL_ERROR,
                        "Unexpected number of types in array: {}",
                        child_types.size());
                }
                type = DB::make_intrusive<DB::DataTypeMap>(child_types[0], child_types[1]);
            }
            else
            {
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "Column {} has unsupported complex data type: {}", field.name, field.type);
            }
        }
        chassert(type);
        /// A partition column is top-level and never written to a data file, so it takes no writer path.
        const bool in_data_file = !parent_writer_path.empty()
            || std::find(partition_columns.begin(), partition_columns.end(), field.name) == partition_columns.end();
        if (in_data_file && field.is_timestamp_ntz)
            result.timestamp_ntz_paths.insert(field_writer_path);
        else if (in_data_file && field.type == DB::TypeIndex::DateTime64)
            result.timestamp_writer_paths.insert(field_writer_path);
        /// delta-kernel splits a column name on dots: https://github.com/ClickHouse/ClickHouse/issues/118775
        if (in_data_file && parent_logical_path.empty() && field.type == DB::TypeIndex::DateTime64 && !field.has_type_changes
            && !field.name.contains('.'))
            result.timestamp_columns.emplace(
                field.name,
                DeltaTimestampColumn{
                    field.is_timestamp_ntz ? DeltaTimestampKind::TimestampNtz : DeltaTimestampKind::Timestamp, field.nullable});

        if (!field.physical_name.empty())
        {
            /// Use the full ancestor path as the map key so that lookups in
            /// replaceTypeNamesToPhysicalRecursively work at any nesting depth.
            /// key:   "grandparent.parent.field"  (full logical path)
            /// value: "grandparent_phys.parent_phys.field_phys" (full physical path)
            const std::string logical_path = appendToLogicalPath(parent_logical_path, field.name);
            const std::string physical_path = parent_physical_path.empty()
                ? field.physical_name
                : parent_physical_path + "." + field.physical_name;
            result.physical_names_map.emplace(logical_path, physical_path);
        }
        names_and_types.emplace_back(field.name, type);
    }
    return names_and_types;
}

TableSchemaResult getTableSchemaFromSnapshot(
    ::SharedSnapshot * snapshot, ::SharedExternEngine * engine)
{
    SchemaVisitorData data(engine);
    SchemaVisitor::visitTableSchema(snapshot, data);
    SchemaVisitor::visitPartitionColumns(snapshot, data);
    auto result = data.getSchemaResult();
    return {
        std::move(result.names_and_types),
        std::move(result.physical_names_map),
        std::move(result.timestamp_ntz_paths),
        std::move(result.timestamp_columns)};
}

DB::NamesAndTypesList getReadSchemaFromSnapshot(::SharedScan * scan, ::SharedExternEngine * engine)
{
    SchemaVisitorData data(engine);
    SchemaVisitor::visitReadSchema(scan, data);
    return data.getSchemaResult().names_and_types;
}

WriteSchemaResult getWriteSchema(::SharedWriteContext * write_context, ::SharedExternEngine * engine)
{
    SchemaVisitorData data(engine);
    SchemaVisitor::visitWriteSchema(write_context, data);
    auto result = data.getSchemaResult();
    return {std::move(result.names_and_types), std::move(result.timestamp_ntz_paths)};
}

DB::Names getPartitionColumnsFromSnapshot(::SharedSnapshot * snapshot)
{
    /// Partition column extraction makes no engine-bound FFI calls, so no engine is needed.
    SchemaVisitorData data(nullptr);
    SchemaVisitor::visitPartitionColumns(snapshot, data);
    return data.getPartitionColumns();
}

DB::NamesAndTypesList convertToClickHouseSchema(::SharedSchema * schema, ::SharedExternEngine * engine)
{
    SchemaVisitorData data(engine);
    SchemaVisitor::visitSchema(schema, data);
    return data.getSchemaResult().names_and_types;
}

namespace
{

/// Visitor that walks a kernel `SharedSchema` and builds the Delta `StructType.fields` JSON, preserving the
/// exact Delta types. Unlike `SchemaVisitor`, it does not collapse `binary`->`String` or
/// `timestamp_ntz`->`DateTime64`, so a schema round-tripped through it stays byte-identical to the `_delta_log`.
struct DeltaJSONSchemaVisitor
{
    struct Node
    {
        enum class Kind { Primitive, Array, Map, Struct };
        std::string name;
        bool nullable = false;
        Kind kind = Kind::Primitive;
        /// Delta type string for a primitive (e.g. "binary", "timestamp_ntz", "decimal(10,2)").
        std::string primitive;
        /// Child field list id for array/map/struct.
        size_t child_list_id = 0;
    };

    std::unordered_map<size_t, std::vector<Node>> lists;
    /// List id 0 is reserved by the kernel FFI for "None", so allocate ids starting from 1.
    size_t counter = 1;
    std::exception_ptr exception;
    bool has_char_varchar = false;

    [[nodiscard]] const std::vector<Node> & listAt(size_t id) const
    {
        auto it = lists.find(id);
        if (it == lists.end())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Delta schema list with id {} does not exist", id);
        return it->second;
    }

    std::vector<Node> & listAt(size_t id)
    {
        auto it = lists.find(id);
        if (it == lists.end())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Delta schema list with id {} does not exist", id);
        return it->second;
    }

    [[nodiscard]] Poco::Dynamic::Var buildType(const Node & node) const
    {
        checkStackSize();
        switch (node.kind)
        {
            case Node::Kind::Primitive:
                return node.primitive;
            case Node::Kind::Array:
            {
                const auto & children = listAt(node.child_list_id);
                Poco::JSON::Object::Ptr obj = new Poco::JSON::Object;
                obj->set("type", "array");
                obj->set("elementType", buildType(children.at(0)));
                obj->set("containsNull", children.at(0).nullable);
                return obj;
            }
            case Node::Kind::Map:
            {
                const auto & children = listAt(node.child_list_id);
                Poco::JSON::Object::Ptr obj = new Poco::JSON::Object;
                obj->set("type", "map");
                obj->set("keyType", buildType(children.at(0)));
                obj->set("valueType", buildType(children.at(1)));
                obj->set("valueContainsNull", children.at(1).nullable);
                return obj;
            }
            case Node::Kind::Struct:
            {
                Poco::JSON::Object::Ptr obj = new Poco::JSON::Object;
                obj->set("type", "struct");
                obj->set("fields", buildFields(node.child_list_id));
                return obj;
            }
        }
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unhandled Delta schema node kind");
    }

    [[nodiscard]] Poco::JSON::Array::Ptr buildFields(size_t list_id) const
    {
        Poco::JSON::Array::Ptr fields = new Poco::JSON::Array;
        for (const auto & node : listAt(list_id))
        {
            Poco::JSON::Object::Ptr field = new Poco::JSON::Object;
            field->set("name", node.name);
            field->set("type", buildType(node));
            field->set("nullable", node.nullable);
            field->set("metadata", Poco::JSON::Object::Ptr(new Poco::JSON::Object));
            fields->add(field);
        }
        return fields;
    }
};

/// Run a visitor mutation, capturing any exception so it never unwinds through the Rust FFI frames.
template <typename Func>
void deltaVisitGuarded(void * data, Func && func)
{
    auto * v = static_cast<DeltaJSONSchemaVisitor *>(data);
    if (v->exception)
        return;
    try
    {
        func(*v);
    }
    catch (...)
    {
        v->exception = std::current_exception();
    }
}

uintptr_t deltaMakeFieldList(void * data, uintptr_t reserve)
{
    auto * v = static_cast<DeltaJSONSchemaVisitor *>(data);
    if (v->exception)
        return 0;
    try
    {
        size_t id = v->counter++;
        auto & list = v->lists[id];
        if (reserve > 0)
            list.reserve(reserve);
        return id;
    }
    catch (...)
    {
        v->exception = std::current_exception();
        return 0;
    }
}

/// True if the field metadata carries the Spark `__CHAR_VARCHAR_TYPE_STRING` annotation (a CHAR(n)/VARCHAR(n)
/// column stored physically as `string`).
bool fieldIsCharVarchar(const ::CMetadataMap * metadata)
{
    if (!metadata)
        return false;
    bool found = false;
    ::visit_metadata_map(
        metadata, &found,
        [](::NullableCvoid ctx, ::KernelStringSlice key, ::CMetadataValueKind, ::KernelStringSlice)
        {
            if (std::string_view(key.ptr, key.len) == "__CHAR_VARCHAR_TYPE_STRING")
                *static_cast<bool *>(ctx) = true;
        });
    return found;
}

void deltaPushPrimitive(void * data, uintptr_t sibling, ::KernelStringSlice name, bool nullable, std::string type)
{
    deltaVisitGuarded(data, [&](DeltaJSONSchemaVisitor & v)
    {
        DeltaJSONSchemaVisitor::Node node;
        node.name.assign(name.ptr, name.len);
        node.nullable = nullable;
        node.kind = DeltaJSONSchemaVisitor::Node::Kind::Primitive;
        node.primitive = std::move(type);
        v.listAt(sibling).push_back(std::move(node));
    });
}

void deltaPushComplex(void * data, uintptr_t sibling, ::KernelStringSlice name, bool nullable, uintptr_t child_list_id, DeltaJSONSchemaVisitor::Node::Kind kind)
{
    deltaVisitGuarded(data, [&](DeltaJSONSchemaVisitor & v)
    {
        DeltaJSONSchemaVisitor::Node node;
        node.name.assign(name.ptr, name.len);
        node.nullable = nullable;
        node.kind = kind;
        node.child_list_id = child_list_id;
        v.listAt(sibling).push_back(std::move(node));
    });
}

void deltaVisitBoolean(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "boolean"); }
void deltaVisitByte(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "byte"); }
void deltaVisitShort(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "short"); }
void deltaVisitInteger(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "integer"); }
void deltaVisitLong(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "long"); }
void deltaVisitFloat(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "float"); }
void deltaVisitDouble(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "double"); }
void deltaVisitString(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap * metadata)
{
    deltaVisitGuarded(d, [&](DeltaJSONSchemaVisitor & v)
    {
        if (fieldIsCharVarchar(metadata))
            v.has_char_varchar = true;
    });
    deltaPushPrimitive(d, s, n, nu, "string");
}
void deltaVisitBinary(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "binary"); }
void deltaVisitDate(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "date"); }
void deltaVisitTimestamp(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "timestamp"); }
void deltaVisitTimestampNtz(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *) { deltaPushPrimitive(d, s, n, nu, "timestamp_ntz"); }

void deltaVisitDecimal(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *, uint8_t precision, uint8_t scale)
{
    deltaPushPrimitive(d, s, n, nu, fmt::format("decimal({},{})", precision, scale));
}

void deltaVisitVariant(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *)
{
    deltaVisitGuarded(d, [&](DeltaJSONSchemaVisitor &)
    {
        throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Unsupported Variant data type: {}", std::string(n.ptr, n.len));
    });
}

void deltaVisitUnsupported(void * d, std::string_view type_name, ::KernelStringSlice n)
{
    deltaVisitGuarded(d, [&](DeltaJSONSchemaVisitor &)
    {
        throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Unsupported {} data type: {}", type_name, std::string(n.ptr, n.len));
    });
}

void deltaVisitIntervalYearMonth(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *) { deltaVisitUnsupported(d, "interval year to month", n); }
void deltaVisitIntervalDayTime(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *) { deltaVisitUnsupported(d, "interval day to second", n); }
void deltaVisitVoid(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *) { deltaVisitUnsupported(d, "void", n); }
void deltaVisitGeometry(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *, ::KernelStringSlice) { deltaVisitUnsupported(d, "geometry", n); }
void deltaVisitGeography(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *, ::KernelStringSlice, ::KernelStringSlice)
{
    deltaVisitUnsupported(d, "geography", n);
}
void deltaVisitUserDefined(void * d, uintptr_t, ::KernelStringSlice n, bool, const ::CMetadataMap *, uintptr_t, ::FfiNullableStringMap)
{
    deltaVisitUnsupported(d, "user-defined", n);
}

void deltaVisitStruct(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *, uintptr_t c) { deltaPushComplex(d, s, n, nu, c, DeltaJSONSchemaVisitor::Node::Kind::Struct); }
void deltaVisitArray(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *, uintptr_t c) { deltaPushComplex(d, s, n, nu, c, DeltaJSONSchemaVisitor::Node::Kind::Array); }
void deltaVisitMap(void * d, uintptr_t s, ::KernelStringSlice n, bool nu, const ::CMetadataMap *, uintptr_t c) { deltaPushComplex(d, s, n, nu, c, DeltaJSONSchemaVisitor::Node::Kind::Map); }

}

namespace
{

/// Returns the raw Delta `StructType.fields` JSON, and whether any column is CHAR/VARCHAR.
std::pair<Poco::JSON::Array::Ptr, bool> visitDeltaSchemaFields(::SharedSnapshot * snapshot)
{
    using KernelSharedSchema = KernelPointerWrapper<::SharedSchema, ::free_schema>;
    KernelSharedSchema schema(::logical_schema(snapshot));

    DeltaJSONSchemaVisitor visitor;
    ::EngineSchemaVisitor ffi_visitor{
        .data = &visitor,
        .make_field_list = &deltaMakeFieldList,
        .visit_struct = &deltaVisitStruct,
        .visit_array = &deltaVisitArray,
        .visit_map = &deltaVisitMap,
        .visit_decimal = &deltaVisitDecimal,
        .visit_string = &deltaVisitString,
        .visit_long = &deltaVisitLong,
        .visit_integer = &deltaVisitInteger,
        .visit_short = &deltaVisitShort,
        .visit_byte = &deltaVisitByte,
        .visit_float = &deltaVisitFloat,
        .visit_double = &deltaVisitDouble,
        .visit_boolean = &deltaVisitBoolean,
        .visit_binary = &deltaVisitBinary,
        .visit_date = &deltaVisitDate,
        .visit_timestamp = &deltaVisitTimestamp,
        .visit_timestamp_ntz = &deltaVisitTimestampNtz,
        .visit_interval_year_month = &deltaVisitIntervalYearMonth,
        .visit_interval_day_time = &deltaVisitIntervalDayTime,
        .visit_void = &deltaVisitVoid,
        .visit_variant = &deltaVisitVariant,
        .visit_geometry = &deltaVisitGeometry,
        .visit_geography = &deltaVisitGeography,
        .visit_user_defined = &deltaVisitUserDefined,
    };

    uintptr_t top_level_list_id = ::visit_schema(schema.get(), &ffi_visitor);
    if (visitor.exception)
        std::rethrow_exception(visitor.exception);

    return {visitor.buildFields(top_level_list_id), visitor.has_char_varchar};
}

}

Poco::JSON::Array::Ptr getDeltaSchemaFieldsFromSnapshot(::SharedSnapshot * snapshot)
{
    auto [fields, has_char_varchar] = visitDeltaSchemaFields(snapshot);

    /// CHAR(n)/VARCHAR(n) columns are stored as `string` with a field-metadata annotation the raw-schema
    /// helper drops, so the registered catalog schema would differ from the `_delta_log`. Reject onboarding
    /// such tables (mirrors the column-mapping rejection).
    if (has_char_varchar)
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "Registering a DeltaLake table with CHAR/VARCHAR columns into a catalog is not supported "
            "(the char/varchar annotation cannot be preserved in the catalog schema)");

    return fields;
}

DB::NameSet getUtcAdjustedTimestampColumns(::SharedSnapshot * snapshot, const DB::Names & columns)
{
    /// A CHAR/VARCHAR column only loses an annotation in this JSON, which no type name below depends on.
    auto fields = visitDeltaSchemaFields(snapshot).first;

    const DB::NameSet requested(columns.begin(), columns.end());
    DB::NameSet result;
    for (const auto & field : *fields)
    {
        const auto & object = field.extract<Poco::JSON::Object::Ptr>();
        /// A nested type is an object here, and no partition column has one.
        const auto type = object->get("type");
        if (!type.isString() || type.extract<std::string>() != "timestamp")
            continue;

        auto name = object->getValue<std::string>("name");
        if (requested.contains(name))
            result.insert(std::move(name));
    }
    return result;
}

/// CH -> kernel schema visitor for `::new_create_table_txn_builder`: registers each leaf via `::visit_field_*`, then the top-level struct.

namespace
{

/// Register one ClickHouse column as a Delta field; nested types recurse (array elements and map
/// keys/values are registered as anonymous fields with an empty name).
uintptr_t visitFieldFromClickHouseType(
    ::KernelSchemaVisitorState * state,
    const std::string & name,
    const DB::DataTypePtr & full_type)
{
    bool nullable = full_type->isNullable();
    DB::DataTypePtr type = nullable ? DB::removeNullable(full_type) : full_type;
    auto name_slice = KernelUtils::toDeltaString(name);

    auto unwrap = [&](auto result, const char * label)
    {
        return KernelUtils::unwrapResult(result, label);
    };

    /// Nested types recurse to register children; leaf types are classified (and rejected if not round-tripping) via `classifyDeltaPrimitive`.
    switch (type->getTypeId())
    {
        case DB::TypeIndex::Array:
        {
            const auto & array_type = assert_cast<const DB::DataTypeArray &>(*type);
            auto element_id = visitFieldFromClickHouseType(state, /* name */ "", array_type.getNestedType());
            return unwrap(
                ::visit_field_array(state, name_slice, element_id, nullable, /* metadata */ nullptr, &KernelUtils::allocateError),
                "visit_field_array");
        }
        case DB::TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DB::DataTypeMap &>(*type);
            auto key_id = visitFieldFromClickHouseType(state, /* name */ "", map_type.getKeyType());
            auto value_id = visitFieldFromClickHouseType(state, /* name */ "", map_type.getValueType());
            return unwrap(
                ::visit_field_map(state, name_slice, key_id, value_id, nullable, /* metadata */ nullptr, &KernelUtils::allocateError),
                "visit_field_map");
        }
        case DB::TypeIndex::Tuple:
        {
            const auto & tuple_type = assert_cast<const DB::DataTypeTuple &>(*type);
            const auto & element_types = tuple_type.getElements();
            const auto & element_names = tuple_type.getElementNames();
            std::vector<uintptr_t> child_ids;
            child_ids.reserve(element_types.size());
            for (size_t i = 0; i < element_types.size(); ++i)
                child_ids.push_back(visitFieldFromClickHouseType(state, element_names[i], element_types[i]));
            return unwrap(
                ::visit_field_struct(state, name_slice, child_ids.data(), child_ids.size(), nullable, /* metadata */ nullptr, &KernelUtils::allocateError),
                "visit_field_struct");
        }
        default:
            break;
    }

    switch (DB::classifyDeltaPrimitive(type))
    {
        case DB::DeltaPrimitiveType::Boolean:
            return unwrap(::visit_field_boolean(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_boolean");
        case DB::DeltaPrimitiveType::Byte:
            return unwrap(::visit_field_byte(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_byte");
        case DB::DeltaPrimitiveType::Short:
            return unwrap(::visit_field_short(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_short");
        case DB::DeltaPrimitiveType::Integer:
            return unwrap(::visit_field_integer(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_integer");
        case DB::DeltaPrimitiveType::Long:
            return unwrap(::visit_field_long(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_long");
        case DB::DeltaPrimitiveType::Float:
            return unwrap(::visit_field_float(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_float");
        case DB::DeltaPrimitiveType::Double:
            return unwrap(::visit_field_double(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_double");
        case DB::DeltaPrimitiveType::String:
            return unwrap(::visit_field_string(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_string");
        case DB::DeltaPrimitiveType::Date:
            return unwrap(::visit_field_date(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_date");
        case DB::DeltaPrimitiveType::Timestamp:
            return unwrap(::visit_field_timestamp(state, name_slice, nullable, /* metadata */ nullptr, &KernelUtils::allocateError), "visit_field_timestamp");
        case DB::DeltaPrimitiveType::Decimal:
            return unwrap(
                ::visit_field_decimal(
                    state, name_slice,
                    static_cast<uint8_t>(DB::getDecimalPrecision(*type)),
                    static_cast<uint8_t>(DB::getDecimalScale(*type)),
                    nullable,
                    /* metadata */ nullptr,
                    &KernelUtils::allocateError),
                "visit_field_decimal");
    }
    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unhandled DeltaPrimitiveType for `{}`", type->getName());
}

/// Stored in `EngineSchema::visitor` and called once by the kernel; the anonymous namespace gives it internal linkage.
uintptr_t visitClickHouseSchema(void * schema_void, ::KernelSchemaVisitorState * state)
{
    auto * ctx = static_cast<KernelCreateSchemaState *>(schema_void);
    try
    {
        std::vector<uintptr_t> field_ids;
        field_ids.reserve(ctx->schema_list->size());
        for (const auto & col : *ctx->schema_list)
            field_ids.push_back(visitFieldFromClickHouseType(state, col.name, col.type));

        /// Top-level struct has an empty name; the kernel ignores it for the root schema. Keep the backing
        /// string alive so the `KernelStringSlice` does not dangle (it points into the string's buffer).
        static const std::string empty_name;
        return KernelUtils::unwrapResult(
            ::visit_field_struct(
                state, KernelUtils::toDeltaString(empty_name), field_ids.data(), field_ids.size(),
                /* nullable */ false,
                /* metadata */ nullptr,
                &KernelUtils::allocateError),
            "visit_field_struct(top-level)");
    }
    catch (...)
    {
        /// A C++ exception must not unwind through the kernel's Rust frames; capture it and return a sentinel for the caller to rethrow.
        ctx->exception = std::current_exception();
        return 0;
    }
}

}

/// Recursively check that a ClickHouse type maps to a round-tripping Delta type, throwing otherwise.
static void validateClickHouseTypeForDeltaCreate(const DB::DataTypePtr & full_type)
{
    DB::DataTypePtr type = full_type->isNullable() ? DB::removeNullable(full_type) : full_type;
    switch (type->getTypeId())
    {
        case DB::TypeIndex::Array:
            validateClickHouseTypeForDeltaCreate(assert_cast<const DB::DataTypeArray &>(*type).getNestedType());
            return;
        case DB::TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DB::DataTypeMap &>(*type);
            validateClickHouseTypeForDeltaCreate(map_type.getKeyType());
            validateClickHouseTypeForDeltaCreate(map_type.getValueType());
            return;
        }
        case DB::TypeIndex::Tuple:
        {
            const auto & tuple_type = assert_cast<const DB::DataTypeTuple &>(*type);
            const auto & elements = tuple_type.getElements();
            if (elements.empty())
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "DeltaLake does not support an empty Tuple/struct type for CREATE TABLE");
            /// Delta `struct` fields are always named, so an unnamed Tuple would be persisted with
            /// synthesized names ("1", "2", ...) and read back as a named Tuple, changing its type. Reject it
            /// so the created type round-trips; declare a named Tuple instead.
            if (!tuple_type.hasExplicitNames())
                throw DB::Exception(
                    DB::ErrorCodes::NOT_IMPLEMENTED,
                    "DeltaLake does not support an unnamed Tuple/struct type for CREATE TABLE; declare a named Tuple");
            for (const auto & element : elements)
                validateClickHouseTypeForDeltaCreate(element);
            return;
        }
        default:
            /// Throws `NOT_IMPLEMENTED` for any leaf type that cannot round-trip through Delta metadata.
            DB::classifyDeltaPrimitive(type);
            return;
    }
}

void validateSchemaForDeltaCreate(const DB::NamesAndTypesList & schema)
{
    for (const auto & column : schema)
        validateClickHouseTypeForDeltaCreate(column.type);
}

::EngineSchema buildKernelEngineSchema(KernelCreateSchemaState & state)
{
    /// `schema` is an opaque `void *` the kernel never mutates; the visitor reads `state.schema_list` and stores any error in `state.exception`.
    return ::EngineSchema{
        /* schema */  &state,
        /* visitor */ &visitClickHouseSchema,
    };
}

}

#endif
