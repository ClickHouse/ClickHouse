#include <Storages/System/StorageSystemUserDefinedFunctions.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnArray.h>
#include <Interpreters/Context.h>
#include <Common/ExternalLoaderStatus.h>
#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>
#include <Functions/UserDefined/UserDefinedExecutableFunction.h>
#include <Processors/Sources/ShellCommandSource.h>
#include <Common/Exception.h>


namespace DB
{

StorageSystemUserDefinedFunctions::StorageSystemUserDefinedFunctions(
    const StorageID & storage_id_, ColumnsDescription columns_description_)
    : IStorageSystemOneBlock(storage_id_, std::move(columns_description_))
{
}

ColumnsDescription StorageSystemUserDefinedFunctions::getColumnsDescription()
{
    return ColumnsDescription
    {
        // ===== System/Non-Config Fields (External Loader metadata) =====
        {"name", make_intrusive<DataTypeString>(),
            "UDF name."},
        {"load_status", make_intrusive<DataTypeEnum8>(
            DataTypeEnum8::Values{
                {"Success", 0},
                {"Failed", 1}
            }),
            "Loading status. Possible values: "
            "Success — UDF loaded and ready to use, "
            "Failed — UDF failed to load (see field 'loading_error_message' for details)."},
        {"loading_error_message", make_intrusive<DataTypeString>(),
            "Detailed error message when loading failed. Empty if loaded successfully."},
        {"last_successful_update_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
            "Timestamp of the last successful update. NULL if never succeeded."},
        {"loading_duration_ms", make_intrusive<DataTypeUInt64>(),
            "Time spent loading the UDF, in milliseconds."},

        // ===== UDF Configuration Fields (from XML config) =====
        {"type", make_intrusive<DataTypeEnum8>(
            DataTypeEnum8::Values{
                {"executable", 0},
                {"executable_pool", 1}
            }),
            "UDF type: 'executable' (single process) or 'executable_pool' (process pool)."},
        {"command", make_intrusive<DataTypeString>(),
            "Script or command to execute for this UDF."},
        {"format", make_intrusive<DataTypeString>(),
            "Data format for I/O (e.g., 'TabSeparated', 'JSONEachRow')."},
        {"return_type", make_intrusive<DataTypeString>(),
            "Function return type (e.g., 'String', 'UInt64')."},
        {"return_name", make_intrusive<DataTypeString>(),
            "Optional return value identifier. Empty if not configured."},
        {"argument_types", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Array of argument types (e.g., ['String', 'UInt64'])."},
        {"argument_names", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "Array of argument names. Empty strings for unnamed arguments."},
        {"max_command_execution_time", make_intrusive<DataTypeUInt64>(),
            "Maximum seconds to process a data block. Only for 'executable_pool' type."},
        {"command_termination_timeout", make_intrusive<DataTypeUInt64>(),
            "Seconds before sending SIGTERM to command process."},
        {"command_read_timeout", make_intrusive<DataTypeUInt64>(),
            "Milliseconds for reading from command stdout."},
        {"command_write_timeout", make_intrusive<DataTypeUInt64>(),
            "Milliseconds for writing to command stdin."},
        {"pool_size", make_intrusive<DataTypeUInt64>(),
            "Number of command process instances. Only for 'executable_pool' type."},
        {"send_chunk_header", make_intrusive<DataTypeUInt8>(),
            "Whether to send row count before each data chunk (boolean)."},
        {"execute_direct", make_intrusive<DataTypeUInt8>(),
            "Whether to execute command directly (1) or via /bin/bash (0)."},
        {"lifetime", make_intrusive<DataTypeUInt64>(),
            "Reload interval in seconds. 0 means reload is disabled."},
        {"deterministic", make_intrusive<DataTypeUInt8>(),
            "Whether function returns the same result for the same arguments (boolean)."},
        {"use_shared_memory", makeNullable(make_intrusive<DataTypeUInt8>()),
            "Whether the data is exchanged with the command through a shared-memory file instead of "
            "the `stdin`/`stdout` pipes (boolean). Linux only: a function that asks for it fails to load "
            "on other platforms. "
            "`NULL` when no successfully loaded configuration is available."},
        {"shared_memory_size", makeNullable(make_intrusive<DataTypeUInt64>()),
            "Initial size in bytes of the shared-memory region. 0 when `use_shared_memory` is disabled. "
            "`NULL` when no successfully loaded configuration is available."},
        {"shared_memory_max_size", makeNullable(make_intrusive<DataTypeUInt64>()),
            "Size in bytes the shared-memory region may grow to on demand. Equal to `shared_memory_size` "
            "when the region may not grow; 0 when `use_shared_memory` is disabled. "
            "`NULL` when no successfully loaded configuration is available."}
    };
}

void StorageSystemUserDefinedFunctions::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto & external_executable_functions_loader = context->getExternalUserDefinedExecutableFunctionsLoader();

    for (const auto & load_result : external_executable_functions_loader.getLoadResults())
    {
        size_t i = 0;

        // ===== System/Non-Config Fields =====
        res_columns[i]->insert(load_result.name);
        ++i;

        // Map ExternalLoaderStatus to simplified Success/Failed enum
        // Success (0): LOADED, LOADED_AND_RELOADING
        // Failed (1): All other states (NOT_LOADED, FAILED, LOADING, FAILED_AND_RELOADING, NOT_EXIST)
        Int8 simplified_status = (load_result.status == ExternalLoaderStatus::LOADED ||
                                  load_result.status == ExternalLoaderStatus::LOADED_AND_RELOADING) ? 0 : 1;
        res_columns[i]->insert(simplified_status);
        ++i;

        if (load_result.exception)
        {
            res_columns[i]->insert(getExceptionMessage(load_result.exception, false));
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
        }

        // last_successful_update_time - NULL if never succeeded
        if (simplified_status == 0)  // Success
        {
            res_columns[i]->insert(static_cast<UInt64>(
                std::chrono::system_clock::to_time_t(load_result.last_successful_update_time)));
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();  // NULL
            ++i;
        }

        // loading_duration_ms - convert to milliseconds
        res_columns[i]->insert(
            std::chrono::duration_cast<std::chrono::milliseconds>(load_result.loading_duration).count());
        ++i;

        // ===== UDF Configuration Fields =====
        const auto udf_ptr = std::dynamic_pointer_cast<const UserDefinedExecutableFunction>(load_result.object);

        if (udf_ptr)
        {
            const auto & config = udf_ptr->getConfiguration();
            const auto coordinator = udf_ptr->getCoordinator();
            const auto & exec_config = coordinator->getConfiguration();

            // Type enum: 0 = executable, 1 = executable_pool
            res_columns[i]->insert(exec_config.is_executable_pool ? Int8(1) : Int8(0));
            ++i;

            // Reconstruct full command with arguments for user visibility
            String full_command = config.command;
            if (!config.command_arguments.empty())
            {
                for (const auto & arg : config.command_arguments)
                    full_command += " " + arg;
            }
            res_columns[i]->insert(full_command);
            ++i;

            res_columns[i]->insert(exec_config.format);
            ++i;
            res_columns[i]->insert(config.result_type->getName());
            ++i;
            res_columns[i]->insert(config.result_name);
            ++i;

            Array argument_types_array;
            for (const auto & arg : config.arguments)
                argument_types_array.push_back(arg.type->getName());
            res_columns[i]->insert(argument_types_array);
            ++i;

            Array argument_names_array;
            for (const auto & arg : config.arguments)
                argument_names_array.push_back(arg.name);
            res_columns[i]->insert(argument_names_array);
            ++i;

            res_columns[i]->insert(exec_config.max_command_execution_time_seconds);
            ++i;
            res_columns[i]->insert(exec_config.command_termination_timeout_seconds);
            ++i;
            res_columns[i]->insert(exec_config.command_read_timeout_milliseconds);
            ++i;
            res_columns[i]->insert(exec_config.command_write_timeout_milliseconds);
            ++i;
            res_columns[i]->insert(exec_config.pool_size);
            ++i;
            res_columns[i]->insert(exec_config.send_chunk_header ? 1 : 0);
            ++i;
            res_columns[i]->insert(exec_config.execute_direct ? 1 : 0);
            ++i;

            // Lifetime has min/max range for jitter, we use max_sec as representative value
            const auto & lifetime = udf_ptr->getLifetime();
            res_columns[i]->insert(lifetime.max_sec);
            ++i;

            res_columns[i]->insert(config.is_deterministic ? 1 : 0);
            ++i;

            /// The loader resolves a zero maximum to the initial size for a fixed-size region.
            res_columns[i]->insert(exec_config.use_shared_memory ? 1 : 0);
            ++i;
            res_columns[i]->insert(exec_config.shared_memory_size);
            ++i;
            res_columns[i]->insert(exec_config.shared_memory_max_size);
            ++i;
        }
        else
        {
            /// No loaded configuration. The columns that predate the shared-memory transport keep
            /// their types and get their defaults, as they always have - `load_status` says that
            /// the figures mean nothing. The columns added with the transport are `Nullable` and
            /// get `NULL`, so that an unknown transport does not look like a configured zero.
            while (i < res_columns.size())
            {
                res_columns[i]->insertDefault();
                ++i;
            }
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemUserDefinedFunctions) }
