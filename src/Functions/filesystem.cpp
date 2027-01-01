#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/IDisk.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int UNKNOWN_DISK;
}
namespace
{

class FilesystemImpl final : public IFunction
{
public:
    using GetFunc = UInt64 (*)(const DiskPtr &);

    FilesystemImpl(ContextPtr context_, const char * name_, const char * size_column_, GetFunc get_func_)
        : access_check(context_)
        , default_disk(context_->getDisk("default"))
        , disk_map(context_->getDisksMap())
        , function_name(name_)
        , size_column(size_column_)
        , get_func(get_func_)
    {
    }

    static FunctionPtr create(ContextPtr context_, const char * name, const char * size_column, GetFunc get_func)
    {
        return std::make_shared<FilesystemImpl>(context_, name, size_column, get_func);
    }

    /// The function is `SELECT <size_column> FROM system.disks WHERE name = ...`, so it requires the grant that query
    /// needs. It reads the disks directly and cannot apply row policies on `system.disks`, so it is rejected if one applies.
    void checkAccessOnBuild() const override
    {
        access_check.check(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "disks", Strings{"name", size_column});
        access_check.checkNoRowPolicy(function_name, DatabaseCatalog::SYSTEM_DATABASE, "disks");
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// Throws on an unknown disk name, such as the empty string.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override
    {
        return false;
    }

    [[nodiscard]] String getName() const override { return function_name; }

    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isDeterministic() const override { return false; }

    /// Read per executing node, so two nodes can disagree.
    [[nodiscard]] bool isServerConstant() const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "([StringOrFixedString]) -> UInt64";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (arguments.empty())
        {
            return DataTypeUInt64().createColumnConst(input_rows_count, get_func(default_disk));
        }

        auto col = arguments[0].column;
        if (const ColumnString * col_str = checkAndGetColumn<ColumnString>(col.get()))
        {
            auto col_res = ColumnVector<UInt64>::create(col_str->size());
            auto & data = col_res->getData();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto disk_name = col_str->getDataAt(i);
                if (auto it = disk_map.find(disk_name); it != disk_map.end())
                    data[i] = get_func(it->second);
                else
                    throw Exception(ErrorCodes::UNKNOWN_DISK, "Unknown disk name {} while execute function {}", disk_name, getName());
            }
            return col_res;
        }
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", arguments[0].column->getName(), getName());
    }

private:
    FunctionAccessCheck access_check;
    DiskPtr default_disk;
    DisksMap disk_map;
    const char * function_name;
    const char * size_column;
    GetFunc get_func;
};

UInt64 filesystemAvailable(const DiskPtr & disk) { return disk->getAvailableSpace().value_or(std::numeric_limits<UInt64>::max()); }
UInt64 filesystemUnreserved(const DiskPtr & disk) { return disk->getUnreservedSpace().value_or(std::numeric_limits<UInt64>::max()); }
UInt64 filesystemCapacity(const DiskPtr & disk) { return disk->getTotalSpace().value_or(std::numeric_limits<UInt64>::max()); }

}

REGISTER_FUNCTION(Filesystem)
{
    FunctionDocumentation::Description description_filesystemAvailable = R"(
Returns the amount of free space in the filesystem hosting the database persistence.
The returned value is always smaller than the total free space ([`filesystemUnreserved`](/reference/functions/regular-functions/other-functions#filesystemUnreserved)) because some space is reserved for the operating system.

Since version 27.1, requires the `SELECT` privilege on the columns `name` and `free_space` of [`system.disks`](/reference/system-tables/disks).
Requires either no row policy on `system.disks` or one whose condition is the constant `1` (`true`), otherwise an `ACCESS_DENIED` error is returned.
    )";
    FunctionDocumentation::Syntax syntax_filesystemAvailable = "filesystemAvailable([disk_name])";
    FunctionDocumentation::Arguments arguments_filesystemAvailable = {
        {"disk_name", "Optional. The disk name to find the amount of free space for. If omitted, uses the default disk.", {"String", "FixedString"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_filesystemAvailable = {"Returns the amount of remaining space available in bytes.", {"UInt64"}};
    FunctionDocumentation::Examples examples_filesystemAvailable = {
    {
        "Usage example",
        R"(
SELECT formatReadableSize(filesystemAvailable()) AS "Available space";
        )",
        R"(
┌─Available space─┐
│ 30.75 GiB       │
└─────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_filesystemAvailable = {20, 1};
    FunctionDocumentation::Category category_filesystemAvailable = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_filesystemAvailable = {description_filesystemAvailable, syntax_filesystemAvailable, arguments_filesystemAvailable, {}, returned_value_filesystemAvailable, examples_filesystemAvailable, introduced_in_filesystemAvailable, category_filesystemAvailable};

    factory.registerFunction("filesystemAvailable", [](ContextPtr ctx){ return FilesystemImpl::create(ctx, "filesystemAvailable", "free_space", filesystemAvailable); }, documentation_filesystemAvailable);

    FunctionDocumentation::Description description_filesystemCapacity = R"(
Returns the capacity of the filesystem in bytes.
Needs the [path](/reference/settings/server-settings/settings/other#path) to the data directory to be configured.

Since version 27.1, requires the `SELECT` privilege on the columns `name` and `total_space` of [`system.disks`](/reference/system-tables/disks).
Requires either no row policy on `system.disks` or one whose condition is the constant `1` (`true`), otherwise an `ACCESS_DENIED` error is returned.
)";
    FunctionDocumentation::Syntax syntax_filesystemCapacity = "filesystemCapacity([disk_name])";
    FunctionDocumentation::Arguments arguments_filesystemCapacity = {
        {"disk_name", "Optional. The disk name to get the capacity for. If omitted, uses the default disk.", {"String", "FixedString"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_filesystemCapacity = {"Returns the capacity of the filesystem in bytes.", {"UInt64"}};
    FunctionDocumentation::Examples examples_filesystemCapacity = {
    {
        "Usage example",
        R"(
SELECT formatReadableSize(filesystemCapacity()) AS "Capacity";
        )",
        R"(
┌─Capacity──┐
│ 39.32 GiB │
└───────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_filesystemCapacity = {20, 1};
    FunctionDocumentation::Category category_filesystemCapacity = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_filesystemCapacity = {description_filesystemCapacity, syntax_filesystemCapacity, arguments_filesystemCapacity, {}, returned_value_filesystemCapacity, examples_filesystemCapacity, introduced_in_filesystemCapacity, category_filesystemCapacity};

    factory.registerFunction("filesystemCapacity", [](ContextPtr ctx){ return FilesystemImpl::create(ctx, "filesystemCapacity", "total_space", filesystemCapacity); }, documentation_filesystemCapacity);

    FunctionDocumentation::Description description_filesystemUnreserved = R"(
Returns the total amount of free space on the filesystem hosting the database persistence (previously `filesystemFree`).
See also [`filesystemAvailable`](#filesystemAvailable).

Since version 27.1, requires the `SELECT` privilege on the columns `name` and `unreserved_space` of [`system.disks`](/reference/system-tables/disks).
Requires either no row policy on `system.disks` or one whose condition is the constant `1` (`true`), otherwise an `ACCESS_DENIED` error is returned.
)";
    FunctionDocumentation::Syntax syntax_filesystemUnreserved = "filesystemUnreserved([disk_name])";
    FunctionDocumentation::Arguments arguments_filesystemUnreserved = {
        {"disk_name", "Optional. The disk name for which to find the total amount of free space. If omitted, uses the default disk.", {"String", "FixedString"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_filesystemUnreserved = {"Returns the amount of free space in bytes.", {"UInt64"}};
    FunctionDocumentation::Examples examples_filesystemUnreserved = {
    {
        "Usage example",
        R"(
SELECT formatReadableSize(filesystemUnreserved()) AS "Free space";
        )",
        R"(
┌─Free space─┐
│ 32.39 GiB  │
└────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_filesystemUnreserved = {22, 12};
    FunctionDocumentation::Category category_filesystemUnreserved = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation_filesystemUnreserved = {description_filesystemUnreserved, syntax_filesystemUnreserved, arguments_filesystemUnreserved, {}, returned_value_filesystemUnreserved, examples_filesystemUnreserved, introduced_in_filesystemUnreserved, category_filesystemUnreserved};

    factory.registerFunction("filesystemUnreserved", [](ContextPtr ctx){ return FilesystemImpl::create(ctx, "filesystemUnreserved", "unreserved_space", filesystemUnreserved); }, documentation_filesystemUnreserved);
}

}
