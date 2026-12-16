#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeString.h>
#include <Storages/System/StorageSystemLicenses.h>


/// Four zero-terminated strings per library: name, license type, license path and license text.
extern const char library_licenses[];
extern const size_t library_licenses_size;

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

ColumnsDescription StorageSystemLicenses::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"library_name", make_intrusive<DataTypeString>(), "Name of the library."},
        {"license_type", make_intrusive<DataTypeString>(), "License type — e.g. Apache, MIT."},
        {"license_path", make_intrusive<DataTypeString>(), "Path to the file with the license text."},
        {"license_text", make_intrusive<DataTypeString>(), "License text."},
    };
}

void StorageSystemLicenses::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const char * it = library_licenses;
    const char * end = library_licenses + library_licenses_size;
    while (it < end)
    {
        for (auto & column : res_columns)
        {
            if (it >= end)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The list of licenses has an incomplete entry");
            std::string_view string(it);
            column->insert(String(string));
            it += string.size() + 1;
        }
    }
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemLicenses) }
