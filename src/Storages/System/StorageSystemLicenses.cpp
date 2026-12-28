#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeString.h>
#include <Storages/System/StorageSystemLicenses.h>

#include <string_view>
#include <vector>


/// Three zero-terminated strings per library: name, license type and license path.
extern const char library_licenses[];
extern const size_t library_licenses_size;
/// Every distinct license text once, zero-terminated; the license of library `i` is text `library_license_text_indices[i]`.
extern const char library_license_texts[];
extern const size_t library_license_texts_size;
extern const unsigned library_license_text_indices[];
extern const size_t library_licenses_count;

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
    auto read_strings = [](const char * data, size_t size)
    {
        std::vector<std::string_view> strings;
        for (const char * it = data; it < data + size; it += strings.back().size() + 1)
            strings.emplace_back(it);
        return strings;
    };

    const auto texts = read_strings(library_license_texts, library_license_texts_size);
    const auto strings = read_strings(library_licenses, library_licenses_size);
    if (strings.size() != library_licenses_count * 3)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The list of licenses has {} strings for {} libraries", strings.size(), library_licenses_count);

    for (size_t i = 0; i < library_licenses_count; ++i)
    {
        const unsigned text = library_license_text_indices[i];
        if (text >= texts.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The license of library {} refers to text {} of {}", i, text, texts.size());
        res_columns[0]->insert(String(strings[i * 3]));
        res_columns[1]->insert(String(strings[i * 3 + 1]));
        res_columns[2]->insert(String(strings[i * 3 + 2]));
        res_columns[3]->insert(String(texts[text]));
    }
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemLicenses) }
