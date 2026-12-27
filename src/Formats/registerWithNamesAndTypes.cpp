#include <Formats/FlattenTupleForCSVHeader.h>
#include <Formats/FormatFactory.h>
#include <Formats/registerWithNamesAndTypes.h>

#include <Core/Block.h>
#include <Core/NamesAndTypes.h>
#include <Common/isValidUTF8.h>

namespace DB
{

bool headerNamesMayProduceRawBytes(const Block & header, bool with_names, bool with_types)
{
    auto is_not_valid_utf8 = [](const std::string & s)
    {
        return !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(s.data()), s.size());
    };

    if (with_names)
        for (const auto & name : header.getNames())
            if (is_not_valid_utf8(name))
                return true;

    if (with_types)
        for (const auto & type_name : header.getDataTypeNames())
            if (is_not_valid_utf8(type_name))
                return true;

    return false;
}

void registerWithNamesAndTypes(const std::string & base_format_name, RegisterWithNamesAndTypesFunc register_func)
{
    register_func(base_format_name, false, false);
    register_func(base_format_name + "WithNames", true, false);
    register_func(base_format_name + "WithNamesAndTypes", true, true);
}

void markFormatWithNamesAndTypesSupportsSamplingColumns(
    const std::string & base_format_name, FormatFactory & factory, HeaderFlattensTuplesChecker header_flattens_tuples_)
{
    auto checker = [header_flattens_tuples = std::move(header_flattens_tuples_)](
        const FormatSettings & settings, const NamesAndTypesList * columns_in_file)
    {
        if (!settings.with_names_use_header)
            return false;
        if (!columns_in_file || !header_flattens_tuples || !header_flattens_tuples(settings))
            return true;
        const bool ignore_case = settings.input_format_column_matching_case_sensitivity
            != FormatSettings::InputFormatColumnMatchingCaseSensitivity::MATCH_CASE;
        return !csvHeaderTupleNamesCollide(*columns_in_file, ignore_case);
    };
    factory.registerSubsetOfColumnsSupportChecker(base_format_name + "WithNames", checker);
    factory.registerSubsetOfColumnsSupportChecker(base_format_name + "WithNamesAndTypes", checker);
}

}
