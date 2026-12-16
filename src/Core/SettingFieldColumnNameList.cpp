#include <Core/SettingFieldColumnNameList.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Parsers/parseIdentifierOrStringLiteral.h>


namespace DB
{

SettingFieldColumnNameList::SettingFieldColumnNameList(std::string_view str)
{
    validate(str);
    value = str;
}

SettingFieldColumnNameList::SettingFieldColumnNameList(String && str)
{
    validate(str);
    value = std::move(str);
}

SettingFieldColumnNameList & SettingFieldColumnNameList::operator=(std::string_view str)
{
    validate(str);
    value = str;
    changed = true;
    return *this;
}

SettingFieldColumnNameList & SettingFieldColumnNameList::operator=(String && str)
{
    validate(str);
    value = std::move(str);
    changed = true;
    return *this;
}

void SettingFieldColumnNameList::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(value, out);
}

void SettingFieldColumnNameList::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    *this = std::move(str);
}

void SettingFieldColumnNameList::validate(std::string_view str)
{
    /// The names themselves are not needed here: the code that uses the list parses it again where it needs them.
    /// Keeping only the string means that copying the settings, which happens for every query, copies nothing more.
    (void)parseColumnNameList(str);
}

}
