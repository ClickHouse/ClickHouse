#include <Parsers/formatSettingValue.h>

#include <Core/Defines.h>
#include <Core/Field.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/ParserSetQuery.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SettingsChanges.h>


namespace DB
{

namespace
{

class FieldVisitorToSetting : public StaticVisitor<String>
{
public:
    template <class T>
    String operator() (const T & x) const
    {
        FieldVisitorToString visitor;
        return visitor(x);
    }

    String operator() (const Map & x) const
    {
        WriteBufferFromOwnString wb;

        wb << '{';

        auto it = x.begin();
        while (it != x.end())
        {
            if (it != x.begin())
                wb << ", ";
            wb << applyVisitor(*this, *it);
            ++it;
        }
        wb << '}';

        return wb.str();
    }

    String operator() (const Tuple & x) const
    {
        WriteBufferFromOwnString wb;

        for (auto it = x.begin(); it != x.end(); ++it)
        {
            if (it != x.begin())
                wb << ":";
            wb << applyVisitor(*this, *it);
        }

        return wb.str();
    }
};

}

String formatSettingValue(const Field & value)
{
    return applyVisitor(FieldVisitorToSetting(), value);
}

bool isSettingValueParseable(const Field & value)
{
    const String text = "x = " + formatSettingValue(value);
    Tokens tokens(text.data(), text.data() + text.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;
    SettingChange change;
    return ParserSetQuery::parseNameValuePair(change, pos, expected) && pos->isEnd();
}

String convertSettingValueToString(const Field & value)
{
    if (value.getType() == Field::Types::Map)
        return formatSettingValue(value);
    return convertFieldToString(value);
}

}
