#include <Parsers/formatSettingValue.h>

#include <Core/Field.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Common/FieldVisitorToString.h>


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
    switch (value.getType())
    {
        case Field::Types::Null:
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::Float64:
        case Field::Types::Bool:
        case Field::Types::String:
        case Field::Types::CustomType:
            return true;
        case Field::Types::Map:
        {
            for (const auto & element : value.safeGet<Map>())
            {
                if (element.getType() != Field::Types::Tuple)
                    return false;

                const auto & key_and_value = element.safeGet<Tuple>();
                if (key_and_value.size() != 2
                    || key_and_value[0].getType() != Field::Types::String
                    || key_and_value[1].getType() != Field::Types::String)
                    return false;
            }
            return true;
        }
        default:
            return false;
    }
}

String convertSettingValueToString(const Field & value)
{
    if (value.getType() == Field::Types::Map)
        return formatSettingValue(value);
    return convertFieldToString(value);
}

}
