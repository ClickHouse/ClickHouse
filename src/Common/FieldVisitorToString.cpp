#include <Common/FieldVisitorToString.h>
#include <Common/checkStackSize.h>
#include <Common/FieldVisitorToJSONElement.h>

#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PRINT_FLOAT_OR_DOUBLE_NUMBER;
}


template <typename T>
static inline String formatQuoted(const T & x)
{
    WriteBufferFromOwnString wb;

    if constexpr (is_decimal_field<T>)
    {
        writeChar('\'', wb);
        writeText(x.getValue(), x.getScale(), wb, {});
        writeChar('\'', wb);
    }
    else if constexpr (is_big_int_v<T>)
    {
        writeChar('\'', wb);
        writeText(x, wb);
        writeChar('\'', wb);
    }
    else
    {
        /// While `writeQuoted` sounds like it will always write the value in quotes,
        /// in fact it means: write according to the rules of the quoted format, like VALUES,
        /// where strings, dates, date-times, UUID are in quotes, and numbers are not.

        /// That's why we take extra care to put Decimal and big integers inside quotes
        /// when formatting literals in SQL language,
        /// because it is different from the quoted formats like VALUES.

        /// In fact, there are no Decimal and big integer literals in SQL,
        /// but they can appear if we format the query from a modified AST.

        /// We can fix this idiosyncrasy later.

        writeQuoted(x, wb);
    }
    return wb.str();
}

template <typename T>
static inline String formatQuoted(const Decimal<T> & x, UInt32 scale)
{
    WriteBufferFromOwnString wb;

    writeChar('\'', wb);
    writeText(x, scale, wb, {});
    writeChar('\'', wb);

    return wb.str();
}

/** In contrast to writeFloatText (and writeQuoted),
  *  even if number looks like integer after formatting, prints decimal point nevertheless (for example, Float64(1) is printed as 1.).
  * - because resulting text must be able to be parsed back as Float64 by query parser (otherwise it will be parsed as integer).
  *
  * Trailing zeros after decimal point are omitted.
  *
  * NOTE: Roundtrip may lead to loss of precision.
  */
static String formatFloat(const Float64 x)
{
    DoubleConverter<true>::BufferType buffer;
    double_conversion::StringBuilder builder{buffer, sizeof(buffer)};

    const auto result = DoubleConverter<true>::instance().ToShortest(x, &builder);

    if (!result)
        throw Exception(ErrorCodes::CANNOT_PRINT_FLOAT_OR_DOUBLE_NUMBER, "Cannot print float or double number");

    return { buffer, buffer + builder.position() };
}

String FieldVisitorToString::operator() (const Null & x) const { return x.isNegativeInfinity() ? "-Inf" : (x.isPositiveInfinity() ? "+Inf" : "NULL"); }
String FieldVisitorToString::operator() (const UInt64 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const Int64 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const Float64 & x) const { return formatFloat(x); }
String FieldVisitorToString::operator() (const String & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const DecimalField<Decimal32> & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const DecimalField<Decimal64> & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const DecimalField<Decimal128> & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const DecimalField<Decimal256> & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const DecimalField<Decimal512> & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const Decimal32 & x, UInt32 scale) const { return formatQuoted(x, scale); }
String FieldVisitorToString::operator() (const Decimal64 & x, UInt32 scale) const { return formatQuoted(x, scale); }
String FieldVisitorToString::operator() (const Decimal128 & x, UInt32 scale) const { return formatQuoted(x, scale); }
String FieldVisitorToString::operator() (const Decimal256 & x, UInt32 scale) const { return formatQuoted(x, scale); }
String FieldVisitorToString::operator() (const Decimal512 & x, UInt32 scale) const { return formatQuoted(x, scale); }
String FieldVisitorToString::operator() (const Int128 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const UInt128 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const UInt256 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const UInt512 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const Int256 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const Int512 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const UUID & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const IPv4 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const IPv6 & x) const { return formatQuoted(x); }
String FieldVisitorToString::operator() (const AggregateFunctionStateData & x) const { return formatQuoted(x.data); }
String FieldVisitorToString::operator() (const bool & x) const { return x ? "true" : "false"; }
String FieldVisitorToString::operator() (const CustomType & x) const { return x.toString(); }
String FieldVisitorToString::operator() (const NumberLiteral & x) const { return x.value; }

/// Writes the same text as `applyVisitor(visitor, element)`.
static void writeElement(const Field & element, WriteBuffer & wb, const FieldVisitorToString & visitor)
{
    switch (element.getType())
    {
        case Field::Types::UInt64:
            writeQuoted(element.safeGet<UInt64>(), wb);
            return;
        case Field::Types::Int64:
            writeQuoted(element.safeGet<Int64>(), wb);
            return;
        case Field::Types::String:
            writeQuoted(element.safeGet<String>(), wb);
            return;
        default:
            wb << applyVisitor(visitor, element);
            return;
    }
}

String FieldVisitorToString::operator() (const Array & x) const
{
    checkStackSize();
    WriteBufferFromOwnString wb;

    wb << '[';
    for (Array::const_iterator it = x.begin(); it != x.end(); ++it)
    {
        if (it != x.begin())
            wb.write(", ", 2);
        writeElement(*it, wb, *this);
    }
    wb << ']';

    return wb.str();
}

String FieldVisitorToString::operator() (const Tuple & x) const
{
    checkStackSize();
    WriteBufferFromOwnString wb;

    // For single-element tuples we must use the explicit tuple() function,
    // or they will be parsed back as plain literals.
    if (x.size() > 1)
    {
        wb << '(';
    }
    else
    {
        wb << "tuple(";
    }

    for (auto it = x.begin(); it != x.end(); ++it)
    {
        if (it != x.begin())
            wb << ", ";
        writeElement(*it, wb, *this);
    }
    wb << ')';

    return wb.str();
}

String FieldVisitorToString::operator() (const Map & x) const
{
    checkStackSize();
    WriteBufferFromOwnString wb;

    wb << '[';
    for (auto it = x.begin(); it != x.end(); ++it)
    {
        if (it != x.begin())
            wb << ", ";
        writeElement(*it, wb, *this);
    }
    wb << ']';

    return wb.str();
}

String FieldVisitorToString::operator() (const Object & x) const
{
    checkStackSize();
    /// We don't support Object literals in a form of {"a" : ...}.
    /// So we write Object as a String containing valid JSON.
    return formatQuoted(convertObjectToString(x));
}

String FieldVisitorToString::operator() (const ObjectWithSource & x) const
{
    /// Like an Object, a String containing valid JSON: the text.
    return formatQuoted(x.getSource());
}

String convertObjectToString(const Object & object)
{
    WriteBufferFromOwnString wb;

    wb << '{';
    for (auto it = object.begin(); it != object.end(); ++it)
    {
        if (it != object.begin())
            wb << ", ";

        writeDoubleQuoted(it->first, wb);
        wb << ": " << applyVisitor(FieldVisitorToJSONElement(), it->second);
    }
    wb << '}';

    return wb.str();
}

}
