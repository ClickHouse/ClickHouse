#include <mysqlxx/Row.h>


namespace mysqlxx
{

Value Row::operator[] (const std::string & name) const
{
    const auto & fields = res->getFields();

    for (size_t i = 0; i < fields.size(); ++i)
        if (fields[i].name == name)
            return operator[](i);

    throw Exception(std::string("Unknown column ") + name);
}

FieldType Row::getFieldType(size_t i) const
{
    if (i >= res->getNumFields())
        throw Exception(std::string("Array Index Overflow"));
    return res->getFields()[i].type;
}

}
