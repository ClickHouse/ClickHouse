#pragma once

#include <mysqlxx/Types.h>
#include <mysqlxx/Value.h>
#include <mysqlxx/ResultBase.h>
#include <mysqlxx/Exception.h>


namespace mysqlxx
{

class ResultBase;


/** Result row.
  * It references ResultBase and does not own any data itself.
  * This means that if the result object or connection is destroyed,
  *  or the next query is executed, then Row becomes invalid.
  * When using UseQueryResult, only one result row is stored in memory,
  *  this means that after reading the next row, the previous one becomes invalid.
  */
class Row
{
public:
    /** For delayed initialization capability. */
    Row() = default;

    /** To create a Row, use the corresponding methods of UseQueryResult.
      * `row_` are the pointers to the values (null for NULL) and `lengths_` are their lengths.
      */
    Row(const char * const * row_, ResultBase * res_, const size_t * lengths_)
        : row(row_), res(res_), lengths(lengths_)
    {
    }

    /** Get value by index. */
    Value operator[] (size_t n) const
    {
        if (unlikely(n >= res->getNumFields()))
            throw Exception("Index of column is out of range.");
        return Value(row[n], lengths[n], res);
    }

    /** Get value by column name. Less efficient. */
    Value operator[] (const char * name) const
    {
        return operator[](std::string(name));
    }

    Value operator[] (const std::string & name) const;

    /** Get value by index. */
    [[nodiscard]] Value at(size_t n) const
    {
        return operator[](n);
    }

    /** Number of columns. */
    [[nodiscard]] size_t size() const { return res->getNumFields(); }

    /** Is it empty? Such an object is used to indicate the end of the result
      * when using UseQueryResult. Or it means that the object is not initialized.
      * You can use bool conversion instead.
      */
    [[nodiscard]] bool empty() const { return row == nullptr; }

    explicit operator bool() const { return row != nullptr; }

    [[nodiscard]] FieldType getFieldType(size_t i) const;

private:
    const char * const * row = nullptr;
    ResultBase * res = nullptr;
    const size_t * lengths = nullptr;
};

}
