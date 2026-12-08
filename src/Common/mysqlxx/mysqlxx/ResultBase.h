#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <mysqlxx/Types.h>
#include <string>

namespace mysqlxx
{

class Connection;
class Query;


/** Base class for UseQueryResult.
  * Contains the common part of the implementation,
  * References Connection. If Connection is destroyed, then ResultBase and any result cannot be used.
  * The object can only be used for the result of one query!
  * (Attempting to assign the result of the next query to the object is UB.)
  */
class ResultBase
{
public:
    ResultBase(Connection * conn_, const Query * query_);

    ResultBase(const ResultBase &) = delete;
    ResultBase & operator=(const ResultBase &) = delete;
    ResultBase(ResultBase && other) noexcept;
    ResultBase & operator=(ResultBase &&) = delete;

    Connection * getConnection() { return conn; }
    [[nodiscard]] const DB::VectorWithMemoryTracking<Field> & getFields() const { return fields; }
    [[nodiscard]] unsigned getNumFields() const { return static_cast<unsigned>(fields.size()); }
    [[nodiscard]] const Query * getQuery() const { return query; }

    [[nodiscard]] const Field & getField(size_t n) const;
    [[nodiscard]] std::string getFieldName(size_t n) const;

    /// Skips the rows which were not read: the connection cannot run the next query before that.
    virtual ~ResultBase();

protected:
    /// Null after the result was moved from.
    Connection * conn;
    const Query * query;
    DB::VectorWithMemoryTracking<Field> fields;
};

}
