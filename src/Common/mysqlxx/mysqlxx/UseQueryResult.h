#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <mysqlxx/ResultBase.h>
#include <mysqlxx/Row.h>


namespace mysqlxx
{

class Connection;


/** Query execution result designed for reading rows one by one.
  * Only one current row is stored in memory.
  * When reading the next row, the previous one becomes invalid.
  * The rows which were not read are skipped when the object is destroyed,
  *  and the connection cannot run another query before that.
  * The object contains a reference to Connection.
  * If Connection is destroyed, the object becomes invalid and all result rows too.
  * The object can only be used for the result of one query!
  * (Attempting to assign the result of the next query to the object is UB.)
  */
class UseQueryResult : public ResultBase
{
public:
    UseQueryResult(Connection * conn_, const Query * query_);

    Row fetch();

    /// For compatibility
    Row fetch_row() { return fetch(); } /// NOLINT

private:
    /// The values of the current row: pointers into the memory of the connection (null for NULL) and their lengths.
    DB::VectorWithMemoryTracking<const char *> values;
    DB::VectorWithMemoryTracking<size_t> lengths;
};

}
