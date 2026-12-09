#include <mysqlxx/Connection.h>
#include <mysqlxx/UseQueryResult.h>


namespace mysqlxx
{

UseQueryResult::UseQueryResult(Connection * conn_, const Query * query_) : ResultBase(conn_, query_)
{
}

Row UseQueryResult::fetch()
{
    bool has_row = false;
    try
    {
        has_row = conn->fetchRow(values, lengths);
    }
    catch (const Exception & e)
    {
        throw Exception(conn->describeError(e.message()), e.code());
    }

    if (!has_row)
        return {};

    return Row(values.data(), this, lengths.data());
}

}
