#include <Common/logger_useful.h>

#include <mysqlxx/Connection.h>
#include <mysqlxx/Protocol.h>
#include <mysqlxx/Query.h>
#include <mysqlxx/Types.h>


namespace mysqlxx
{

Query::Query(Connection * conn_, const std::string & query_string) : conn(conn_), query(query_string)
{
}

void Query::executeImpl()
{
    /// See `Connection::establish`: the session reports `NO_BACKSLASH_ESCAPES` if something turned it on again.
    if (conn->getServerStatus() & ServerStatus::NO_BACKSLASH_ESCAPES)
        throw Exception("The MySQL session has NO_BACKSLASH_ESCAPES in sql_mode, which is not supported");

    LOG_TRACE(getLogger("mysqlxx::Query"), "Running MySQL query using connection {}", conn->getConnectionID());

    try
    {
        conn->sendQuery(query);
    }
    catch (const Exception & e)
    {
        switch (e.code())
        {
            case CR_SERVER_GONE_ERROR:
                [[fallthrough]];
            case CR_SERVER_LOST:
                throw ConnectionLost(conn->describeError(e.message()), e.code());
            default:
                throw BadQuery(conn->describeError(e.message(), query), e.code());
        }
    }
}

UseQueryResult Query::use()
{
    executeImpl();
    if (!conn->hasResult())
        throw Exception(conn->describeError("The query has not returned a result set", query));

    return UseQueryResult(conn, this);
}

void Query::execute()
{
    executeImpl();
    conn->skipResult();
}

UInt64 Query::insertID()
{
    return conn->getInsertID();
}

}
