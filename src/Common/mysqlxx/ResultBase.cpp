#include <mysqlxx/Connection.h>
#include <mysqlxx/ResultBase.h>


namespace mysqlxx
{

ResultBase::ResultBase(Connection * conn_, const Query * query_) : conn(conn_), query(query_), fields(conn_->getFields())
{
}

ResultBase::ResultBase(ResultBase && other) noexcept : conn(other.conn), query(other.query), fields(std::move(other.fields))
{
    other.conn = nullptr;
}

ResultBase::~ResultBase()
{
    if (conn)
        conn->skipResult();
}

const Field & ResultBase::getField(size_t n) const
{
    if (fields.size() <= n)
        throw Exception(std::string("Unknown column position ") + std::to_string(n));

    return fields[n];
}

std::string ResultBase::getFieldName(size_t n) const
{
    return getField(n).name;
}

}
