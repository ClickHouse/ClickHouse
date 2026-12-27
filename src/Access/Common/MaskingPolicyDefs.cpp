#include <Access/Common/MaskingPolicyDefs.h>
#include <Common/quoteString.h>


namespace DB
{

String MaskingPolicyName::toString() const
{
    return backQuoteIfNeed(short_name) + " ON " + (database.empty() ? String() : backQuoteIfNeed(database) + ".") + backQuoteIfNeed(table_name);
}

}
