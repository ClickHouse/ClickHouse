//
// AccessExpireStrategy.h
//
// Library: Foundation
// Package: Cache
// Module:  AccessExpireStrategy
//
// Definition of the AccessExpireStrategy class.
//
// Copyright (c) 2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_AccessExpireStrategy_INCLUDED
#define Foundation_AccessExpireStrategy_INCLUDED


#include <map>
#include <set>
#include <utility>
#include "Poco/Bugcheck.h"
#include "Poco/EventArgs.h"
#include "Poco/ExpireStrategy.h"
#include "Poco/KeyValueArgs.h"
#include "Poco/Timestamp.h"
#include "Poco/ValidArgs.h"


namespace Poco
{


template <class TKey, class TValue>
class AccessExpireStrategy : public ExpireStrategy<TKey, TValue>
/// An AccessExpireStrategy implements time and access based expiration of cache entries
{
public:
    AccessExpireStrategy(Timestamp::TimeDiff expireTimeInMilliSec) : ExpireStrategy<TKey, TValue>(expireTimeInMilliSec)
    /// Create an expire strategy. Note that the smallest allowed caching time is 25ms.
    /// Anything lower than that is not useful with current operating systems.
    {
    }

    ~AccessExpireStrategy() { }

    void onGet(const void *, const TKey & key)
    {
        // get triggers an update to the expiration time
        typename ExpireStrategy<TKey, TValue>::Iterator it = this->_keys.find(key);
        if (it != this->_keys.end())
        {
            if (!it->second->first.isElapsed(this->_expireTime)) // don't extend if already expired
            {
                /// The entry of the index is moved to the new time in place. It does not allocate, so it cannot fail,
                /// while erasing the entry and inserting a new one left `it->second` dangling if the insertion threw.
                Timestamp now;
                typename ExpireStrategy<TKey, TValue>::TimeIndex::node_type node = this->_keyIndex.extract(it->second);
                node.key() = now;
                it->second = this->_keyIndex.insert(std::move(node));
            }
        }
    }
};


} // namespace Poco


#endif // Foundation_AccessExpireStrategy_INCLUDED
