#pragma once

#include <Common/TypePromotion.h>

namespace DB
{

class IStreamSubscription : public TypePromotion<IStreamSubscription>
{
public:
    virtual ~IStreamSubscription() = default;

    /// Whether the reader depends on the schema that the table had when it subscribed.
    virtual bool pinsSchema() const { return true; }
};

using StreamSubscriptionPtr = std::shared_ptr<IStreamSubscription>;
using StreamSubscriptionWeakPtr = std::weak_ptr<IStreamSubscription>;

}
