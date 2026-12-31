#include <atomic>
#include <chrono>
#include <thread>
#include <gtest/gtest.h>

#include <Common/Scheduler/ResourceGuard.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Common/Scheduler/ResourceSchedulingContext.h>
#include <Common/Scheduler/Nodes/tests/ResourceTest.h>

#include <Common/Priority.h>
#include <Common/Scheduler/Nodes/TimeShared/FairPolicy.h>
#include <Common/Scheduler/Nodes/TimeShared/PriorityPolicy.h>
#include <Common/Scheduler/Nodes/WorkloadNode.h>

using namespace DB;

using ResourceTest = ResourceTestClass;

TEST(SchedulerTimeSharedWorkloadNode, Smoke)
{
    ResourceTest t;

    t.addCustom<TimeSharedWorkloadNode>("/", WorkloadSettings{}, CostUnit::IOByte, "test_resource");

    t.enqueue("/queue", {10, 10});
    t.dequeue(2);
    t.consumed("queue", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, FairnessWeight)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.weight = 1.0, .priority = Priority{}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 3.0, .priority = Priority{}, .precedence = Priority{}});

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});

    t.dequeue(4);
    t.consumed("A", 10);
    t.consumed("B", 30);

    t.dequeue(4);
    t.consumed("A", 10);
    t.consumed("B", 30);

    t.dequeue();
    t.consumed("A", 60);
    t.consumed("B", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, FairnessActivation)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all);
    auto b = t.createUnifiedNode("B", all);
    auto c = t.createUnifiedNode("C", all);

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10});
    t.enqueue(c, {10, 10});

    t.dequeue(3);
    t.consumed("A", 10);
    t.consumed("B", 10);
    t.consumed("C", 10);

    t.dequeue(4);
    t.consumed("A", 30);
    t.consumed("B", 0);
    t.consumed("C", 10);

    t.enqueue(b, {10, 10});
    t.dequeue(1);
    t.consumed("B", 10);

    t.enqueue(c, {10, 10});
    t.dequeue(1);
    t.consumed("C", 10);

    t.dequeue(2); // A B or B A
    t.consumed("A", 10);
    t.consumed("B", 10);
}

TEST(SchedulerTimeSharedWorkloadNode, FairnessMaxMin)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all);
    auto b = t.createUnifiedNode("B", all);

    t.enqueue(a, {10, 10}); // make sure A is never empty

    for (int i = 0; i < 10; i++)
    {
        t.enqueue(a, {10, 10, 10, 10});
        t.enqueue(b, {10, 10});

        t.dequeue(6);
        t.consumed("A", 40);
        t.consumed("B", 20);
    }

    t.dequeue(2);
    t.consumed("A", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, FairnessHierarchical)
{
    ResourceTest t;


    auto all = t.createUnifiedNode("all");
    auto x = t.createUnifiedNode("X", all);
    auto y = t.createUnifiedNode("Y", all);
    auto a = t.createUnifiedNode("A", x);
    auto b = t.createUnifiedNode("B", x);
    auto c = t.createUnifiedNode("C", y);
    auto d = t.createUnifiedNode("D", y);

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(c, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    for (int i = 0; i < 4; i++)
    {
        t.dequeue(8);
        t.consumed("A", 20);
        t.consumed("B", 20);
        t.consumed("C", 20);
        t.consumed("D", 20);
    }

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(c, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    for (int i = 0; i < 4; i++)
    {
        t.dequeue(8);
        t.consumed("A", 40);
        t.consumed("C", 20);
        t.consumed("D", 20);
    }

    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(c, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    for (int i = 0; i < 4; i++)
    {
        t.dequeue(8);
        t.consumed("B", 40);
        t.consumed("C", 20);
        t.consumed("D", 20);
    }

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(c, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(c, {10, 10, 10, 10, 10, 10, 10, 10});
    for (int i = 0; i < 4; i++)
    {
        t.dequeue(8);
        t.consumed("A", 20);
        t.consumed("B", 20);
        t.consumed("C", 40);
    }

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    for (int i = 0; i < 4; i++)
    {
        t.dequeue(8);
        t.consumed("A", 20);
        t.consumed("B", 20);
        t.consumed("D", 40);
    }

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(d, {10, 10, 10, 10, 10, 10, 10, 10});
    for (int i = 0; i < 4; i++)
    {
        t.dequeue(8);
        t.consumed("A", 40);
        t.consumed("D", 40);
    }
}

TEST(SchedulerTimeSharedWorkloadNode, Priority)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{3}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.priority = Priority{2}, .precedence = Priority{}});
    auto c = t.createUnifiedNode("C", all, {.priority = Priority{1}, .precedence = Priority{}});

    t.enqueue(a, {10, 10, 10});
    t.enqueue(b, {10, 10, 10});
    t.enqueue(c, {10, 10, 10});

    t.dequeue(2);
    t.consumed("A", 0);
    t.consumed("B", 0);
    t.consumed("C", 20);

    t.dequeue(2);
    t.consumed("A", 0);
    t.consumed("B", 10);
    t.consumed("C", 10);

    t.dequeue(2);
    t.consumed("A", 0);
    t.consumed("B", 20);
    t.consumed("C", 0);

    t.dequeue();
    t.consumed("A", 30);
    t.consumed("B", 0);
    t.consumed("C", 0);
}

TEST(SchedulerTimeSharedWorkloadNode, PriorityActivation)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{3}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.priority = Priority{2}, .precedence = Priority{}});
    auto c = t.createUnifiedNode("C", all, {.priority = Priority{1}, .precedence = Priority{}});

    t.enqueue(a, {10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10});
    t.enqueue(c, {10, 10});

    t.dequeue(3);
    t.consumed("A", 0);
    t.consumed("B", 10);
    t.consumed("C", 20);

    t.dequeue(2);
    t.consumed("A", 20);
    t.consumed("B", 0);
    t.consumed("C", 0);

    t.enqueue(b, {10, 10, 10});
    t.dequeue(2);
    t.consumed("A", 0);
    t.consumed("B", 20);
    t.consumed("C", 0);

    t.enqueue(c, {10, 10});
    t.dequeue(3);
    t.consumed("A", 0);
    t.consumed("B", 10);
    t.consumed("C", 20);

    t.dequeue(2);
    t.consumed("A", 20);
    t.consumed("B", 0);
    t.consumed("C", 0);
}

TEST(SchedulerTimeSharedWorkloadNode, List)
{
    ResourceTest t;

    std::list<TimeSharedWorkloadNodePtr> list;
    list.push_back(t.createUnifiedNode("all"));

    for (int length = 1; length < 5; length++)
    {
        String name = fmt::format("L{}", length);
        list.push_back(t.createUnifiedNode(name, list.back()));

        for (int i = 0; i < 3; i++)
        {
            t.enqueue(list.back(), {10, 10});
            t.dequeue(1);
            t.consumed(name, 10);

            for (int j = 0; j < 3; j++)
            {
                t.enqueue(list.back(), {10, 10, 10});
                t.dequeue(1);
                t.consumed(name, 10);
                t.dequeue(1);
                t.consumed(name, 10);
                t.dequeue(1);
                t.consumed(name, 10);
            }

            t.dequeue(1);
            t.consumed(name, 10);
        }
    }
}

TEST(SchedulerTimeSharedWorkloadNode, ThrottlerLeakyBucket)
{
    ResourceTest t;
    EventQueue::TimePoint start = EventQueue::Clock::now();
    t.process(start, 0);

    auto all = t.createUnifiedNode("all", {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 20.0});

    t.enqueue(all, {10, 10, 10, 10, 10, 10, 10, 10});

    t.process(start + std::chrono::seconds(0));
    t.consumed("all", 30); // It is allowed to go below zero for exactly one resource request

    t.process(start + std::chrono::seconds(1));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(2));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(3));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(4));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(100500));
    t.consumed("all", 10);
}

TEST(SchedulerTimeSharedWorkloadNode, ThrottlerPacing)
{
    ResourceTest t;
    EventQueue::TimePoint start = EventQueue::Clock::now();
    t.process(start, 0);

    // Zero burst allows you to send one request of any `size` and than throttle for `size/max_bytes_per_second` seconds.
    // Useful if outgoing traffic should be "paced", i.e. have the least possible burstiness.
    auto all = t.createUnifiedNode("all", {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 1.0, .max_burst_bytes = 0.0});

    t.enqueue(all, {1, 2, 3, 1, 2, 1});
    int output[] = {1, 2, 0, 3, 0, 0, 1, 2, 0, 1, 0};
    for (int i = 0; i < std::size(output); i++)
    {
        t.process(start + std::chrono::seconds(i));
        t.consumed("all", output[i]);
    }
}

TEST(SchedulerTimeSharedWorkloadNode, ThrottlerBucketFilling)
{
    ResourceTest t;
    EventQueue::TimePoint start = EventQueue::Clock::now();
    t.process(start, 0);

    auto all = t.createUnifiedNode("all", {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 100.0});

    t.enqueue(all, {100});

    t.process(start + std::chrono::seconds(0));
    t.consumed("all", 100); // consume all tokens, but it is still active (not negative)

    t.process(start + std::chrono::seconds(5));
    t.consumed("all", 0); // There was nothing to consume

    t.enqueue(all, {10, 10, 10, 10, 10, 10, 10, 10, 10, 10});
    t.process(start + std::chrono::seconds(5));
    t.consumed("all", 60); // 5 sec * 10 tokens/sec = 50 tokens + 1 extra request to go below zero

    t.process(start + std::chrono::seconds(100));
    t.consumed("all", 40); // Consume rest

    t.process(start + std::chrono::seconds(200));

    t.enqueue(all, {95, 1, 1, 1, 1, 1, 1, 1, 1, 1});
    t.process(start + std::chrono::seconds(200));
    t.consumed("all", 101); // check we cannot consume more than max_burst_bytes + 1 request

    t.process(start + std::chrono::seconds(100500));
    t.consumed("all", 3);
}

TEST(SchedulerTimeSharedWorkloadNode, ThrottlerAndFairness)
{
    ResourceTest t;
    EventQueue::TimePoint start = EventQueue::Clock::now();
    t.process(start, 0);

    auto all = t.createUnifiedNode("all", {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 100.0});
    auto a = t.createUnifiedNode("A", all, {.weight = 10.0, .priority = Priority{}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 90.0, .priority = Priority{}, .precedence = Priority{}});

    ResourceCost req_cost = 1;
    ResourceCost total_cost = 2000;
    for (int i = 0; i < total_cost / req_cost; i++)
    {
        t.enqueue(a, {req_cost});
        t.enqueue(b, {req_cost});
    }

    double share_a = 0.1;
    double share_b = 0.9;

    // Bandwidth-latency coupling due to fairness: worst latency is inversely proportional to share
    auto max_latency_a = static_cast<ResourceCost>(static_cast<double>(req_cost) * (1.0 + 1.0 / share_a));
    auto max_latency_b = static_cast<ResourceCost>(static_cast<double>(req_cost) * (1.0 + 1.0 / share_b));

    double consumed_a = 0;
    double consumed_b = 0;
    for (int seconds = 0; seconds < 100; seconds++)
    {
        t.process(start + std::chrono::seconds(seconds));
        double arrival_curve = 100.0 + 10.0 * static_cast<double>(seconds) + static_cast<double>(req_cost);
        t.consumed("A", static_cast<ResourceCost>(arrival_curve * share_a - consumed_a), max_latency_a);
        t.consumed("B", static_cast<ResourceCost>(arrival_curve * share_b - consumed_b), max_latency_b);
        consumed_a = arrival_curve * share_a;
        consumed_b = arrival_curve * share_b;
    }
}

TEST(SchedulerTimeSharedWorkloadNode, QueueWithRequestsDestruction)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");

    t.enqueue(all, {10, 10}); // enqueue reqeuests to be canceled

    // This will destroy the queue and fail both requests
    auto a = t.createUnifiedNode("A", all);
    t.failed(20);

    // Check that everything works fine after destruction
    auto b = t.createUnifiedNode("B", all);
    t.enqueue(a, {10, 10}); // make sure A is never empty
    for (int i = 0; i < 10; i++)
    {
        t.enqueue(a, {10, 10, 10, 10});
        t.enqueue(b, {10, 10});

        t.dequeue(6);
        t.consumed("A", 40);
        t.consumed("B", 20);
    }
    t.dequeue(2);
    t.consumed("A", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, ResourceGuardException)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");

    t.enqueue(all, {10, 10}); // enqueue reqeuests to be canceled

    std::atomic<bool> request_enqueued{false};
    // Production links carry the query's scheduling context (stamped by the classifier); mirror that.
    auto sched_context = std::make_shared<ResourceSchedulingContext>(0, 1.0, 1.0, 0.0, 0.0, 0.0, Priority{});
    ResourceLink guard_link = all->getLink();
    guard_link.scheduling_context = sched_context.get();
    std::thread consumer([link = guard_link, &request_enqueued]
    {
        bool caught = false;
        try
        {
            ResourceGuard rg(ResourceGuard::Metrics::getIOWrite(), link, 1, ResourceGuard::Lock::Defer);
            request_enqueued.store(true); // Signal that the request has been enqueued
            rg.lock(); // Now wait for the resource (this will throw when the queue is destroyed)
        }
        catch (...) // Ok: test verifies that exception is thrown
        {
            caught = true;
        }
        ASSERT_TRUE(caught);
    });

    // Wait until consumer thread has enqueued its request before destroying the queue
    while (!request_enqueued.load())
        std::this_thread::yield();

    // This will destroy the queue and fail both requests (consumer's ResourceGuard uses internal Request, not counted)
    auto a = t.createUnifiedNode("A", all);
    t.failed(20);
    consumer.join();

    // Check that everything works fine after destruction
    auto b = t.createUnifiedNode("B", all);
    t.enqueue(a, {10, 10}); // make sure A is never empty
    for (int i = 0; i < 10; i++)
    {
        t.enqueue(a, {10, 10, 10, 10});
        t.enqueue(b, {10, 10});

        t.dequeue(6);
        t.consumed("A", 40);
        t.consumed("B", 20);
    }
    t.dequeue(2);
    t.consumed("A", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateWeight)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.weight = 1.0, .priority = Priority{}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 3.0, .priority = Priority{}, .precedence = Priority{}});

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});

    t.dequeue(4);
    t.consumed("A", 10);
    t.consumed("B", 30);

    t.updateUnifiedNode(b, all, all, {.weight = 1.0, .priority = Priority{}, .precedence = Priority{}});

    t.dequeue(4);
    t.consumed("A", 20);
    t.consumed("B", 20);

    t.dequeue(4);
    t.consumed("A", 20);
    t.consumed("B", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdatePriority)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.weight = 1.0, .priority = Priority{}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 1.0, .priority = Priority{}, .precedence = Priority{}});

    t.enqueue(a, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10, 10, 10, 10, 10});

    t.dequeue(2);
    t.consumed("A", 10);
    t.consumed("B", 10);

    t.updateUnifiedNode(a, all, all, {.weight = 1.0, .priority = Priority{-1}, .precedence = Priority{}});

    t.dequeue(2);
    t.consumed("A", 20);
    t.consumed("B", 0);

    t.updateUnifiedNode(b, all, all, {.weight = 1.0, .priority = Priority{-2}, .precedence = Priority{}});

    t.dequeue(2);
    t.consumed("A", 0);
    t.consumed("B", 20);

    t.updateUnifiedNode(a, all, all, {.weight = 1.0, .priority = Priority{-2}, .precedence = Priority{}});

    t.dequeue(2);
    t.consumed("A", 10);
    t.consumed("B", 10);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateParentOfLeafNode)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.weight = 1.0, .priority = Priority{1}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 1.0, .priority = Priority{2}, .precedence = Priority{}});
    auto x = t.createUnifiedNode("X", a, {});
    auto y = t.createUnifiedNode("Y", b, {});

    t.enqueue(x, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(y, {10, 10, 10, 10, 10, 10, 10, 10});

    t.dequeue(2);
    t.consumed("X", 20);
    t.consumed("Y", 0);

    t.updateUnifiedNode(x, a, b, {});

    t.dequeue(2);
    t.consumed("X", 10);
    t.consumed("Y", 10);

    t.updateUnifiedNode(y, b, a, {});

    t.dequeue(2);
    t.consumed("X", 0);
    t.consumed("Y", 20);

    t.updateUnifiedNode(y, a, all, {});
    t.updateUnifiedNode(x, b, all, {});

    t.dequeue(4);
    t.consumed("X", 20);
    t.consumed("Y", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdatePriorityOfIntermediateNode)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.weight = 1.0, .priority = Priority{1}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 1.0, .priority = Priority{2}, .precedence = Priority{}});
    auto x1 = t.createUnifiedNode("X1", a, {});
    auto y1 = t.createUnifiedNode("Y1", b, {});
    auto x2 = t.createUnifiedNode("X2", a, {});
    auto y2 = t.createUnifiedNode("Y2", b, {});

    t.enqueue(x1, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(y1, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(x2, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(y2, {10, 10, 10, 10, 10, 10, 10, 10});

    t.dequeue(4);
    t.consumed("X1", 20);
    t.consumed("Y1", 0);
    t.consumed("X2", 20);
    t.consumed("Y2", 0);

    t.updateUnifiedNode(a, all, all, {.weight = 1.0, .priority = Priority{2}, .precedence = Priority{}});

    t.dequeue(4);
    t.consumed("X1", 10);
    t.consumed("Y1", 10);
    t.consumed("X2", 10);
    t.consumed("Y2", 10);

    t.updateUnifiedNode(b, all, all, {.weight = 1.0, .priority = Priority{1}, .precedence = Priority{}});

    t.dequeue(4);
    t.consumed("X1", 0);
    t.consumed("Y1", 20);
    t.consumed("X2", 0);
    t.consumed("Y2", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdatePriorityOfLastActiveChildOfFairPolicy)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all);
    auto b = t.createUnifiedNode("B", all);
    auto c = t.createUnifiedNode("C", all);
    auto h = t.createUnifiedNode("H", all, {.priority = Priority{1}, .precedence = Priority{}});

    PriorityPolicy * prio = nullptr;
    all->forEachSchedulerNode([&](ISchedulerNode * node)
    {
        if (auto * p = dynamic_cast<PriorityPolicy *>(node))
            prio = p;
    });
    ASSERT_NE(prio, nullptr);

    // The fair node of priority 0 loses its only active child A, then it is activated again by B
    t.enqueue(a, {10});
    t.updateUnifiedNode(a, all, all, {.priority = Priority{2}, .precedence = Priority{}});
    t.enqueue(b, {10});
    ASSERT_EQ(prio->activeChildren(), 2); // The fair node and A

    // The fair node is destroyed
    t.updateUnifiedNode(c, all, all, {.priority = Priority{3}, .precedence = Priority{}});
    EXPECT_EQ(prio->activeChildren(), 2); // A and B

    t.dequeue();
    t.consumed("A", 10);
    t.consumed("B", 10);
}

TEST(SchedulerTimeSharedWorkloadNode, NewPriorityPolicyAdoptsEmptiedFairPolicy)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all);
    auto b = t.createUnifiedNode("B", all);
    auto c = t.createUnifiedNode("C", all);

    // The fair node loses its only active child A, and the priority node created for A adopts the emptied fair node
    t.enqueue(a, {10});
    t.updateUnifiedNode(a, all, all, {.priority = Priority{2}, .precedence = Priority{}});

    t.dequeue();
    t.consumed("A", 10);

    // The dequeue above dropped the emptied fair node, so B and C activate it again
    t.enqueue(b, {10});
    t.enqueue(c, {10});
    t.dequeue();
    t.consumed("B", 10);
    t.consumed("C", 10);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateParentOfIntermediateNode)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.weight = 1.0, .priority = Priority{1}, .precedence = Priority{}});
    auto b = t.createUnifiedNode("B", all, {.weight = 1.0, .priority = Priority{2}, .precedence = Priority{}});
    auto c = t.createUnifiedNode("C", a, {});
    auto d = t.createUnifiedNode("D", b, {});
    auto x1 = t.createUnifiedNode("X1", c, {});
    auto y1 = t.createUnifiedNode("Y1", d, {});
    auto x2 = t.createUnifiedNode("X2", c, {});
    auto y2 = t.createUnifiedNode("Y2", d, {});

    t.enqueue(x1, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(y1, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(x2, {10, 10, 10, 10, 10, 10, 10, 10});
    t.enqueue(y2, {10, 10, 10, 10, 10, 10, 10, 10});

    t.dequeue(4);
    t.consumed("X1", 20);
    t.consumed("Y1", 0);
    t.consumed("X2", 20);
    t.consumed("Y2", 0);

    t.updateUnifiedNode(c, a, b, {});

    t.dequeue(4);
    t.consumed("X1", 10);
    t.consumed("Y1", 10);
    t.consumed("X2", 10);
    t.consumed("Y2", 10);

    t.updateUnifiedNode(d, b, a, {});

    t.dequeue(4);
    t.consumed("X1", 0);
    t.consumed("Y1", 20);
    t.consumed("X2", 0);
    t.consumed("Y2", 20);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateThrottlerMaxSpeed)
{
    ResourceTest t;
    EventQueue::TimePoint start = EventQueue::Clock::now();
    t.process(start, 0);

    auto all = t.createUnifiedNode("all", {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 20.0});

    t.enqueue(all, {10, 10, 10, 10, 10, 10, 10, 10});

    t.process(start + std::chrono::seconds(0));
    t.consumed("all", 30); // It is allowed to go below zero for exactly one resource request

    t.process(start + std::chrono::seconds(1));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(2));
    t.consumed("all", 10);

    t.updateUnifiedNode(all, {}, {}, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 1.0, .max_burst_bytes = 20.0});

    t.process(start + std::chrono::seconds(12));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(22));
    t.consumed("all", 10);

    t.process(start + std::chrono::seconds(100500));
    t.consumed("all", 10);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateThrottlerMaxBurst)
{
    ResourceTest t;
    EventQueue::TimePoint start = EventQueue::Clock::now();
    t.process(start, 0);

    auto all = t.createUnifiedNode("all", {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 100.0});

    t.enqueue(all, {100});

    t.process(start + std::chrono::seconds(0));
    t.consumed("all", 100); // consume all tokens, but it is still active (not negative)

    t.process(start + std::chrono::seconds(2));
    t.consumed("all", 0); // There was nothing to consume
    t.updateUnifiedNode(all, {}, {}, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 30.0});

    t.process(start + std::chrono::seconds(5));
    t.consumed("all", 0); // There was nothing to consume

    t.enqueue(all, {10, 10, 10, 10, 10, 10, 10, 10, 10, 10});
    t.process(start + std::chrono::seconds(5));
    t.consumed("all", 40); // min(30 tokens, 5 sec * 10 tokens/sec) = 30 tokens + 1 extra request to go below zero

    t.updateUnifiedNode(all, {}, {}, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 10.0, .max_burst_bytes = 100.0});

    t.process(start + std::chrono::seconds(100));
    t.consumed("all", 60); // Consume rest

    t.process(start + std::chrono::seconds(150));
    t.updateUnifiedNode(all, {}, {}, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_per_second = 100.0, .max_burst_bytes = 200.0});

    t.process(start + std::chrono::seconds(200));

    t.enqueue(all, {195, 1, 1, 1, 1, 1, 1, 1, 1, 1});
    t.process(start + std::chrono::seconds(200));
    t.consumed("all", 201); // check we cannot consume more than max_burst_bytes + 1 request

    t.process(start + std::chrono::seconds(100500));
    t.consumed("all", 3);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateSemaphoreDeactivateBelowInflight)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    // Child with a cost semaphore (max_bytes_inflight => SemaphoreConstraint max_cost).
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 100});

    // Keep 20 bytes in-flight (dequeued, not finished) and one request still queued so the node stays active.
    t.enqueue(a, {10, 10, 10});
    t.dequeue(2);
    t.consumed("A", 20);

    // Lower the semaphore limit below the in-flight amount: active() goes true -> false while the child
    // queue is still active, taking the deactivation branch of SemaphoreConstraint::updateConstraints.
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 10});
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateSemaphoreCancelsStaleActivation)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 20});

    // Fill the cost semaphore to its limit (20 == max) so it is inactive, with one request still queued.
    t.enqueue(a, {10, 10, 10});
    ResourceRequest * r1 = t.getRoot().dequeueRequest().first;
    ResourceRequest * r2 = t.getRoot().dequeueRequest().first;
    t.processEvents();

    // finishRequest brings it back under the limit -> queues an activation for the semaphore itself.
    // Do NOT process events, so that activation stays pending in the EventQueue.
    r1->finish();

    // Lower the limit below the in-flight amount before the pending activation is processed.
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 5});

    // Process the pending activation. Without cancelling it in the deactivation branch it would
    // re-activate the semaphore under the new lower limit (it would admit one request over the bound).
    t.processEvents();
    EXPECT_FALSE(t.getRoot().isActive());

    // Drain cleanly: restore a high limit, flush the queue, free the retained requests.
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 1000});
    t.processEvents();
    t.dequeue();
    delete r1;
    delete r2;
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateSemaphoreFinishBeforeNextDequeue)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 30});

    t.enqueue(a, {10, 10, 10, 10});
    ResourceRequest * r1 = t.getRoot().dequeueRequest().first;
    ResourceRequest * r2 = t.getRoot().dequeueRequest().first;

    // Lower the limit to the in-flight amount. The parent counts the semaphore as active until its next dequeue.
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 20});

    // Brings the semaphore back under the limit and queues its activation
    r1->finish();

    // This dequeue fills the semaphore up to the limit of 20. The queued activation must not make it active again:
    // it would admit one more request, 30 in flight.
    ResourceRequest * r3 = t.getRoot().dequeueRequest().first;
    t.processEvents();
    EXPECT_FALSE(t.getRoot().isActive());

    // The next finished request still activates the semaphore
    r2->finish();
    t.processEvents();
    EXPECT_TRUE(t.getRoot().isActive());

    t.dequeue();
    r3->finish();
    for (auto * request : {r1, r2, r3})
        delete request;
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateSemaphoreFinishActivatesAfterExceededLimit)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 30});

    t.enqueue(a, {10, 10, 10});
    ResourceRequest * r1 = t.getRoot().dequeueRequest().first;
    ResourceRequest * r2 = t.getRoot().dequeueRequest().first;

    // Lower the limit below the in-flight amount. The next dequeue returns nothing and deactivates the semaphore.
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 10});
    EXPECT_EQ(t.getRoot().dequeueRequest().first, nullptr);
    EXPECT_FALSE(t.getRoot().isActive());

    // Still at the limit
    r1->finish();
    t.processEvents();
    EXPECT_FALSE(t.getRoot().isActive());

    // Under the limit
    r2->finish();
    t.processEvents();
    EXPECT_TRUE(t.getRoot().isActive());

    t.dequeue();
    t.consumed("A", 10);
    for (auto * request : {r1, r2})
        delete request;
}

/// Checks that the `fair` node of `parent` counts exactly its active `children`
static void expectFairActiveChildren(const TimeSharedWorkloadNodePtr & parent, const std::vector<TimeSharedWorkloadNodePtr> & children)
{
    size_t active = 0;
    for (const auto & child : children)
        active += static_cast<ITimeSharedNode &>(*child).isActive();

    FairPolicy * fair = nullptr;
    parent->forEachSchedulerNode([&](ISchedulerNode * node)
    {
        if (auto * fair_node = dynamic_cast<FairPolicy *>(node))
            fair = fair_node;
    });
    ASSERT_NE(fair, nullptr);
    EXPECT_EQ(fair->activeChildren(), active);
}

TEST(SchedulerTimeSharedWorkloadNode, UpdateSemaphoreOfChildOfFairPolicy)
{
    ResourceTest t;

    auto all = t.createUnifiedNode("all");
    auto a = t.createUnifiedNode("A", all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 100});
    auto b = t.createUnifiedNode("B", all);
    auto c = t.createUnifiedNode("C", all);

    t.enqueue(a, {10, 10, 10, 10});
    t.enqueue(b, {10, 10, 10, 10});
    t.dequeue(2);
    t.consumed("A", 10);
    t.consumed("B", 10);

    // Lower the limit below the in-flight amount and raise it back with no dequeue in between
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 5});
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 100});
    expectFairActiveChildren(all, {a, b, c});

    // Requests are never finished in this test, so `A` must not dequeue anything under the lowered limit
    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 5});
    t.dequeue();
    t.consumed("A", 0);
    t.consumed("B", 30);
    expectFairActiveChildren(all, {a, b, c});

    t.updateUnifiedNode(a, all, all, {.priority = Priority{}, .precedence = Priority{}, .max_bytes_inflight = 100});
    t.dequeue();
    t.consumed("A", 30);
}
