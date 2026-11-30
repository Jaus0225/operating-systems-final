// scheduler.hpp — Step 6: multilevel queue scheduler
// Author: Mali Glemaud-Thesee
//
// Two queues, two thread pools, one shared admission point.
//
//   Q0 (chat)  — Login, List, Create, Join, Send, Leave   SJF + aging
//   Q1 (bot)   — AskBot, Summarize                        FCFS, bounded
//
// Why the split: an LLM call takes seconds, a chat broadcast takes
// microseconds. In one shared FIFO a burst of bot calls puts every chat
// message behind them (head-of-line blocking), so chat latency tracks the
// slowest job in the system. Giving the slow work its own small pool means a
// bot flood can only ever consume Q1's threads; Q0 keeps running. The
// --single-queue mode below reproduces the bad behaviour for comparison.
//
// Why SJF and not Round Robin for Q0: the chat procedures have costs that
// differ by orders of magnitude and are known before the task runs. Login
// pays for Argon2id (deliberately ~100ms); SendMessage is a broadcast over
// the member list; ListGroups is a short read. SJF minimises average wait
// when costs are known and unequal, which is exactly this case. RR would be
// the right answer if costs were unknown or uniform — it gains fairness but
// gives up that average. SJF's failure mode is starvation of the expensive
// tasks, which is what the aging rule exists to prevent, and what
// test 2 demonstrates.
//
// Dispatch model: there is no separate scheduler thread. Each pool's workers
// select from their own queue under that queue's mutex, applying the policy
// at pop time. Computing the aging credit at pop time (rather than keeping a
// sorted heap) means the ordering is always current — a std::priority_queue
// would freeze each task's key at push time and aging could never reorder it.
// The cost is an O(n) scan per dispatch over the ready queue, which is fine
// at the depths this server runs at (tens of tasks) and is easy to reason
// about. See pick_sjf below.
//
// Locking: each queue owns one mutex, and no code path ever holds both, so
// the two queues cannot deadlock against each other. A task's fn() runs with
// NO scheduler lock held, so handler code is free to take the session, group
// and cache locks in the project's documented order.

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace chat {

using Clock = std::chrono::steady_clock;

// ---------------------------------------------------------------------------
// Task types and their estimated costs
// ---------------------------------------------------------------------------

enum class TaskType {
    Login,
    ListGroups,
    CreateGroup,
    JoinGroup,
    SendMessage,
    LeaveGroup,
    AskBot,
    Summarize,
};

inline const char* task_type_name(TaskType t) {
    switch (t) {
        case TaskType::Login:       return "Login";
        case TaskType::ListGroups:  return "ListGroups";
        case TaskType::CreateGroup: return "CreateGroup";
        case TaskType::JoinGroup:   return "JoinGroup";
        case TaskType::SendMessage: return "SendMessage";
        case TaskType::LeaveGroup:  return "LeaveGroup";
        case TaskType::AskBot:      return "AskBot";
        case TaskType::Summarize:   return "Summarize";
    }
    return "Unknown";
}

// Estimated cost in abstract units, used as the SJF key. These are relative,
// not milliseconds: what matters to SJF is the ordering. They come from the
// shape of each handler, and the benchmark in Step 9 confirms the ordering is
// right.
inline int default_cost(TaskType t) {
    switch (t) {
        case TaskType::ListGroups:  return 1;    // read the group table
        case TaskType::LeaveGroup:  return 1;    // one map erase
        case TaskType::JoinGroup:   return 3;    // erase + copy history out
        case TaskType::SendMessage: return 5;    // append + broadcast to members
        case TaskType::CreateGroup: return 5;    // allocate a group
        case TaskType::Login:       return 100;  // Argon2id, deliberately slow
        case TaskType::AskBot:      return 500;  // network round trip
        case TaskType::Summarize:   return 800;  // history + network round trip
    }
    return 10;
}

enum class QueueId { Q0_Chat = 0, Q1_Llm = 1 };

inline const char* queue_name(QueueId q) {
    return q == QueueId::Q0_Chat ? "Q0(chat)" : "Q1(bot)";
}

// Which queue a task belongs to before any penalty is applied.
inline QueueId home_queue(TaskType t) {
    return (t == TaskType::AskBot || t == TaskType::Summarize) ? QueueId::Q1_Llm
                                                               : QueueId::Q0_Chat;
}

struct Task {
    TaskType type = TaskType::SendMessage;
    std::string userId;
    Clock::time_point enqueueTime;
    int estimatedCost = 1;
    std::function<void()> fn;
    uint64_t id = 0;
    bool demoted = false;   // pushed to Q1 as a rate-limit penalty
};

enum class SubmitResult {
    Accepted,
    RejectedBusy,       // bounded queue full -> caller returns BUSY to the client
    RejectedShutdown,   // server is shutting down
};

inline const char* submit_result_name(SubmitResult r) {
    switch (r) {
        case SubmitResult::Accepted:         return "Accepted";
        case SubmitResult::RejectedBusy:     return "BUSY";
        case SubmitResult::RejectedShutdown: return "SHUTDOWN";
    }
    return "?";
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

struct QueueStats {
    uint64_t completed   = 0;
    uint64_t rejected    = 0;   // refused for backpressure
    uint64_t demotedIn   = 0;   // arrived here as a penalty
    uint64_t agedBoosts  = 0;   // dispatches where aging changed the winner
    uint64_t dropped     = 0;   // still queued at shutdown
    double   avgWaitMs   = 0;
    double   p50WaitMs   = 0;
    double   p95WaitMs   = 0;
    double   maxWaitMs   = 0;
    double   avgServiceMs = 0;
    size_t   maxDepth    = 0;   // high-water mark
};

struct SchedulerConfig {
    size_t q0Threads   = 4;
    size_t q1Threads   = 2;
    size_t q0Capacity  = 1024;  // generous: chat should almost never be refused
    size_t q1Capacity  = 16;    // small on purpose, so a bot flood hits backpressure

    // Aging: every agingInterval a task spends waiting in Q0 subtracts
    // agingCredit from its effective cost, so a long-waiting expensive task
    // eventually outranks a cheap new arrival.
    std::chrono::milliseconds agingInterval{50};
    int agingCredit = 10;

    // Experiment mode: route everything into Q0 and serve it strictly FCFS,
    // which is the naive single-shared-queue design.
    bool singleQueue = false;
};

// ---------------------------------------------------------------------------
// Scheduler
// ---------------------------------------------------------------------------

class Scheduler {
public:
    explicit Scheduler(SchedulerConfig cfg = {}) : cfg_(cfg) {
        size_t n0 = cfg_.q0Threads;
        size_t n1 = cfg_.singleQueue ? 0 : cfg_.q1Threads;
        // In single-queue mode every worker serves Q0, so the comparison keeps
        // the same total number of threads and only changes the queueing.
        if (cfg_.singleQueue) n0 = cfg_.q0Threads + cfg_.q1Threads;

        workers_.reserve(n0 + n1);
        for (size_t i = 0; i < n0; ++i)
            workers_.emplace_back([this] { run(QueueId::Q0_Chat); });
        for (size_t i = 0; i < n1; ++i)
            workers_.emplace_back([this] { run(QueueId::Q1_Llm); });
    }

    ~Scheduler() { stop(); }

    Scheduler(const Scheduler&) = delete;
    Scheduler& operator=(const Scheduler&) = delete;

    // Admit a task. `overLimit` comes from the Step 4e token bucket: a user who
    // is flooding has their chat tasks demoted into the slow queue instead of
    // being dropped, so they keep making progress without crowding out
    // well-behaved users.
    SubmitResult submit(TaskType type, std::string userId,
                        std::function<void()> fn, bool overLimit = false) {
        if (!running_.load(std::memory_order_acquire))
            return SubmitResult::RejectedShutdown;

        Task t;
        t.type          = type;
        t.userId        = std::move(userId);
        t.estimatedCost = default_cost(type);
        t.fn            = std::move(fn);
        t.enqueueTime   = Clock::now();
        t.id            = nextId_.fetch_add(1, std::memory_order_relaxed);

        QueueId q = cfg_.singleQueue ? QueueId::Q0_Chat : home_queue(type);
        if (overLimit && q == QueueId::Q0_Chat && !cfg_.singleQueue) {
            q = QueueId::Q1_Llm;     // penalty: demote the flooder
            t.demoted = true;
        }

        Lane& lane = lanes_[static_cast<size_t>(q)];
        size_t cap = (q == QueueId::Q0_Chat) ? cfg_.q0Capacity : cfg_.q1Capacity;
        if (cfg_.singleQueue) cap = cfg_.q0Capacity + cfg_.q1Capacity;

        {
            std::lock_guard<std::mutex> lock(lane.m);
            if (lane.queue.size() >= cap) {
                // Backpressure. Rejecting is the honest option: the client
                // learns immediately and can retry with backoff. Dropping the
                // oldest would silently lose a request the client is still
                // waiting on, and blocking the caller would push the queue back
                // into the I/O thread and stall every other connection.
                ++lane.stats.rejected;
                return SubmitResult::RejectedBusy;
            }
            if (t.demoted) ++lane.stats.demotedIn;
            lane.queue.push_back(std::move(t));
            lane.stats.maxDepth = std::max(lane.stats.maxDepth, lane.queue.size());
        }
        lane.cv.notify_one();
        return SubmitResult::Accepted;
    }

    // Stop accepting work, wake every worker, join. Tasks still queued are
    // counted as dropped rather than run, so SIGINT shutdown is prompt.
    void stop() {
        bool was = running_.exchange(false, std::memory_order_acq_rel);
        if (!was) return;
        for (auto& lane : lanes_) {
            {
                std::lock_guard<std::mutex> lock(lane.m);
                lane.stats.dropped += lane.queue.size();
                lane.queue.clear();
            }
            lane.cv.notify_all();
        }
        for (auto& w : workers_)
            if (w.joinable()) w.join();
        workers_.clear();
    }

    QueueStats stats(QueueId q) const {
        Lane& lane = lanes_[static_cast<size_t>(q)];
        std::lock_guard<std::mutex> lock(lane.m);
        QueueStats s = lane.stats;
        s.avgWaitMs    = mean(lane.waitSamples);
        s.p50WaitMs    = percentile(lane.waitSamples, 0.50);
        s.p95WaitMs    = percentile(lane.waitSamples, 0.95);
        s.maxWaitMs    = lane.waitSamples.empty() ? 0.0
                         : *std::max_element(lane.waitSamples.begin(), lane.waitSamples.end());
        s.avgServiceMs = mean(lane.serviceSamples);
        return s;
    }

    size_t depth(QueueId q) const {
        Lane& lane = lanes_[static_cast<size_t>(q)];
        std::lock_guard<std::mutex> lock(lane.m);
        return lane.queue.size();
    }

    const SchedulerConfig& config() const { return cfg_; }

private:
    struct Lane {
        mutable std::mutex m;
        std::condition_variable cv;
        std::deque<Task> queue;
        QueueStats stats;
        std::vector<double> waitSamples;
        std::vector<double> serviceSamples;
    };

    // Lowest effective cost wins. Effective cost falls as a task waits, so an
    // expensive task cannot be starved forever by a stream of cheap ones.
    // Returns the index of the winner and reports whether aging changed it.
    static size_t pick_sjf(const std::deque<Task>& q, Clock::time_point now,
                           std::chrono::milliseconds interval, int credit,
                           bool& agingDecided) {
        size_t best = 0, bestRaw = 0;
        long bestEff = std::numeric_limits<long>::max();
        long bestRawCost = std::numeric_limits<long>::max();

        for (size_t i = 0; i < q.size(); ++i) {
            const Task& t = q[i];
            auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                              now - t.enqueueTime).count();
            long boosts = interval.count() > 0 ? waited / interval.count() : 0;
            long eff = static_cast<long>(t.estimatedCost) - boosts * credit;
            if (eff < 0) eff = 0;

            if (eff < bestEff) { bestEff = eff; best = i; }
            if (static_cast<long>(t.estimatedCost) < bestRawCost) {
                bestRawCost = t.estimatedCost;
                bestRaw = i;
            }
        }
        // Aging "decided" the dispatch when it picked something other than the
        // plain shortest job. That is the number test 2 checks.
        agingDecided = (best != bestRaw);
        return best;
    }

    void run(QueueId q) {
        Lane& lane = lanes_[static_cast<size_t>(q)];
        const bool useSjf = (q == QueueId::Q0_Chat) && !cfg_.singleQueue;

        for (;;) {
            Task task;
            Clock::time_point dispatched;
            {
                std::unique_lock<std::mutex> lock(lane.m);
                lane.cv.wait(lock, [&] {
                    return !lane.queue.empty() || !running_.load(std::memory_order_acquire);
                });
                if (lane.queue.empty()) return;   // shutting down

                dispatched = Clock::now();
                size_t idx = 0;
                if (useSjf) {
                    bool aged = false;
                    idx = pick_sjf(lane.queue, dispatched, cfg_.agingInterval,
                                   cfg_.agingCredit, aged);
                    if (aged) ++lane.stats.agedBoosts;
                }
                // Q1 and single-queue mode are FCFS, so idx stays 0.
                task = std::move(lane.queue[idx]);
                lane.queue.erase(lane.queue.begin() + static_cast<std::ptrdiff_t>(idx));

                double waitMs = std::chrono::duration<double, std::milli>(
                                    dispatched - task.enqueueTime).count();
                lane.waitSamples.push_back(waitMs);
            }

            // Run the handler with no scheduler lock held.
            if (task.fn) {
                try { task.fn(); } catch (...) { /* a bad handler must not kill the pool */ }
            }

            double serviceMs = std::chrono::duration<double, std::milli>(
                                   Clock::now() - dispatched).count();
            {
                std::lock_guard<std::mutex> lock(lane.m);
                lane.serviceSamples.push_back(serviceMs);
                ++lane.stats.completed;
            }
        }
    }

    static double mean(const std::vector<double>& v) {
        if (v.empty()) return 0.0;
        double s = 0;
        for (double x : v) s += x;
        return s / static_cast<double>(v.size());
    }

    static double percentile(std::vector<double> v, double p) {
        if (v.empty()) return 0.0;
        std::sort(v.begin(), v.end());
        size_t i = static_cast<size_t>(p * static_cast<double>(v.size() - 1) + 0.5);
        return v[std::min(i, v.size() - 1)];
    }

    SchedulerConfig cfg_;
    mutable Lane lanes_[2];
    std::vector<std::thread> workers_;
    std::atomic<bool> running_{true};
    std::atomic<uint64_t> nextId_{1};
};

}  // namespace chat
