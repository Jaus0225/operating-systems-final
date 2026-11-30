// scheduler_test.cpp — Step 6 tests + the Step 9 flood experiment
// Author: Mali Glemaud-Thesee
//
// Build: g++ -std=c++17 -O2 -Wall -Wextra -pthread -I../src scheduler_test.cpp -o scheduler_test
// Run:   ./scheduler_test            all tests
//        ./scheduler_test --csv      also write flood_experiment.csv
//
// Tests 1-4 are assertions: they print PASS/FAIL and set the exit code.
// Test 5 is the measurement that produces the graph for the report.

#include "scheduler.hpp"

#include <atomic>
#include <cstdio>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <string>
#include <vector>

using namespace chat;
using namespace std::chrono_literals;

static int g_failures = 0;

static void check(bool cond, const std::string& what) {
    std::cout << (cond ? "  PASS  " : "  FAIL  ") << what << "\n";
    if (!cond) ++g_failures;
}

static void busy_for(std::chrono::milliseconds d) {
    // Sleep, not spin: these tests are about queueing order, and sleeping keeps
    // the machine free so timings stay stable on a loaded laptop.
    std::this_thread::sleep_for(d);
}

// ---------------------------------------------------------------------------
// Test 1 — Q0 uses SJF: cheap work overtakes expensive work already queued.
// ---------------------------------------------------------------------------
static void test_sjf_order() {
    std::cout << "\nTest 1: Q0 dispatches shortest-job-first\n";

    SchedulerConfig cfg;
    cfg.q0Threads = 1;          // one worker, so completion order == dispatch order
    cfg.q1Threads = 1;
    cfg.agingInterval = 10s;    // effectively off for this test

    std::mutex m;
    std::vector<std::string> order;

    Scheduler s(cfg);

    // Occupy the single worker so the next four tasks all queue up behind it
    // and are therefore ordered by the policy, not by arrival.
    s.submit(TaskType::SendMessage, "warmup", [] { busy_for(250ms); });
    busy_for(30ms);

    auto record = [&](const char* name) {
        return [&, name] {
            std::lock_guard<std::mutex> lock(m);
            order.push_back(name);
        };
    };

    s.submit(TaskType::Login,       "u1", record("Login"));        // cost 100
    s.submit(TaskType::SendMessage, "u2", record("SendMessage"));  // cost 5
    s.submit(TaskType::ListGroups,  "u3", record("ListGroups"));   // cost 1
    s.submit(TaskType::JoinGroup,   "u4", record("JoinGroup"));    // cost 3

    busy_for(600ms);
    s.stop();

    std::cout << "  dispatch order:";
    for (auto& o : order) std::cout << " " << o;
    std::cout << "\n";

    std::vector<std::string> want{"ListGroups", "JoinGroup", "SendMessage", "Login"};
    check(order == want, "cheapest first (ListGroups < JoinGroup < SendMessage < Login)");
}

// ---------------------------------------------------------------------------
// Test 2 — Aging stops SJF starving an expensive task.
//
// A stream of cheap tasks arrives continuously. Under plain SJF the one
// expensive task never runs. With aging its effective cost falls until it
// wins, so it must complete while the stream is still arriving.
// ---------------------------------------------------------------------------
static void test_aging_prevents_starvation() {
    std::cout << "\nTest 2: aging prevents starvation under SJF\n";

    auto run_once = [](bool agingOn) {
        SchedulerConfig cfg;
        cfg.q0Threads     = 1;
        cfg.q1Threads     = 1;
        cfg.agingInterval = agingOn ? 20ms : 100s;   // 100s == effectively off
        cfg.agingCredit   = 10;

        Scheduler s(cfg);
        std::atomic<bool> expensiveDone{false};
        std::atomic<long> expensiveWaitMs{-1};

        // Occupy the single worker first, so the victim actually has to queue.
        s.submit(TaskType::SendMessage, "warmup", [] { busy_for(60ms); });

        auto start = Clock::now();
        s.submit(TaskType::Login, "victim", [&] {
            expensiveWaitMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                  Clock::now() - start).count();
            expensiveDone = true;
        });

        // Cheap tasks arrive faster than one worker can retire them (one every
        // 5ms, each taking 8ms), so the ready queue never empties and plain SJF
        // always has a cheaper option than the victim.
        for (int i = 0; i < 120; ++i) {
            s.submit(TaskType::ListGroups, "flooder", [] { busy_for(8ms); });
            busy_for(5ms);
        }
        busy_for(150ms);

        auto st = s.stats(QueueId::Q0_Chat);
        s.stop();
        return std::make_tuple(expensiveDone.load(), expensiveWaitMs.load(), st.agedBoosts);
    };

    auto [doneOff, waitOff, boostsOff] = run_once(false);
    auto [doneOn,  waitOn,  boostsOn]  = run_once(true);

    std::cout << "  aging OFF: expensive task completed=" << (doneOff ? "yes" : "no")
              << "  wait=" << waitOff << "ms  aging-decided dispatches=" << boostsOff << "\n";
    std::cout << "  aging ON : expensive task completed=" << (doneOn ? "yes" : "no")
              << "  wait=" << waitOn << "ms  aging-decided dispatches=" << boostsOn << "\n";

    check(doneOn, "with aging, the expensive task runs during the flood");
    check(boostsOn > 0, "aging changed at least one dispatch decision");
    check(!doneOff || waitOff > waitOn,
          "without aging it starves, or at best waits longer");
}

// ---------------------------------------------------------------------------
// Test 3 — Q1 is bounded: a bot flood gets BUSY instead of unbounded queueing.
// ---------------------------------------------------------------------------
static void test_backpressure() {
    std::cout << "\nTest 3: Q1 backpressure returns BUSY when full\n";

    SchedulerConfig cfg;
    cfg.q0Threads  = 2;
    cfg.q1Threads  = 1;
    cfg.q1Capacity = 4;

    Scheduler s(cfg);

    int accepted = 0, busy = 0;
    for (int i = 0; i < 40; ++i) {
        auto r = s.submit(TaskType::AskBot, "spammer", [] { busy_for(120ms); });
        if (r == SubmitResult::Accepted) ++accepted;
        else if (r == SubmitResult::RejectedBusy) ++busy;
    }
    std::cout << "  40 AskBot submitted -> accepted=" << accepted << " BUSY=" << busy << "\n";

    check(busy > 0, "some requests were refused rather than queued without limit");
    check(accepted <= static_cast<int>(cfg.q1Capacity) + static_cast<int>(cfg.q1Threads),
          "accepted count is bounded by capacity + in-flight");

    // Chat must still be accepted while Q1 is saturated — that is the point.
    auto chat = s.submit(TaskType::SendMessage, "alice", [] {});
    check(chat == SubmitResult::Accepted, "chat is still accepted while Q1 is full");

    s.stop();
    auto q1 = s.stats(QueueId::Q1_Llm);
    std::cout << "  Q1 rejected counter = " << q1.rejected << "\n";
    check(q1.rejected == static_cast<uint64_t>(busy), "rejection counter matches");
}

// ---------------------------------------------------------------------------
// Test 4 — Rate-limit penalty: an over-limit user's chat task is demoted to Q1.
// ---------------------------------------------------------------------------
static void test_demotion() {
    std::cout << "\nTest 4: rate-limit penalty demotes a flooder to Q1\n";

    SchedulerConfig cfg;
    cfg.q0Threads = 2;
    cfg.q1Threads = 1;
    Scheduler s(cfg);

    for (int i = 0; i < 5; ++i)
        s.submit(TaskType::SendMessage, "alice", [] {}, /*overLimit=*/false);
    for (int i = 0; i < 5; ++i)
        s.submit(TaskType::SendMessage, "flooder", [] {}, /*overLimit=*/true);

    busy_for(200ms);
    auto q0 = s.stats(QueueId::Q0_Chat);
    auto q1 = s.stats(QueueId::Q1_Llm);
    s.stop();

    std::cout << "  Q0 completed=" << q0.completed
              << "  Q1 completed=" << q1.completed
              << "  demoted into Q1=" << q1.demotedIn << "\n";

    check(q1.demotedIn == 5, "all 5 over-limit tasks were demoted into Q1");
    check(q0.completed == 5, "the well-behaved user's tasks stayed in Q0");
}

// ---------------------------------------------------------------------------
// Test 5 — The experiment the handout asks for (Step 6 / Step 9).
//
// Flood the bot while normal chat traffic continues, and measure chat latency
// with the two-queue design and with one shared FIFO of the same total width.
// ---------------------------------------------------------------------------
struct FloodResult {
    double chatAvgMs = 0, chatP50Ms = 0, chatP95Ms = 0, chatMaxMs = 0;
    uint64_t chatDone = 0, botDone = 0, botBusy = 0;
};

static FloodResult flood_experiment(bool singleQueue, int chatMsgs, int botMsgs) {
    SchedulerConfig cfg;
    cfg.q0Threads   = 4;
    cfg.q1Threads   = 2;
    cfg.q0Capacity  = 4096;
    cfg.q1Capacity  = 64;
    cfg.singleQueue = singleQueue;

    Scheduler s(cfg);

    std::mutex m;
    std::vector<double> chatLatency;   // submit -> handler finished, client-visible
    std::atomic<uint64_t> botDone{0}, botBusy{0};

    // Bot flood: every call is a slow "API" round trip.
    std::thread flood([&] {
        for (int i = 0; i < botMsgs; ++i) {
            auto r = s.submit(TaskType::AskBot, "botuser", [&] {
                busy_for(150ms);
                botDone.fetch_add(1, std::memory_order_relaxed);
            });
            if (r == SubmitResult::RejectedBusy) botBusy.fetch_add(1, std::memory_order_relaxed);
            busy_for(5ms);
        }
    });

    // Normal chat traffic at a steady rate throughout the flood.
    std::thread chat([&] {
        for (int i = 0; i < chatMsgs; ++i) {
            auto t0 = Clock::now();
            s.submit(TaskType::SendMessage, "alice", [&, t0] {
                busy_for(2ms);           // a broadcast is short
                double ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
                std::lock_guard<std::mutex> lock(m);
                chatLatency.push_back(ms);
            });
            busy_for(10ms);
        }
    });

    flood.join();
    chat.join();
    busy_for(400ms);     // let the tail drain
    s.stop();

    FloodResult r;
    r.botDone = botDone.load();
    r.botBusy = botBusy.load();
    {
        std::lock_guard<std::mutex> lock(m);
        r.chatDone = chatLatency.size();
        if (!chatLatency.empty()) {
            std::sort(chatLatency.begin(), chatLatency.end());
            double sum = 0;
            for (double x : chatLatency) sum += x;
            r.chatAvgMs = sum / static_cast<double>(chatLatency.size());
            r.chatP50Ms = chatLatency[chatLatency.size() * 50 / 100];
            r.chatP95Ms = chatLatency[chatLatency.size() * 95 / 100];
            r.chatMaxMs = chatLatency.back();
        }
    }
    return r;
}

static void test_flood(bool writeCsv) {
    std::cout << "\nTest 5: bot flood vs chat latency (the Step 6 experiment)\n";

    const int chatMsgs = 120, botMsgs = 120;
    FloodResult split  = flood_experiment(false, chatMsgs, botMsgs);
    FloodResult shared = flood_experiment(true,  chatMsgs, botMsgs);

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  design              chat avg   chat p50   chat p95   chat max   chat done   bot done   BUSY\n";
    auto row = [&](const char* name, const FloodResult& r) {
        std::cout << "  " << std::left << std::setw(20) << name << std::right
                  << std::setw(8) << r.chatAvgMs << "ms"
                  << std::setw(9) << r.chatP50Ms << "ms"
                  << std::setw(9) << r.chatP95Ms << "ms"
                  << std::setw(9) << r.chatMaxMs << "ms"
                  << std::setw(11) << r.chatDone
                  << std::setw(11) << r.botDone
                  << std::setw(7) << r.botBusy << "\n";
    };
    row("Q0/Q1 split", split);
    row("single shared FIFO", shared);

    double factor = split.chatAvgMs > 0 ? shared.chatAvgMs / split.chatAvgMs : 0;
    std::cout << "  -> one shared queue makes chat " << factor
              << "x slower under the same bot flood\n";

    check(split.chatAvgMs < shared.chatAvgMs,
          "separate queues keep chat latency below the shared-queue design");

    if (writeCsv) {
        std::ofstream f("flood_experiment.csv");
        f << "design,chat_avg_ms,chat_p50_ms,chat_p95_ms,chat_max_ms,chat_done,bot_done,bot_busy\n"
          << "split," << split.chatAvgMs << "," << split.chatP50Ms << "," << split.chatP95Ms
          << "," << split.chatMaxMs << "," << split.chatDone << "," << split.botDone
          << "," << split.botBusy << "\n"
          << "shared," << shared.chatAvgMs << "," << shared.chatP50Ms << "," << shared.chatP95Ms
          << "," << shared.chatMaxMs << "," << shared.chatDone << "," << shared.botDone
          << "," << shared.botBusy << "\n";
        std::cout << "  wrote flood_experiment.csv\n";
    }
}

int main(int argc, char** argv) {
    bool csv = false;
    for (int i = 1; i < argc; ++i)
        if (std::string(argv[i]) == "--csv") csv = true;

    std::cout << "Scheduler tests (Step 6)\n========================\n";
    test_sjf_order();
    test_aging_prevents_starvation();
    test_backpressure();
    test_demotion();
    test_flood(csv);

    std::cout << "\n" << (g_failures == 0 ? "ALL TESTS PASSED" : "FAILURES: " + std::to_string(g_failures))
              << "\n";
    return g_failures == 0 ? 0 : 1;
}
