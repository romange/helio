// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "util/fibers/fibers.h"

#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <arpa/inet.h>
#include <gmock/gmock.h>

#include <algorithm>
#include <atomic>
#include <boost/intrusive/slist.hpp>
#include <condition_variable>
#include <functional>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <type_traits>

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "base/mpmc_bounded_queue.h"
#include "base/spinlock.h"
#include "util/fibers/detail/fiber_interface.h"
#include "util/fibers/detail/scheduler.h"
#include "util/fibers/detail/wait_queue.h"
#include "util/fibers/dns_resolve.h"
#include "util/fibers/epoll_proactor.h"
#include "util/fibers/fiber_file.h"
#include "util/fibers/fiberqueue_threadpool.h"
#include "util/fibers/future.h"
#include "util/fibers/park.h"
#include "util/fibers/pool.h"
#include "util/fibers/simple_channel.h"
#include "util/fibers/spinlock.h"
#include "util/fibers/synchronization.h"
#include "util/proactor_local.h"

#if defined(__linux__) || defined(__FreeBSD__)
#include <sched.h>

ABSL_DECLARE_FLAG(std::string, proactor_tail_cpus);
#endif

#ifdef __linux__
#include <poll.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>

#include "util/fibers/uring_proactor.h"

// older linux systems do not expose this system call so we wrap it in our own function.
int my_gettid() {
  return syscall(SYS_gettid);
}

#endif

#if defined(__FreeBSD__)
#include <pthread_np.h>
#endif

using namespace std;
using absl::StrCat;
using namespace testing;

namespace util {
namespace fb2 {

#if defined(__FreeBSD__)

int my_gettid() {
  return pthread_getthreadid_np();
}

#endif

#if defined(__APPLE__)

unsigned my_gettid() {
  uint64_t tid;
  pthread_threadid_np(NULL, &tid);
  return tid;
}

#endif

constexpr uint32_t kRingDepth = 16;

// Death-test children are re-executed and filtered to one test, so the style must be set before
// any test runs. Otherwise a child may not see the style set by its parent and fork again.
class ThreadsafeDeathTestEnv : public testing::Environment {
 public:
  void SetUp() final {
    testing::FLAGS_gtest_death_test_style = "threadsafe";
  }
};

testing::Environment* const kThreadsafeDeathTestEnv =
    testing::AddGlobalTestEnvironment(new ThreadsafeDeathTestEnv);

class FiberTest : public testing::Test {};

template <typename Range> void JoinFibers(Range& fibers) {
  for (auto& fb : fibers)
    fb.Join();
}

TEST_F(FiberTest, DnsResolveImmediateCompletion) {
  static const bool initialized = [] {
    InitDnsResolver(100);
    return true;
  }();
  (void)initialized;

  EXPECT_EQ(DnsResolve("192.0.2.1").value(), boost::asio::ip::make_address("192.0.2.1"));
  EXPECT_EQ(DnsResolve("2001:db8::1234").value(), boost::asio::ip::make_address("2001:db8::1234"));
  char dest_ip[INET6_ADDRSTRLEN] = {};
  EXPECT_FALSE(DnsResolve("127.0.0.1", dest_ip));
  EXPECT_STREQ("127.0.0.1", dest_ip);
  EXPECT_FALSE(DnsResolve("::1", dest_ip));
  EXPECT_STREQ("::1", dest_ip);

  // c-ares rejects .onion names synchronously without accessing the network.
  EXPECT_EQ(make_error_code(errc::address_not_available), DnsResolve("test.onion", dest_ip));
  EXPECT_STREQ("::1", dest_ip);
}

struct ProactorThread {
  std::unique_ptr<ProactorBase> proactor;
  std::thread proactor_thread;
  Done init_done;

  ProactorThread(unsigned index, ProactorBase::Kind kind);

  ~ProactorThread() {
    LOG(INFO) << "Stopping proactor thread";
    proactor->Stop();
    proactor_thread.join();
    proactor.reset();
  }

  ProactorBase* get() {
    return proactor.get();
  }
};

ProactorThread::ProactorThread(unsigned index, ProactorBase::Kind kind) {
  switch (kind) {
    case ProactorBase::Kind::EPOLL:
      proactor.reset(new EpollProactor);
      break;
    case ProactorBase::Kind::IOURING:
#ifdef __linux__
      proactor.reset(new UringProactor);
#else
      LOG(FATAL) << "IOUring is not supported on this platform";
#endif
      break;
  }

  proactor_thread = thread{[this, kind, index] {
    switch (kind) {
      case ProactorBase::Kind::EPOLL:
        static_cast<EpollProactor*>(proactor.get())->Init(index);
        break;
      case ProactorBase::Kind::IOURING:
#ifdef __linux__
        static_cast<UringProactor*>(proactor.get())->Init(index, kRingDepth);
#endif
        break;
    }

    init_done.Notify();
    proactor->Run();
  }};

  init_done.Wait();
}

static auto MakeProactorThreads(unsigned count, ProactorBase::Kind kind) {
  vector<unique_ptr<ProactorThread>> threads;
  threads.reserve(count);
  for (unsigned i = 0; i < count; ++i)
    threads.push_back(make_unique<ProactorThread>(i, kind));
  return threads;
}

constexpr ProactorBase::Kind kBackends[] = {
    ProactorBase::EPOLL,
#ifdef __linux__
    ProactorBase::IOURING,
#endif
};

static string BackendName(const TestParamInfo<ProactorBase::Kind>& info) {
  return info.param == ProactorBase::EPOLL ? "epoll" : "uring";
}

class ProactorTest : public testing::TestWithParam<ProactorBase::Kind> {
 protected:
  ProactorBase* proactor() {
    return proactor_th_.get();
  }

 private:
  ProactorThread proactor_th_{0, GetParam()};
};

INSTANTIATE_TEST_SUITE_P(Engines, ProactorTest, testing::ValuesIn(kBackends), BackendName);

struct SlistMember {
  boost::intrusive::slist_member_hook<boost::intrusive::link_mode<boost::intrusive::safe_link>>
      hook;
};

using TestSlist = boost::intrusive::slist<
    SlistMember,
    boost::intrusive::member_hook<SlistMember, decltype(SlistMember::hook), &SlistMember::hook>,
    boost::intrusive::constant_time_size<false>, boost::intrusive::cache_last<true>>;

TEST_F(FiberTest, SListSafe) {
  TestSlist queue;
  SlistMember m1;
  TestSlist::iterator it = TestSlist::s_iterator_to(m1);
  ASSERT_FALSE(m1.hook.is_linked());
  // queue.erase(it); <- infinite loop since the item is not there.
  queue.push_front(m1);
  ASSERT_TRUE(m1.hook.is_linked());
  queue.erase(it);
  ASSERT_TRUE(queue.empty());
  queue.push_front(m1);
  ASSERT_FALSE(queue.empty());
  queue.pop_front();
}

// Each proactor owns a main and dispatcher fiber. Verify that their names include the pool index
// so while debugging we can distinguish easily - otherwise identical fibers across proactor
// threads. Also ensure the legacy unqualified names are not used on proactor threads.
TEST_F(FiberTest, FiberNamesIncludeProactorIndex) {
  constexpr unsigned kNumProactors = 4;
  auto proactor_threads = MakeProactorThreads(kNumProactors, ProactorBase::EPOLL);
  vector<string> fiber_names;

  for (const auto& proactor_thread : proactor_threads) {
    proactor_thread->get()->Await([&] {
      detail::ExecuteOnAllFiberStacks(
          [&](detail::FiberInterface* fiber) { fiber_names.emplace_back(fiber->name()); });
    });
  }

  for (unsigned index = 0; index < kNumProactors; ++index) {
    EXPECT_EQ(1, std::count(fiber_names.begin(), fiber_names.end(), StrCat("main_p", index)));
    EXPECT_EQ(1, std::count(fiber_names.begin(), fiber_names.end(), StrCat("_dispatch_p", index)));
  }

  EXPECT_EQ(0, std::count(fiber_names.begin(), fiber_names.end(), "main"));
  EXPECT_EQ(0, std::count(fiber_names.begin(), fiber_names.end(), "_dispatch"));
}

TEST_F(FiberTest, Basic) {
  int run = 0;
  uint64_t epoch = FiberSwitchEpoch();

  // We could preempt before in the previous tests, so it may be > 0.
  uint64_t preempt_cnt_start = ThisFiber::GetPreemptCount();
  Fiber fb1("test1", [&] { ++run; });
  Fiber fb2("test2", [&] { ++run; });
  EXPECT_EQ(epoch, FiberSwitchEpoch());
  EXPECT_EQ(64 * 1024 * 2, WorkerFibersStackSize());  // 2 fibers, 64k each
  EXPECT_EQ(2, WorkerFibersCount());

  fb1.Join();
  EXPECT_EQ(preempt_cnt_start + 1, ThisFiber::GetPreemptCount());
  fb2.Join();
  EXPECT_GE(GetFiberRunSeq(), 5);

  // Second join does not preempt because fb2 finished running before.
  EXPECT_EQ(preempt_cnt_start + 1, ThisFiber::GetPreemptCount());

  EXPECT_EQ(0, WorkerFibersCount());
  EXPECT_EQ(0, WorkerFibersStackSize());

  EXPECT_EQ(2, run);
  EXPECT_LT(epoch, FiberSwitchEpoch());

  Fiber fb3("test3", [](int i) {}, 1);
  fb3.Join();
  EXPECT_EQ(preempt_cnt_start + 2, ThisFiber::GetPreemptCount());
}

namespace {

class OnIdleTestProactor : public EpollProactor {
 public:
  using ProactorBase::IdleEnd;
  using ProactorBase::RunOnIdleTasks;

  size_t OnIdleCapacity() const {
    return on_idle_arr_.capacity();
  }
};

void RunIdleTest(absl::FunctionRef<void(OnIdleTestProactor&)> test) {
  OnIdleTestProactor proactor;
  thread runner([&] {
    proactor.Init(0);
    proactor.DispatchBrief([&] {
      test(proactor);
      proactor.Stop();
    });
    proactor.Run();
  });
  runner.join();
}

void SpinForUsec(uint64_t usec) {
  uint64_t start = base::CycleClock::Now();
  uint64_t cycles = base::CycleClock::FromUsec(usec);
  while (base::CycleClock::Now() - start < cycles) {
  }
}

std::vector<FiberSwitchHookEvent> switch_hook_events;

void RecordSwitchHookEvent(FiberSwitchHookEvent event) noexcept {
  switch_hook_events.push_back(event);
}

uint64_t suspend_hook_end_cycles = 0;

void DelaySuspendHook(FiberSwitchHookEvent event) noexcept {
  if (event == FiberSwitchHookEvent::SUSPEND) {
    SpinForUsec(100);
    suspend_hook_end_cycles = base::CycleClock::Now();
  }
}

}  // namespace

TEST_F(FiberTest, SwitchHook) {
  switch_hook_events.clear();
  Fiber fb("switch-hook", [&] {
    const FiberSwitchHook original = ThisFiber::SetSwitchHook({RecordSwitchHookEvent});
    EXPECT_FALSE(original);

    ThisFiber::Yield();

    FiberSwitchHook installed = ThisFiber::SetSwitchHook(original);
    EXPECT_EQ(RecordSwitchHookEvent, installed.callback);
  });

  fb.Join();

  ASSERT_EQ(2u, switch_hook_events.size());
  EXPECT_EQ(FiberSwitchHookEvent::SUSPEND, switch_hook_events[0]);
  EXPECT_EQ(FiberSwitchHookEvent::RESUME, switch_hook_events[1]);
}

TEST_F(FiberTest, SuspendHookRuntimeStaysWithOutgoingFiber) {
  suspend_hook_end_cycles = 0;
  Fiber yielding("switch-hook", [] {
    auto original = ThisFiber::SetSwitchHook({DelaySuspendHook});
    ThisFiber::Yield();
    ThisFiber::SetSwitchHook(original);
  });
  Fiber next("next", [] {
    ASSERT_NE(suspend_hook_end_cycles, 0u);
    uint64_t runtime = detail::FiberActive()->GetRunningTimeCycles();
    uint64_t now = base::CycleClock::Now();
    EXPECT_LE(runtime, now - suspend_hook_end_cycles);
  });
  yielding.Join();
  next.Join();
}

TEST_F(FiberTest, OnIdleRunStats) {
  RunIdleTest([](OnIdleTestProactor& proactor) {
    unsigned calls = 0;
    string task_name(80, 'x');
    proactor.AddOnIdleTask(
        [&] {
          if (++calls == 3) {
            SpinForUsec(2000);
            return -1;
          }
          return int(ProactorBase::kOnIdleMaxLevel);
        },
        task_name);

    EXPECT_TRUE(proactor.RunOnIdleTasks());
    EXPECT_TRUE(proactor.RunOnIdleTasks());
    const auto& stats = detail::GetOnIdleRunStats();
    EXPECT_EQ(2, stats.calls);
    EXPECT_EQ(stats.slow_calls == 0, stats.worst_task.empty());
    EXPECT_FALSE(proactor.RunOnIdleTasks());
    EXPECT_FALSE(proactor.RunOnIdleTasks());

    EXPECT_EQ(3, stats.calls);
    EXPECT_GE(stats.slow_calls, 1);
    EXPECT_GE(stats.max_cycles, base::CycleClock::FromUsec(2000));
    EXPECT_GE(stats.cycles, stats.max_cycles);
    EXPECT_EQ(task_name, stats.worst_task);

    auto expect_reset = [&] {
      EXPECT_EQ(0, stats.calls);
      EXPECT_EQ(0, stats.cycles);
      EXPECT_EQ(0, stats.max_cycles);
      EXPECT_EQ(0, stats.slow_calls);
      EXPECT_TRUE(stats.worst_task.empty());
    };
    proactor.IdleEnd(base::CycleClock::Now());
    expect_reset();

    // Dispatching a worker resets the stats when the dispatcher resumes.
    proactor.AddOnIdleTask(
        [] {
          SpinForUsec(2000);
          return int(ProactorBase::kOnIdleMaxLevel);
        },
        "repeated-idle");
    EXPECT_TRUE(proactor.RunOnIdleTasks());
    EXPECT_TRUE(proactor.RunOnIdleTasks());
    EXPECT_EQ(2, stats.calls);

    Fiber(Launch::dispatch, "idle-stats-worker", [] {
      EXPECT_EQ(2, detail::GetOnIdleRunStats().calls);
    }).Join();

    expect_reset();

    EXPECT_TRUE(proactor.RunOnIdleTasks());
    EXPECT_EQ(1, stats.calls);
    proactor.IdleEnd(base::CycleClock::Now());
    expect_reset();

    EXPECT_TRUE(proactor.RunOnIdleTasks());
    EXPECT_EQ(1, stats.calls);
    EXPECT_TRUE(proactor.RemoveOnIdleTask(0));
  });
}

TEST_F(FiberTest, OnIdleCallbackCanGrowRegistry) {
  RunIdleTest([](OnIdleTestProactor& proactor) {
    vector<uint32_t> added;
    string task_name(80, 'g');
    uint32_t id = proactor.AddOnIdleTask(
        [&] {
          auto* current = &proactor;
          auto* ids = &added;
          size_t capacity = current->OnIdleCapacity();
          for (size_t i = 0; i < capacity; ++i) {
            ids->push_back(current->AddOnIdleTask([] { return -1; }));
          }
          SpinForUsec(2000);
          return int(ProactorBase::kOnIdleMaxLevel);
        },
        task_name);

    EXPECT_TRUE(proactor.RunOnIdleTasks());
    EXPECT_EQ(1, detail::GetOnIdleRunStats().calls);
    EXPECT_EQ(task_name, detail::GetOnIdleRunStats().worst_task);
    EXPECT_TRUE(proactor.RemoveOnIdleTask(id));
    for (uint32_t added_id : added)
      EXPECT_TRUE(proactor.RemoveOnIdleTask(added_id));
    EXPECT_FALSE(proactor.RunOnIdleTasks());
  });
}

TEST_F(FiberTest, OnIdleCallbackCanRemoveItself) {
  for (bool replace : {false, true}) {
    RunIdleTest([replace](OnIdleTestProactor& proactor) {
      SCOPED_TRACE(replace);
      unsigned replacement_calls = 0;
      uint32_t replacement_id = UINT32_MAX;
      proactor.AddOnIdleTask(
          [&] {
            // Removing the callback destroys its captures.
            auto* current = &proactor;
            auto* calls = &replacement_calls;
            auto* id = &replacement_id;
            bool add_replacement = replace;
            SpinForUsec(2000);
            EXPECT_TRUE(current->RemoveOnIdleTask(0));
            if (!add_replacement)
              return int(ProactorBase::kOnIdleMaxLevel);
            *id = current->AddOnIdleTask([calls] {
              ++*calls;
              return -1;
            });
            return -1;
          },
          string(80, 'o'));

      EXPECT_EQ(replace, proactor.RunOnIdleTasks());
      const auto& stats = detail::GetOnIdleRunStats();
      EXPECT_EQ(1, stats.calls);
      EXPECT_EQ(1, stats.slow_calls);
      EXPECT_GE(stats.max_cycles, base::CycleClock::FromUsec(2000));
      EXPECT_TRUE(stats.worst_task.empty());
      EXPECT_EQ(0, replacement_calls);

      EXPECT_FALSE(proactor.RunOnIdleTasks());
      if (replace) {
        EXPECT_EQ(0, replacement_id);
        EXPECT_EQ(1, replacement_calls);
        EXPECT_EQ(2, stats.calls);
        EXPECT_FALSE(proactor.RunOnIdleTasks());
      }
    });
  }
}

TEST_F(FiberTest, Stack) {
  Fiber fb1, fb2;
  {
    uint64_t val1 = 42;
    uint64_t arg1 = 43;
    auto cb1 = [val1](uint64_t arg) {
      ASSERT_EQ(val1, 42);
      ASSERT_EQ(arg, 43);
    };

    fb1 = Fiber(Launch::post, "test1", cb1, arg1);
  }

  {
    uint64_t val = 142;
    auto cb1 = [val](uint64_t arg) {
      EXPECT_EQ(val, 142);
      EXPECT_EQ(arg, 143);
    };

    fb2 = Fiber(Launch::post, "test2", cb1, 143);
  }
  fb1.Join();
  fb2.Join();

  // Test with moveable only arguments.
  unique_ptr<int> pass(new int(42));
  Fiber("test3", [](unique_ptr<int> p) { EXPECT_EQ(42, *p); }, std::move(pass)).Detach();
}

// With to_front, the woken fiber is queued ahead of a fiber that is already ready.
TEST_F(FiberTest, ActivateOtherToFront) {
  detail::FiberInterface* sleeper = nullptr;
  string order;
  Fiber fb1(Launch::dispatch, "sleeper", [&] {
    sleeper = detail::FiberActive();
    ThisFiber::SleepFor(1h);
    order += '1';
  });
  Fiber fb2("ready", [&] { order += '2'; });
  detail::FiberActive()->ActivateOther(sleeper, true);
  fb1.Join();
  fb2.Join();
  EXPECT_EQ("12", order);
}

TEST_F(FiberTest, Remote) {
  Fiber fb1;
  mutex mu;
  condition_variable cnd;
  bool set = false;
  std::thread t1([&] {
    fb1 = Fiber("test1", [] { LOG(INFO) << "test1 run"; });
    ThisFiber::Yield();
    {
      unique_lock lk(mu);
      set = true;
      cnd.notify_one();
      LOG(INFO) << "set signaled";
    }
    this_thread::sleep_for(10ms);
    LOG(INFO) << "tb1 exiting";
  });

  unique_lock lk(mu);
  cnd.wait(lk, [&] { return set; });
  LOG(INFO) << "set = true";
  fb1.Join();
  LOG(INFO) << "fb1 joined";
  t1.join();
}

// A fiber woken from another thread waits for the dispatcher's turn to be queued. With
// poll_min_cycles, the first fiber that switches out after the interval ends the round, so it is
// queued ahead of fibers launched later.
TEST_F(FiberTest, RemoteWakeCheckInterval) {
  detail::Scheduler* sched = detail::FiberActive()->scheduler();
  absl::Cleanup restore = [sched, prev = sched->config().poll_min_cycles] {
    sched->UpdateConfig(&detail::Scheduler::Config::poll_min_cycles, prev);
  };

  for (uint64_t cycles : {uint64_t{0}, base::CycleClock::FromUsec(1), uint64_t{UINT64_MAX}}) {
    sched->UpdateConfig(&detail::Scheduler::Config::poll_min_cycles, cycles);
    string order;
    detail::FiberInterface* sleeper = nullptr;
    Fiber fb_sleeper("sleeper", [&] {
      sleeper = detail::FiberActive();
      ThisFiber::SleepFor(1h);
      order += 's';
    });

    // Resume from the sleep queue, so the dispatcher starts a round with only this fiber ready
    // and queues itself behind it. f1 and f2 are then queued behind the dispatcher.
    ThisFiber::SleepFor(1ms);
    ASSERT_TRUE(sleeper);
    Fiber fb3;
    Fiber fb1("f1", [&] {
      thread([&] { detail::FiberActive()->ActivateOther(sleeper); }).join();
      uint64_t start = base::CycleClock::Now();
      while (base::CycleClock::Now() - start < base::CycleClock::FromUsec(20)) {
      }
      order += '1';
    });
    Fiber fb2("f2", [&] {
      order += '2';
      fb3 = Fiber("f3", [&] { order += '3'; });
    });

    fb_sleeper.Join();
    fb1.Join();
    fb2.Join();
    fb3.Join();
    EXPECT_EQ(cycles == base::CycleClock::FromUsec(1) ? "12s3" : "123s", order) << cycles;
  }
}

static void BM_FiberYieldRing(benchmark::State& state) {
  bool stop = false;
  vector<Fiber> fibers;
  for (int64_t i = 1; i < state.range(0); ++i) {
    fibers.emplace_back([&] {
      while (!stop)
        ThisFiber::Yield();
    });
  }
  ThisFiber::Yield();

  uint64_t before = FiberSwitchEpoch();
  for (auto _ : state)
    ThisFiber::Yield();
  uint64_t switches = FiberSwitchEpoch() - before;

  stop = true;
  JoinFibers(fibers);
  state.counters["switches"] = benchmark::Counter(switches, benchmark::Counter::kIsRate);
  state.SetItemsProcessed(state.iterations() * state.range(0));
}
BENCHMARK(BM_FiberYieldRing)->Arg(2)->Arg(64)->UseRealTime();

// Measures response handoff latency, including responses observed without suspending.
static void BM_FiberRemoteWake(benchmark::State& state) {
  EventCount request_ec, response_ec;
  atomic<uint64_t> requested{0}, completed{0};
  uint64_t wake_cycles = 0;
  atomic<bool> stop{false};
  thread peer([&] {
    uint64_t seen = 0;
    while (true) {
      request_ec.await([&] { return stop.load() || requested.load() != seen; });
      if (stop.load())
        break;
      seen = requested.load();
      wake_cycles = base::CycleClock::Now();
      completed.store(seen, memory_order_release);
      response_ec.notify();
    }
  });

  bool load_stop = false;
  vector<Fiber> fibers;
  for (int64_t i = 0; i < state.range(0); ++i) {
    fibers.emplace_back([&] {
      while (!load_stop)
        ThisFiber::Yield();
    });
  }
  for (auto _ : state) {
    uint64_t sequence = requested.fetch_add(1) + 1;
    request_ec.notify();
    response_ec.await([&] { return completed.load(memory_order_acquire) == sequence; });
    uint64_t elapsed = base::CycleClock::Now() - wake_cycles;
    state.SetIterationTime(double(elapsed) / base::CycleClock::Frequency());
  }

  stop.store(true);
  request_ec.notify();
  peer.join();
  load_stop = true;
  JoinFibers(fibers);
}
BENCHMARK(BM_FiberRemoteWake)->Arg(64)->Arg(256)->UseManualTime();

TEST_F(FiberTest, Dispatch) {
  int val1 = 0, val2 = 0;

  Fiber fb2;

  Fiber fb1(Launch::dispatch, "test1", [&] {
    val1 = 1;
    fb2 = Fiber(Launch::dispatch, "test2", [&] { val2 = 1; });
    val1 = 2;
  });
  EXPECT_EQ(1, val1);
  EXPECT_EQ(1, val2);

  fb1.Join();
  EXPECT_EQ(2, val1);

  fb2.Join();
}

TEST_F(FiberTest, EventCount) {
  EventCount ec;
  bool signal = false;
  bool fb_exit = false;

  Fiber fb(Launch::dispatch, "fb", [&] {
    ec.await([&] { return signal; });
    fb_exit = true;
  });
  ec.notify();
  ThisFiber::Yield();

  EXPECT_FALSE(fb_exit);

  signal = true;
  ec.notify();
  fb.Join();

  EXPECT_EQ(std::cv_status::timeout,
            ec.await_until([] { return false; }, chrono::steady_clock::now() + 10ms));

  ASSERT_FALSE(detail::FiberActive()->sleep_hook.is_linked());
  signal = false;
  Fiber(Launch::post, "fb2", [&] {
    signal = true;
    ec.notify();
  }).Detach();
  auto next = chrono::steady_clock::now() + 1s;
  LOG(INFO) << "timeout at " << next.time_since_epoch().count();

  EXPECT_EQ(std::cv_status::no_timeout, ec.await_until([&] { return signal; }, next));
  signal = false;
  Fiber fb3(Launch::post, "fb3", [&] {
    signal = true;
    ThisFiber::SleepFor(2ms);
    ec.notify();
  });

  next = chrono::steady_clock::now();
  LOG(INFO) << "timeout at " << next.time_since_epoch().count();
  EXPECT_EQ(std::cv_status::timeout, ec.await_until([&] { return signal; }, next));
  fb3.Join();
}

TEST_F(FiberTest, EventCountWithLockFastPath) {
  struct CountingSpinLock : base::SpinLock {
    void unlock() {
      ++unlocks;
      base::SpinLock::unlock();
    }
    unsigned unlocks = 0;
  } mu;
  EventCount ec;
  unique_lock lk(mu);
  unsigned checks = 0;
  EXPECT_FALSE(ec.await(lk, [&] {
    EXPECT_TRUE(lk.owns_lock());
    ++checks;
    return true;
  }));
  EXPECT_TRUE(lk.owns_lock());
  EXPECT_EQ(checks, 1u);
  EXPECT_EQ(mu.unlocks, 0u);
}

TEST_F(FiberTest, EventCountWithLockParksAndRechecks) {
  base::SpinLock mu;
  EventCount ec;
  bool ready = false, finished = false;
  unsigned checks = 0;
  Fiber waiter(Launch::dispatch, "waiter", [&] {
    unique_lock lk(mu);
    EXPECT_TRUE(ec.await(lk, [&] {
      EXPECT_TRUE(lk.owns_lock());
      ++checks;
      return ready;
    }));
    EXPECT_TRUE(lk.owns_lock());
    finished = true;
  });
  EXPECT_FALSE(finished);
  ec.notify();
  ThisFiber::Yield();
  EXPECT_FALSE(finished);
  EXPECT_GE(checks, 2u);
  {
    lock_guard lk(mu);
    ready = true;
    ec.notify();
  }
  waiter.Join();
  EXPECT_TRUE(finished);
}

TEST_F(FiberTest, EventCountWithLockNotificationBeforeWait) {
  struct NotifyingSpinLock : base::SpinLock {
    explicit NotifyingSpinLock(EventCount* event) : event(event) {
    }
    void unlock() {
      base::SpinLock::unlock();
      if (!ready) {
        // Simulate a producer running after unlock but before EventCount::wait().
        lock_guard lk(static_cast<base::SpinLock&>(*this));
        ready = true;
        event->notify();
      }
    }
    EventCount* event;
    bool ready = false;
  };
  EventCount ec;
  NotifyingSpinLock mu(&ec);
  unique_lock lk(mu);
  EXPECT_FALSE(ec.await(lk, [&] {
    EXPECT_TRUE(lk.owns_lock());
    return mu.ready;
  }));
  EXPECT_TRUE(lk.owns_lock());
  EXPECT_TRUE(mu.ready);
}

TEST_F(FiberTest, EventCountWithLockThrowingCondition) {
  Mutex mu;
  EventCount ec;
  bool ready = false;
  Fiber producer(Launch::post, "producer", [&] {
    lock_guard lk(mu);
    ready = true;
    ec.notify();
  });
  {
    unique_lock lk(mu);
    EXPECT_THROW(ec.await(lk,
                          [&]() -> bool {
                            EXPECT_TRUE(lk.owns_lock());
                            if (ready) {
                              throw 42;
                            }
                            return false;
                          }),
                 int);
    EXPECT_TRUE(lk.owns_lock());
    EXPECT_FALSE(ec.notify());
    EXPECT_FALSE(ec.await(lk, [&] { return ready; }));
  }
  producer.Join();
}

// Producers on other threads take turns handing items to a consumer that waits under a shared
// spinlock. Each item is produced only after the previous one is consumed, so every notification
// is needed and a lost wakeup hangs the test. Producers spin on the lock to race with the
// consumer's unlock-to-wait window.
TEST_F(FiberTest, EventCountWithLockMT) {
  constexpr unsigned kNumProducers = 2, kNumItems = 20000;
  base::SpinLock mu;
  EventCount ec;
  unsigned produced = 0, consumed = 0;  // guarded by mu

  array<thread, kNumProducers> producers;
  for (unsigned p = 0; p < kNumProducers; ++p) {
    producers[p] = thread([&, p] {
      Fiber fb("producer", [&] {
        for (unsigned i = p; i < kNumItems; i += kNumProducers) {
          unique_lock lk(mu);
          while (consumed != i) {
            lk.unlock();
            lk.lock();
          }
          produced = i + 1;
          // Alternate between notifying under the lock and after releasing it.
          if (i % 2)
            lk.unlock();
          ec.notify();
        }
      });
      fb.Join();
    });
  }

  unsigned preempts = 0;
  {
    unique_lock lk(mu);
    for (unsigned i = 0; i < kNumItems; ++i) {
      preempts += ec.await(lk, [&] {
        EXPECT_TRUE(lk.owns_lock());
        return produced == i + 1;
      });
      consumed = i + 1;
    }
  }

  for (auto& th : producers) {
    th.join();
  }
  EXPECT_EQ(produced, kNumItems);
  LOG(INFO) << "Preempts: " << preempts;
}

TEST_F(FiberTest, EventCountMT) {
  EventCount ec1, ec2;
  atomic_uint32_t cnt{0}, gate{0};
  constexpr unsigned kNumIters = 1000;

  array<thread, 5> threads;
  for (auto& th : threads) {
    th = thread([&] {
      Fiber fb2("producer", [&] {
        for (unsigned i = 0; i < kNumIters; ++i) {
          ec2.await([&] { return gate.load(memory_order_relaxed) == i; });
          ThisFiber::SleepFor(1us);
          if (cnt.fetch_add(1, memory_order_relaxed) == threads.size() - 1)
            ec1.notify();
        }
      });
      fb2.Join();
    });
  }

  unsigned preempts = 0;

  Fiber fb(Launch::dispatch, "fb1", [&] {
    for (unsigned i = 0; i < kNumIters; ++i) {
      gate.store(i, memory_order_release);
      ec2.notifyAll();

      preempts += ec1.await([&] { return cnt.load(memory_order_relaxed) == threads.size(); });
      cnt.store(0, memory_order_relaxed);
    }
  });

  fb.Join();
  for (auto& th : threads) {
    th.join();
  }
  LOG(INFO) << "Preempts: " << preempts;
}

// Readers enter while a writer waits, so the writer runs only after all readers leave.
template <typename SharedMutexT> void TestReaderPreference() {
  SharedMutexT mu;
  vector<unsigned> order;
  mu.lock_shared();

  Fiber writer(Launch::dispatch, "writer", [&] {
    lock_guard lk(mu);
    order.push_back(1);
  });
  Fiber reader(Launch::dispatch, "reader", [&] {
    shared_lock lk(mu);
    order.push_back(2);
  });
  EXPECT_THAT(order, ElementsAre(2));
  {
    shared_lock lk(mu, try_to_lock);
    EXPECT_TRUE(lk.owns_lock());
  }

  mu.unlock_shared();
  writer.Join();
  reader.Join();
  EXPECT_THAT(order, ElementsAre(2, 1));
}

// An active writer blocks readers, and readers that hold the mutex block a writer.
template <typename SharedMutexT> void TestWriterBlocksReaders() {
  SharedMutexT mu;
  EventCount ec;
  bool release_readers = false;
  unsigned entered = 0;
  bool writer_entered = false;
  auto read = [&] {
    shared_lock lk(mu);
    ++entered;
    ec.await([&] { return release_readers; });
  };

  mu.lock();
  Fiber reader1(Launch::dispatch, "reader1", read);
  Fiber reader2(Launch::dispatch, "reader2", read);
  EXPECT_EQ(entered, 0u);
  {
    shared_lock lk(mu, try_to_lock);
    EXPECT_FALSE(lk.owns_lock());
  }

  mu.unlock();
  ThisFiber::Yield();
  EXPECT_EQ(entered, 2u);

  Fiber writer(Launch::dispatch, "writer", [&] {
    lock_guard lk(mu);
    writer_entered = true;
  });
  EXPECT_FALSE(writer_entered);

  release_readers = true;
  ec.notifyAll();
  reader1.Join();
  reader2.Join();
  writer.Join();
  EXPECT_TRUE(writer_entered);
}

// Runs readers and writers concurrently on `num_threads` threads, or on the calling thread if 0.
template <typename SharedMutexT> void TestSharedMutexStress(unsigned num_threads) {
  SharedMutexT mu;
  unsigned counter = 0;
  unsigned complement = ~counter;
  constexpr unsigned kIterations = 1000;
  constexpr unsigned kPairs = 4;

  auto run_pair = [&](Launch launch) {
    Fiber writer(launch, "writer", [&] {
      for (unsigned i = 0; i < kIterations; ++i) {
        lock_guard lk(mu);
        ++counter;
        ThisFiber::Yield();
        complement = ~counter;
      }
    });
    Fiber reader(launch, "reader", [&] {
      for (unsigned i = 0; i < kIterations; ++i) {
        shared_lock lk(mu);
        unsigned value = counter;
        ThisFiber::Yield();
        EXPECT_EQ(counter, value);
        EXPECT_EQ(complement, ~value);
      }
    });
    return pair{std::move(writer), std::move(reader)};
  };

  if (num_threads == 0) {
    vector<pair<Fiber, Fiber>> fibers;
    for (unsigned i = 0; i < kPairs; ++i) {
      fibers.push_back(run_pair(Launch::post));
    }
    for (auto& [writer, reader] : fibers) {
      writer.Join();
      reader.Join();
    }
    EXPECT_EQ(counter, kPairs * kIterations);
    return;
  }

  vector<thread> threads(num_threads);
  for (auto& th : threads) {
    th = thread([&] {
      auto [writer, reader] = run_pair(Launch::post);
      writer.Join();
      reader.Join();
    });
  }
  for (auto& th : threads) {
    th.join();
  }
  EXPECT_EQ(counter, num_threads * kIterations);
}

TEST_F(FiberTest, SharedMutex) {
  TestReaderPreference<SharedMutex>();
  TestWriterBlocksReaders<SharedMutex>();
  TestSharedMutexStress<SharedMutex>(0);
  TestSharedMutexStress<SharedMutex>(4);
}

TEST_F(FiberTest, LocalSharedMutex) {
  TestReaderPreference<LocalSharedMutex>();
  TestWriterBlocksReaders<LocalSharedMutex>();
  TestSharedMutexStress<LocalSharedMutex>(0);
}

TEST_F(FiberTest, BarrierCompletesBeforeReleasingWaiters) {
  Barrier barrier(2);
  Fiber first(Launch::dispatch, "first", [&] { EXPECT_FALSE(barrier.Wait()); });
  EXPECT_TRUE(barrier.Wait());
  first.Join();

  bool completed = false;
  Fiber peer(Launch::dispatch, "peer", [&] {
    EXPECT_TRUE(barrier.ArriveAndWait([] { ADD_FAILURE(); }));
    EXPECT_TRUE(completed);
  });
  EXPECT_TRUE(barrier.ArriveAndWait([&] {
    ThisFiber::Yield();
    completed = true;
  }));

  // Cancellation cannot revoke success for a peer still waking up from this cycle.
  barrier.Cancel();
  peer.Join();
  EXPECT_FALSE(barrier.ArriveAndWait([] { ADD_FAILURE(); }));
}

TEST_F(FiberTest, BarrierCancelWakesWaitersAndRejectsLaterArrivals) {
  Barrier barrier(2);
  Fiber peer(Launch::dispatch, "peer",
             [&] { EXPECT_FALSE(barrier.ArriveAndWait([] { ADD_FAILURE(); })); });
  barrier.Cancel();
  peer.Join();
  EXPECT_FALSE(barrier.Wait());
  EXPECT_FALSE(barrier.ArriveAndWait([] { ADD_FAILURE(); }));
}

TEST_F(FiberTest, BarrierBreaksWhenCompletionThrows) {
  Barrier barrier(2);
  Fiber peer(Launch::dispatch, "peer",
             [&] { EXPECT_FALSE(barrier.ArriveAndWait([] { ADD_FAILURE(); })); });
  EXPECT_THROW(std::ignore = barrier.ArriveAndWait([] { throw 42; }), int);
  peer.Join();
  EXPECT_FALSE(barrier.ArriveAndWait([] { ADD_FAILURE(); }));
}

TEST_F(FiberTest, Future) {
  Future<int> fut;

  Fiber fb("fb3", [fut]() mutable { EXPECT_EQ(42, fut.Get()); });
  fut.Resolve(42);

  fb.Join();
}

// Test Subscribe() method of blocking counter to run a generic callback
// instead of waking up a fiber when the counter reaches zero
TEST_F(FiberTest, TestCounterSubscribe) {
  atomic_bool done = false;
  EventCount done_ec{};
  auto unblock_done = [&done, &done_ec] {
    done.store(true, memory_order_relaxed);
    done_ec.notify();
  };

  // Actionable waiter that unblocks the `done` ec above
  detail::Waiter waiter{unblock_done};

  // Subscribe to counter, it should trigger the action
  BlockingCounter counter{10};
  auto key1 = counter->OnCompletion(&waiter);

  // Start decrement workers
  vector<thread> threads;
  for (size_t i = 0; i < 10; i++)
    threads.emplace_back([counter]() mutable { counter->Dec(); });

  // Wait for event to fire
  done_ec.await([&done] { return done.load(memory_order_relaxed); });
  key1.reset();
  for (auto& th : threads)
    th.join();

  // Now check empty doesn't register
  done.store(false, memory_order_relaxed);
  auto key2 = counter->OnCompletion(&waiter);
  EXPECT_FALSE(key2);

  // Check cancellation resolves
  done.store(false, memory_order_relaxed);
  counter->Start(3);
  auto key3 = counter->OnCompletion(&waiter);
  counter->Cancel();
  EXPECT_EQ(done.load(memory_order_relaxed), true);
}

#ifdef __linux__

TEST_F(FiberTest, AsyncEvent) {
  Done done;

  auto cb = [done](auto*, UringProactor::IoResult, uint32_t, uint32_t) mutable noexcept {
    done.Notify();
    LOG(INFO) << "notify";
  };

  ProactorThread pth(0, ProactorBase::IOURING);
  pth.get()->DispatchBrief(
      [up = reinterpret_cast<UringProactor*>(pth.proactor.get()), cb = std::move(cb)] {
        SubmitEntry se = up->GetSubmitEntry(std::move(cb));
        se.sqe()->opcode = IORING_OP_NOP;
        LOG(INFO) << "submit";
      });

  LOG(INFO) << "DispatchBrief";
  done.Wait();
}

// Once the CQ ring is full, the kernel ends a multishot poll and queues its last CQE without
// IORING_CQE_F_MORE. POLL_REMOVE then gets ENOENT, and no queued CQE may call back or re-arm.
TEST_F(FiberTest, EpollDelAfterKernelEndedPoll) {
  unsigned calls = 0;
  ProactorThread pth(0, ProactorBase::IOURING);
  auto* proactor = static_cast<UringProactor*>(pth.get());
  int efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  ASSERT_GE(efd, 0);

  proactor->Await([&] {
    auto cb = [&calls](uint32_t) { ++calls; };
    auto id = proactor->EpollAdd(efd, std::move(cb), POLLIN);
    ThisFiber::SleepFor(1ms);  // the dispatcher arms the poll

    // GetSubmitEntry submits a full SQ, which also runs the kernel task work, and this fiber does
    // not yield, so nothing is reaped. 2 * kRingDepth + 1 entries fill the CQ ring with NOPs.
    auto submit_nops = [proactor](unsigned count) {
      for (unsigned i = 0; i < count; ++i)
        proactor->GetSubmitEntry(nullptr).PrepNOP();
    };
    submit_nops(2 * kRingDepth + 1);

    // The poll can't post into the full ring, so the next submission makes the kernel end it.
    const uint64_t one = 1;
    ASSERT_EQ(write(efd, &one, sizeof(one)), static_cast<ssize_t>(sizeof(one)));
    submit_nops(kRingDepth);

    proactor->EpollDel(id);
    EXPECT_EQ(calls, 0u);

    ASSERT_EQ(write(efd, &one, sizeof(one)), static_cast<ssize_t>(sizeof(one)));
    ThisFiber::SleepFor(10ms);
    EXPECT_EQ(calls, 0u);
  });
  close(efd);
}

TEST_F(FiberTest, BoundedWorkSubmitsPending) {
  ProactorThread pth(0, ProactorBase::IOURING);
  auto* proactor = static_cast<UringProactor*>(pth.get());
  proactor->Await([&] {
    auto completed = make_shared<atomic_bool>(false);
    auto submitted = proactor->stats().uring_submit_sqes;
    proactor
        ->GetSubmitEntry([completed](auto*, int res, uint32_t, uint32_t) noexcept {
          completed->store(res == 0, memory_order_relaxed);
        })
        .PrepNOP();

    EXPECT_TRUE(proactor->RunBoundedWork(1));
    EXPECT_GT(proactor->stats().uring_submit_sqes, submitted);
    EXPECT_FALSE(completed->load(memory_order_relaxed));  // The flush used the one-item budget.

    auto deadline = chrono::steady_clock::now() + chrono::seconds(2);
    while (!completed->load(memory_order_relaxed) && chrono::steady_clock::now() < deadline)
      proactor->RunBoundedWork(1);
    EXPECT_TRUE(completed->load(memory_order_relaxed));
  });
}

TEST_F(FiberTest, SpinLockRunsWorkOnAcquiringProactor) {
  ProactorThread first(0, ProactorBase::IOURING);
  ProactorThread second(1, ProactorBase::IOURING);
  IoSpinLock lock;
  for (auto* base : {first.get(), second.get()}) {
    auto* proactor = static_cast<UringProactor*>(base);
    auto completed = make_shared<atomic_bool>(false);
    Done done;
    lock.lock();
    proactor->Dispatch([&lock, proactor, completed, done]() mutable {
      proactor
          ->GetSubmitEntry([completed](auto*, int res, uint32_t, uint32_t) noexcept {
            EXPECT_EQ(res, 0);
            completed->store(true, memory_order_relaxed);
          })
          .PrepNOP();
      auto epoch = FiberSwitchEpoch();
      {
        lock_guard guard(lock);
        EXPECT_EQ(FiberSwitchEpoch(), epoch);
        EXPECT_TRUE(completed->load(memory_order_relaxed));
      }
      done.Notify();
    });

    auto deadline = chrono::steady_clock::now() + chrono::seconds(2);
    while (!completed->load(memory_order_relaxed) && chrono::steady_clock::now() < deadline)
      ProactorBase::Pause();
    bool completed_while_locked = completed->load(memory_order_relaxed);
    lock.unlock();
    done.Wait();
    EXPECT_TRUE(completed_while_locked);
  }
}

TEST_F(FiberTest, FlushSubmissionsWithoutDispatcher) {
  ProactorThread pth(0, ProactorBase::IOURING);
  auto* proactor = static_cast<UringProactor*>(pth.get());
  proactor->Await([&] {
    auto* sched = detail::FiberActive()->scheduler();
    absl::Cleanup restore = [sched, prev = sched->config()] {
      sched->UpdateConfig(&detail::Scheduler::Config::poll_min_cycles, prev.poll_min_cycles);
      sched->UpdateConfig(&detail::Scheduler::Config::poll_max_cycles, prev.poll_max_cycles);
      sched->UpdateConfig(&detail::Scheduler::Config::poll_min_events, prev.poll_min_events);
    };
    sched->UpdateConfig(&detail::Scheduler::Config::poll_max_cycles, UINT64_MAX);
    sched->UpdateConfig(&detail::Scheduler::Config::poll_min_events, UINT64_MAX);

    for (uint64_t cycles : {uint64_t{0}, uint64_t{UINT64_MAX}, base::CycleClock::FromUsec(1)}) {
      sched->UpdateConfig(&detail::Scheduler::Config::poll_min_cycles, cycles);
      for (unsigned count : {1u, 3u}) {
        SCOPED_TRACE(StrCat("cycles=", cycles, " count=", count));
        Done done;
        unsigned callbacks = 0;
        uint64_t submitted = 0, epoch = 0, loops = 0;
        Fiber producer("producer", [&] {
          submitted = proactor->stats().uring_submit_sqes;
          for (unsigned i = 0; i < count; ++i) {
            auto se = proactor->GetSubmitEntry(
                [&](detail::FiberInterface* active, int res, uint32_t, uint32_t) noexcept {
                  EXPECT_EQ(active, detail::FiberActive());
                  EXPECT_EQ(active->type(), detail::FiberInterface::DISPATCH);
                  EXPECT_EQ(res, 0);
                  if (++callbacks == count)
                    done.Notify();
                });
            se.sqe()->opcode = IORING_OP_NOP;
          }
          SpinForUsec(20);
          epoch = FiberSwitchEpoch();
          loops = proactor->stats().loop_cnt;
          ThisFiber::Yield();
        });
        Fiber observer("observer", [&] {
          EXPECT_EQ(FiberSwitchEpoch(), epoch + 1);
          EXPECT_EQ(proactor->stats().loop_cnt, loops);
          EXPECT_EQ(callbacks, 0u);
          if (cycles == base::CycleClock::FromUsec(1)) {
            EXPECT_GE(proactor->stats().uring_submit_sqes, submitted + count);
          } else {
            EXPECT_EQ(proactor->stats().uring_submit_sqes, submitted);
          }
        });
        producer.Join();
        observer.Join();
        done.Wait();
        EXPECT_EQ(callbacks, count);
      }
    }
  });
}

TEST_F(FiberTest, RegisteredBuffers) {
  ProactorThread pth(0, ProactorBase::IOURING);
  pth.get()->DispatchBrief([&] {
    UringProactor* up = static_cast<UringProactor*>(pth.proactor.get());
    EXPECT_EQ(up->RegisterBuffers(12 * 4096), 0);

    auto borrowed = up->RequestBuffer(3 * 4096 - 1);
    EXPECT_TRUE(borrowed.has_value());
    EXPECT_EQ(*borrowed->buf_idx, 0u);
    EXPECT_EQ(borrowed->bytes.size(), 3 * 4096);

    char test_string[] = "SOME SIMPLE TEST DATA TO CHECK PAGE VALIDITY";
    memcpy(borrowed->bytes.data(), test_string, sizeof(test_string));

    // Not enough space until we return our previous one
    EXPECT_FALSE(up->RequestBuffer(12 * 4096).has_value());

    up->ReturnBuffer(*borrowed);
    EXPECT_TRUE(up->RequestBuffer(12 * 4096).has_value());
  });
}

TEST_F(FiberTest, CleanExit) {
  ASSERT_EXIT(
      {
        thread th([] { Fiber([] { exit(42); }).Join(); });
        th.join();
      },
      ::testing::ExitedWithCode(42), "");
}

#endif

static constexpr unsigned kTimeoutIterations = 1000;

static void WaitForTimeouts(EventCount& ec) {
  for (unsigned i = 0; i < kTimeoutIterations; ++i) {
    EXPECT_EQ(cv_status::timeout,
              ec.await_until([] { return false; }, chrono::steady_clock::now() + 10us));
  }
}

TEST_F(FiberTest, Notify) {
  EventCount ec;
  Fiber fb1([&] { WaitForTimeouts(ec); });
  bool done{false};
  Fiber fb2([&] {
    while (!done) {
      ec.notify();
      ThisFiber::SleepFor(10us);
    }
  });

  fb1.Join();
  LOG(INFO) << "fb1 joined";
  done = true;
  fb2.Join();
}

TEST_F(FiberTest, ProactorLocalPoolSlotsAndMigration) {
  unique_ptr<Pool> pool{Pool::Epoll(2)};
  ProactorLocal<unsigned> counts(pool->size());
  pool->Run();

  ProactorLocal<atomic<unsigned>> values(pool->size());
  pool->AwaitBrief([&](unsigned i, ProactorBase*) { values.Local().store(10 + i); });
  const auto& view = values;
  pool->AwaitBrief([&](unsigned i, ProactorBase*) {
    EXPECT_EQ(&view.Local(), &view[i]);
    EXPECT_EQ(view.Local().load(), 10 + i);
  });

  auto* from = pool->at(0);
  auto* to = pool->at(1);
  from->Await([&] {
    ++counts.Local();
    from->Migrate(to);
    counts.Local() += 3;
    to->Migrate(from);
    ++counts.Local();
  });
  pool->Stop();
  EXPECT_EQ(counts[0], 2u);
  EXPECT_EQ(counts[1], 3u);
}

TEST_F(FiberTest, ProactorPoolRunDoesNotRetainMainFiberRef) {
  auto* main_fb = detail::FiberActive();
  const uint32_t base_refs = main_fb->DEBUG_use_count();

  // FiberBlockingCounter::Release() wakes us before it drops its reference to us, so give the
  // count a moment to settle.
  auto settled_refs = [&] {
    for (unsigned i = 0; i < 1000 && main_fb->DEBUG_use_count() != base_refs; ++i) {
      ThisFiber::SleepFor(1ms);
    }
    return main_fb->DEBUG_use_count();
  };

  unique_ptr<Pool> pool{Pool::Epoll(1)};
  pool->Run();
  EXPECT_EQ(base_refs, settled_refs());
  pool->Stop();
  EXPECT_EQ(base_refs, settled_refs());
}

TEST_F(FiberTest, SwitchAndExecute) {
  Future<detail::FiberInterface*> first, second;
  unsigned cnt1 = 0, cnt2 = 0;

  Fiber fb1("fb1", [&]() mutable {
    first.Resolve(detail::FiberActive());
    detail::FiberInterface* other = second.Get();
    for (unsigned i = 0; i < 10; ++i) {
      other->SwitchToAndExecute([&] { ++cnt1; });
    }
    while (cnt2 < 10)
      ThisFiber::Yield();
  });

  Fiber fb2("fb2", [&] {
    second.Resolve(detail::FiberActive());
    detail::FiberInterface* other = first.Get();

    for (unsigned i = 0; i < 10; ++i) {
      other->SwitchTo(base::CycleClock::Now());
      ++cnt2;
    }

    do {
      ThisFiber::Yield();
    } while (cnt1 < 10);
  });

  fb1.Join();
  fb2.Join();
}

TEST_F(FiberTest, WaitFor) {
  CondVarAny cnd;
  NoOpLock lk;
  for (unsigned i = 0; i < 3; ++i) {
    cnd.wait_for(lk, 10ms);
  }
}

// A notifier skips a waiter whose wait timed out and notifies the next one. The timed out waiter
// may be suspended relocking the mutex that the notifier holds, and waking it would collide with
// the activation that hands the mutex over.
TEST_F(FiberTest, CondVarSkipsTimedOutWaiter) {
  Mutex mu;
  CondVar cv;
  unsigned num_waiting = 0;

  Fiber timed("timed", [&] {
    unique_lock lk(mu);
    ++num_waiting;
    EXPECT_EQ(cv_status::timeout, cv.wait_for(lk, 1ms));
  });

  Fiber untimed("untimed", [&] {
    unique_lock lk(mu);
    ++num_waiting;
    EXPECT_EQ(cv_status::no_timeout, cv.wait_for(lk, 1s));
  });

  while (num_waiting < 2)
    ThisFiber::Yield();

  {
    lock_guard lk(mu);
    ThisFiber::SleepFor(5ms);  // `timed` times out and suspends on `mu`.
    cv.notify_one();
  }

  timed.Join();
  untimed.Join();
}

TEST_F(FiberTest, StackSize) {
  Fiber fb1(Launch::dispatch, boost::context::fixedsize_stack{8000}, "fb1", [] {

#ifndef ABSL_HAVE_ADDRESS_SANITIZER  // with asan log blows up the stack
    LOG(INFO) << "fb1 started";
#endif

    detail::FiberInterface* active = detail::FiberActive();

    // we can not have bigger buffer here because LOG(INFO) callchain also uses stack,
    // and it can lead to stack overflow.
    char buf[128];
    memset(buf, 0, sizeof(buf));

    // active is on the right side of the stack address range but variables on stack
    // grow from high to low addresses.
    {
      // Approximate stack bottom calculation for logging (assuming active is near top)
      unsigned free_space =
          reinterpret_cast<uintptr_t>(&free_space) - (reinterpret_cast<uintptr_t>(active) - 4096);

#ifndef ABSL_HAVE_ADDRESS_SANITIZER
      LOG(INFO) << "fb1 ends, free space on the stack: " << free_space;
#endif
    }
  });

  fb1.Join();
}

TEST_F(FiberTest, HighPriority) {
  vector<string> run_order;
  Fiber fb1(Fiber::Opts{.priority = FiberPriority::BACKGROUND, .name = "bg"},
            [&] { run_order.push_back("bg"); });
  Fiber fb2(Fiber::Opts{.priority = FiberPriority::NORMAL, .name = "normal"},
            [&] { run_order.push_back("normal"); });
  Fiber fb3(Fiber::Opts{.priority = FiberPriority::HIGH, .name = "high"},
            [&] { run_order.push_back("high"); });
  fb1.Join();
  fb2.Join();
  fb3.Join();
  EXPECT_EQ("high", run_order[0]);
  // TODO: fix the order for background vs normal fibers on macOS.
  // EXPECT_THAT(run_order, testing::ElementsAre("high", "normal", "bg"));
}

TEST_F(FiberTest, AtomicGuard) {
  FiberAtomicGuard guard;
#ifndef NDEBUG
  EXPECT_DEATH(ThisFiber::Yield(), "Preempting inside");
#endif
}

TEST_F(FiberTest, ScopeGuard) {
  using Guard = ScopeGuard<0>;
  static_assert(!is_copy_constructible_v<Guard>);
  static_assert(!is_copy_assignable_v<Guard>);
  static_assert(!is_move_constructible_v<Guard>);
  static_assert(!is_move_assignable_v<Guard>);

  EventCount ec;
  bool ready = false;

  Fiber guarded("guarded", [&] {
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
    {
      ScopeGuard<0> guard;
      EXPECT_EQ(ThisFiber::GetScopeDepth(0), 1);
      ThisFiber::Yield();
      EXPECT_EQ(ThisFiber::GetScopeDepth(0), 1);

      EXPECT_FALSE(ready);
      ec.await([&] { return ready; });
      EXPECT_EQ(ThisFiber::GetScopeDepth(0), 1);

      {
        ScopeGuard<0> nested;
        EXPECT_EQ(ThisFiber::GetScopeDepth(0), 2);
      }
      EXPECT_EQ(ThisFiber::GetScopeDepth(0), 1);
    }
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
  });

  Fiber other("other", [&] {
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
    ThisFiber::Yield();
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
    ready = true;
    ec.notify();
  });

  guarded.Join();
  other.Join();
  EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
}

TEST_F(FiberTest, ScopeGuardIndependentScopes) {
  constexpr uint8_t kLastScope = ThisFiber::kScopeCount - 1;
  {
    ScopeGuard<0> first;
    {
      ScopeGuard<kLastScope> last;
      for (uint8_t id = 0; id < ThisFiber::kScopeCount; ++id) {
        EXPECT_EQ(ThisFiber::GetScopeDepth(id), id == 0 || id == kLastScope ? 1 : 0);
      }
    }
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 1);
    EXPECT_EQ(ThisFiber::GetScopeDepth(kLastScope), 0);
  }
  EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
}

TEST_F(FiberTest, ScopeGuardCallerCheck) {
  auto potentially_blocking_operation = [] {
    DCHECK_EQ(ThisFiber::GetScopeDepth(0), 0) << "Stall forbidden";
  };
  potentially_blocking_operation();
  {
    ScopeGuard<1> unrelated;
    potentially_blocking_operation();
    ScopeGuard<0> guard;
#ifndef NDEBUG
    EXPECT_DEATH(potentially_blocking_operation(), "Stall forbidden");
#endif
  }
  potentially_blocking_operation();
}

TEST_P(ProactorTest, DnsResolveAddress) {
  proactor()->Await([&] {
    for (const char* host : {"192.0.2.1", "2001:db8::1234"}) {
      SCOPED_TRACE(host);
      auto address = DnsResolve(host, 100, proactor());
      ASSERT_TRUE(address) << address.error();
      EXPECT_EQ(*address, boost::asio::ip::make_address(host));

      char text[INET6_ADDRSTRLEN];
      ASSERT_FALSE(DnsResolve(host, 100, text, proactor()));
      EXPECT_STREQ(text, host);
    }

    auto invalid = DnsResolve("test.onion", 100, proactor());
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), errc::address_not_available);
  });
}

TEST_P(ProactorTest, AsyncCall) {
  ASSERT_FALSE(ProactorBase::IsProactorThread());

  for (unsigned i = 0; i < ProactorBase::kTaskQueueLen * 2; ++i) {
    VLOG(1) << "Dispatch: " << i;
    proactor()->DispatchBrief([i] { VLOG(1) << "I: " << i; });
  }
  LOG(INFO) << "DispatchBrief done";
  proactor()->AwaitBrief([] {});

  usleep(2000);
  EventCount ec;
  bool signal = false;
  proactor()->DispatchBrief([&] {
    signal = true;
    ec.notify();
  });

  auto next = chrono::steady_clock::now() + 1s;
  EXPECT_EQ(std::cv_status::no_timeout, ec.await_until([&] { return signal; }, next));

  // await_until can return as soon as it observes `signal`, which may be *before* ec.notify()
  // finishes executing on the proactor thread. Drain the proactor once more so the notify task
  // completes before `ec`/`signal` leave scope; otherwise the proactor dereferences a destroyed
  // stack EventCount (use-after-scope).
  proactor()->AwaitBrief([] {});
}

TEST_P(ProactorTest, DispatchLocalBrief) {
  constexpr unsigned kCount = ProactorBase::kTaskQueueLen * 2;
  std::atomic<unsigned> counter{0};
  Done drained;

  proactor()->Await([&] {
    for (unsigned i = 0; i < kCount; ++i) {
      proactor()->DispatchLocalBrief(
          [&counter] { counter.fetch_add(1, std::memory_order_relaxed); });
    }
    // Keep the completion alive while the proactor is still notifying the waiter.
    proactor()->DispatchLocalBrief([drained]() mutable { drained.Notify(); });
  });

  drained.Wait();
  EXPECT_EQ(kCount, counter.load());
}

TEST_P(ProactorTest, AwaitBrief) {
  thread_local int val = 5;

  proactor()->AwaitBrief([] { val = 15; });
  EXPECT_EQ(5, val);

  int j = proactor()->AwaitBrief([] { return val; });
  EXPECT_EQ(15, j);
}

// One producer cannot reach the uring window.
class EpollWakeTest : public ProactorTest {};

INSTANTIATE_TEST_SUITE_P(Epoll, EpollWakeTest, testing::Values(ProactorBase::EPOLL), BackendName);

// Back-to-back dispatches, like AwaitBrief chains; with no timers a lost wakeup never heals.
TEST_P(EpollWakeTest, DispatchWakesIdleProactor) {
  atomic_uint64_t done{0};
  bool lost = false;
  const uint64_t end = base::CycleClock::Now() + base::CycleClock::FromUsec(1'000'000);
  for (uint64_t i = 1; !lost && base::CycleClock::Now() < end; ++i) {
    proactor()->DispatchBrief([&done, i] { done.store(i, memory_order_release); });

    auto deadline = chrono::steady_clock::now() + 5s;
    while (done.load(memory_order_acquire) != i) {
      if (!lost && chrono::steady_clock::now() > deadline) {
        lost = true;

        // A new task does wake the proactor, so the test can finish.
        proactor()->DispatchBrief([] {});
      }
    }
  }
  EXPECT_FALSE(lost);
}

TEST_F(FiberTest, FiberQueueCrossThreadHandoff) {
  constexpr unsigned kThreads = 6, kFibers = 128, kRounds = 16;
  unique_ptr<Pool> pool(Pool::Epoll(kThreads));
  pool->Run();
  FiberQueue queue(64);
  vector<unsigned> calls(kThreads * kFibers);
  vector<Fiber> producers;
  atomic_bool parked{false};
  unsigned next = 0;

  // Dispatch up to each producer's first suspension before starting the consumer.
  // Their Await results must follow arrival order, and new work must not cut in line.
  ASSERT_TRUE(queue.TryAdd([&] { EXPECT_FALSE(queue.TryAdd([] {})); }));
  for (unsigned i = 0; i < calls.size(); ++i) {
    producers.push_back(pool->at(i % kThreads)->LaunchFiber(Launch::dispatch, [&, i] {
      EXPECT_EQ(queue.Await([&] { return next++; }), i);

      // Keep submitting concurrently. Each Add must park at most once.
      for (unsigned round = 0; round < kRounds; ++round) {
        auto before = ThisFiber::GetPreemptCount();
        bool blocked = queue.Add([&, i] { ++calls[i]; });
        EXPECT_EQ(ThisFiber::GetPreemptCount() - before, unsigned(blocked));
        if (blocked)
          parked = true;
      }
    }));
  }

  Fiber consumer([&] { queue.Run(); });
  JoinFibers(producers);
  queue.Shutdown();
  consumer.Join();
  pool->Stop();
  EXPECT_TRUE(parked.load());
  EXPECT_EQ(next, producers.size());
  EXPECT_THAT(calls, Each(kRounds));
}

TEST_F(FiberTest, FiberQueueConsumerPassesWakeupToPeer) {
  // Delay the producer's initial copy into the first slot, not a move during refill.
  struct DelayedPublish {
    explicit DelayedPublish(Done* gate) : gate(gate) {
    }
    DelayedPublish(const DelayedPublish& other) : gate(other.gate) {
      gate->Wait();
    }
    DelayedPublish(DelayedPublish&&) noexcept = default;
    void operator()() const {
    }
    Done* gate;
  };

  for (unsigned capacity : {2u, 32u}) {
    SCOPED_TRACE(capacity);
    FiberQueue queue(capacity);
    Done publish, peer_ran, finished;
    Fiber c1(Launch::dispatch, [&] { queue.Run(); });
    Fiber c2(Launch::dispatch, [&] { queue.Run(); });
    DelayedPublish task(&publish);
    Fiber first(Launch::dispatch, [&] { EXPECT_TRUE(queue.TryAdd(task)); });  // slot 0
    EXPECT_TRUE(queue.TryAdd([&] {
      EXPECT_TRUE(peer_ran.WaitFor(5s));
      finished.Notify();
    }));  // slot 1

    auto peer_task = [&] { peer_ran.Notify(); };
    if (capacity == 2) {
      // The woken consumer sleeps again on the unpublished head. Notify doesn't yield,
      // so Await parks before slot 0 is published. Only the refill can wake the peer.
      ThisFiber::Yield();
      publish.Notify();
      queue.Await(peer_task);
    } else {
      // Slot 17 is outside the first batch (0..15). The consumer draining that batch
      // must wake its peer before running slot 1, which waits for slot 17.
      for (int i = 2; i <= 16; ++i)
        EXPECT_TRUE(queue.TryAdd([] {}));
      EXPECT_TRUE(queue.TryAdd(peer_task));
      ThisFiber::Yield();
      ThisFiber::Yield();
      publish.Notify();
    }
    first.Join();
    finished.Wait();
    queue.Shutdown();
    c1.Join();
    c2.Join();
  }
}

TEST_F(FiberTest, FiberQueuePoolMixedSubmissions) {
  FiberQueueThreadPool pool(1, 2);
  Done started, release;
  pool.Add(0, [&] {
    started.Notify();
    release.Wait();
  });
  started.Wait();
  pool.Add(0, [] {});
  pool.Add(0, [] {});

  // The pinned task is handed a slot, but the any-worker submitter must still be notified
  // to retry the pool. Neither task may be lost or submitted twice.
  vector<int> order;
  Fiber pinned(Launch::dispatch,
               [&] { pool.Add(0, [&, value = make_unique<int>(1)] { order.push_back(*value); }); });
  Fiber any(Launch::dispatch, [&] { pool.Add([&] { order.push_back(2); }); });
  release.Notify();
  pinned.Join();
  any.Join();
  pool.Shutdown();
  EXPECT_THAT(order, ElementsAre(1, 2));
}

TEST_P(ProactorTest, BusyFiberQueueDoesNotStarveTimersOrBriefTasks) {
  FiberQueue queue;
  Fiber consumer, timer;
  Done start_timer;
  atomic<bool> running{true}, started{false}, timer_ran{false}, brief_ran{false};
  atomic<bool> enqueue_failed{false};
  atomic<unsigned> accepted{1}, executed{0};
  function<void()> work;
  work = [&] {
    ++executed;
    started = true;
    if (running) {
      // Keep the queue nonempty without relying on producer-thread scheduling.
      if (queue.TryAdd([&] { work(); }))
        ++accepted;
      else
        enqueue_failed = true;
    }
  };

  proactor()->Await([&] {
    timer = Fiber(Launch::dispatch, "queue_fairness_timer", [&] {
      // Start the timer only after the busy queue and brief callback have run.
      // Otherwise a delayed producer could let it expire before any load exists.
      start_timer.Wait();
      ThisFiber::SleepFor(10ms);
      timer_ran = true;
    });
    consumer = Fiber(Fiber::Opts{.priority = FiberPriority::HIGH, .name = "busy_queue"},
                     [&] { queue.Run(); });
  });
  EXPECT_TRUE(queue.TryAdd([&] { work(); }));

  const auto deadline = chrono::steady_clock::now() + 1s;
  while (!started && chrono::steady_clock::now() < deadline)
    this_thread::sleep_for(1ms);
  const bool started_under_load = started;
  proactor()->DispatchBrief([&] {
    brief_ran = true;
    start_timer.Notify();
  });
  while ((!timer_ran || !brief_ran) && chrono::steady_clock::now() < deadline)
    this_thread::sleep_for(1ms);

  const bool timer_progressed_under_load = timer_ran;
  const bool brief_progressed_under_load = brief_ran;
  running = false;
  proactor()->Await([&] {
    queue.Shutdown();
    consumer.Join();
    start_timer.Notify();
    timer.Join();
  });

  EXPECT_TRUE(started_under_load);
  EXPECT_FALSE(enqueue_failed);
  EXPECT_EQ(accepted, executed);
  EXPECT_TRUE(timer_progressed_under_load);
  EXPECT_TRUE(brief_progressed_under_load);
}

TEST_P(ProactorTest, AdaptivePoll) {
  if (GetParam() != ProactorBase::IOURING) {
    GTEST_SKIP() << "Only UringProactor implements adaptive polling";
  }

  constexpr uint32_t kMaxUsec = 10'000;
  proactor()->AwaitBrief([&] { proactor()->SetAdaptivePollMaxUsec(kMaxUsec); });
  auto window = [&] {
    return proactor()->AwaitBrief([&] { return proactor()->AdaptivePollUsec(); });
  };

  // Wakes from another thread that end a sleep soon after the proactor went idle grow the window.
  uint64_t max_window = 0;
  for (unsigned i = 0; i < 20; ++i) {
    usleep(500);
    max_window = std::max(max_window, window());
  }
  EXPECT_GT(max_window, 0u);

  // Once grown, the window catches such wakes by polling instead of stalling in the kernel.
  auto stalls = [&] {
    return proactor()->AwaitBrief([&] { return proactor()->stats().num_stalls; });
  };
  uint64_t stalls_before = stalls();
  for (unsigned i = 0; i < 20; ++i) {
    usleep(500);
    window();
  }
  EXPECT_LT(stalls() - stalls_before, 10u);

  // Each idle period longer than the maximum halves it, down to zero.
  uint64_t last_window = max_window;
  for (unsigned i = 0; i < 12; ++i) {
    usleep(kMaxUsec * 3);
    last_window = window();
  }
  EXPECT_EQ(0u, last_window);

  auto stats = proactor()->AwaitBrief([&] { return proactor()->adaptive_poll_stats(); });
  EXPECT_GT(stats.grows, 0u);
  EXPECT_GT(stats.shrinks, 0u);
}

TEST_P(ProactorTest, DispatchTest) {
  CondVarAny cnd1, cnd2;
  Mutex mu;
  int state = 0;

  LOG(INFO) << "LaunchFiber";
  auto fb = proactor()->LaunchFiber("jessie", [&] {
    unique_lock g(mu);
    state = 1;
    LOG(INFO) << "state 1";

    cnd2.notify_one();
    // Verify that the fiber has been running. Even on fast ARM systems with lower-frequency
    // counters takes more than 100 cycles.
    EXPECT_GT(ThisFiber::GetRunningTimeCycles(), 100);

    cnd1.wait(g, [&] { return state == 2; });

    LOG(INFO) << "End";
  });

  {
    unique_lock g(mu);
    cnd2.wait(g, [&] { return state == 1; });
    state = 2;
    LOG(INFO) << "state 2";
    cnd1.notify_one();
  }
  LOG(INFO) << "BeforeJoin";
  fb.Join();
}

TEST_P(ProactorTest, Sleep) {
  proactor()->Await(
      [] {
        LOG(INFO) << "Before Sleep";
        ThisFiber::SleepFor(20ms);
        LOG(INFO) << "After Sleep";
      },
      Fiber::Opts{.name = "test_sleep"});
}

TEST_P(ProactorTest, LocalCond) {
  CondVarAny cond;
  NoOpLock lock;
  unsigned latch = 0;
  auto fb = proactor()->LaunchFiber(Launch::dispatch,
                                    [&] { cond.wait(lock, [&] { return latch == 1; }); });
  latch = 1;
  cond.notify_one();
  fb.Join();
}

constexpr unsigned kNumFibers = 64;
constexpr unsigned kNumThreads = 16;

TEST_P(ProactorTest, MultiParking) {
  EventCount ec;
  auto ths = MakeProactorThreads(kNumThreads, GetParam());
  atomic_uint num_started{0};
  Fiber fbs[kNumThreads][kNumFibers];

  for (unsigned i = 0; i < kNumThreads; ++i) {
    for (unsigned j = 0; j < kNumFibers; ++j) {
      fbs[i][j] = ths[i]->get()->LaunchFiber(StrCat("test", i, "/", j), [&] {
        num_started.fetch_add(1, std::memory_order_relaxed);
        ec.notify();

        string_view name = ThisFiber::GetName();
        VLOG(1) << "After ec.notify() " << name;

        for (unsigned iter = 0; iter < 10; ++iter) {
          for (unsigned k = 0; k < kNumThreads; ++k) {
            DVLOG(2) << name << " " << pthread_self() << " -> " << iter << "/" << k;
            ths[k]->get()->AwaitBrief([] {});
          }
        }

        VLOG(1) << "After loop " << name;
      });
    }
  }

  ec.await([&] { return num_started == kNumThreads * kNumFibers; });
  LOG(INFO) << "After the first await";

  for (auto& fb_arr : fbs)
    JoinFibers(fb_arr);
}

TEST_P(ProactorTest, NotifyRemote2) {
  constexpr unsigned kNumThreads = 32;

  auto ths = MakeProactorThreads(kNumThreads, GetParam());
  vector<Fiber> fbs;

  for (unsigned i = 0; i < kNumThreads; ++i) {
    for (unsigned j = 0; j < 20; ++j) {
      fbs.push_back(ths[i]->get()->LaunchFiber(StrCat("test", i, "/", j), [i, &ths] {
        for (unsigned iter = 0; iter < 1000; ++iter) {
          for (unsigned offset = 0; offset < 3; ++offset)
            ths[(i + iter + offset) % kNumThreads]->get()->AwaitBrief([] {});
        }
      }));
    }
  }

  JoinFibers(fbs);
}

TEST_P(ProactorTest, NotifyMyself) {
  Fiber fbs[2];
  EventCount ec;
  atomic_uint num_ended{0};
  auto ths = MakeProactorThreads(2, GetParam());
  for (unsigned i = 0; i < 2; ++i) {
    fbs[i] = ths[i]->get()->LaunchFiber(StrCat("test", i), [&, other = ths[1 - i]->get()] {
      for (unsigned iter = 0; iter < 200; ++iter) {
        Fiber([&, other] {
          other->AwaitBrief([] {});
          num_ended.fetch_add(1, std::memory_order_relaxed);
          ec.notify();
        }).Detach();
      }
    });
  }

  JoinFibers(fbs);
  ec.await([&] { return num_ended == 400; });
}

TEST_P(ProactorTest, Migrate) {
  ProactorThread pth(0, proactor()->GetKind());

  // pthread_self() is declared const, so the compiler may reuse its value across migration.
  auto dest_tid = pth.get()->AwaitBrief([] { return my_gettid(); });
  constexpr uint8_t kLastScope = ThisFiber::kScopeCount - 1;

  Fiber fb = proactor()->LaunchFiber([&] {
    auto source_tid = my_gettid();
    EXPECT_NE(source_tid, dest_tid);
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
    EXPECT_EQ(ThisFiber::GetScopeDepth(kLastScope), 0);
    {
      ScopeGuard<0> first;
      ScopeGuard<kLastScope> last;
      proactor()->Migrate(pth.get());
      EXPECT_EQ(dest_tid, my_gettid());
      EXPECT_EQ(ProactorBase::me(), pth.get());
      EXPECT_EQ(ThisFiber::GetScopeDepth(0), 1);
      EXPECT_EQ(ThisFiber::GetScopeDepth(kLastScope), 1);
    }
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
    EXPECT_EQ(ThisFiber::GetScopeDepth(kLastScope), 0);
    pth.get()->Migrate(proactor());
    EXPECT_EQ(source_tid, my_gettid());
    EXPECT_EQ(ThisFiber::GetScopeDepth(0), 0);
    EXPECT_EQ(ThisFiber::GetScopeDepth(kLastScope), 0);
  });
  fb.Join();
}

TEST_P(ProactorTest, LeakOnFiber) {
  // This test verifies that ASAN correctly scans the fiber stack.
  // If it didn't, this would be reported as a leak because the pointer
  // is only held on the fiber stack.
  proactor()->Await([&] {
    int* leak = new int(42);
    // Uncomment to see the leak reported in ASAN.
    delete leak;
  });
}

TEST_F(FiberTest, ParkQueueWakesInFifoOrder) {
  constexpr unsigned kNumFibers = 3;
  ParkQueue queue;
  unsigned parked = 0;
  vector<unsigned> order;
  Fiber fbs[kNumFibers];

  for (unsigned i = 0; i < kNumFibers; ++i) {
    fbs[i] = Fiber(StrCat("parker", i), [&, i] {
      ParkNode node;
      queue.Push(&node);
      ++parked;
      node.Park();
      order.push_back(i);
    });
  }
  while (parked < kNumFibers) {
    ThisFiber::Yield();
  }

  while (!queue.empty()) {
    WakeList wakes;
    EXPECT_TRUE(queue.WakeOne(&wakes));
    wakes.Wake();
    ThisFiber::Yield();
  }
  WakeList wakes;
  EXPECT_FALSE(queue.WakeOne(&wakes));

  JoinFibers(fbs);
  EXPECT_THAT(order, ElementsAre(0, 1, 2));
}

TEST_F(FiberTest, ParkQueueWakeAllSplicesIntoList) {
  constexpr unsigned kNumFibers = 4;
  ParkQueue queue;
  ParkNode* single = nullptr;
  unsigned parked = 0;
  vector<unsigned> woken;
  Fiber fbs[kNumFibers];

  {
    WakeList wakes;
    queue.WakeAll(&wakes);  // An empty queue leaves the list empty.
    EXPECT_TRUE(wakes.empty());
  }

  // Fiber 0 is detached into the list first; the others wait in the queue.
  for (unsigned i = 0; i < kNumFibers; ++i) {
    fbs[i] = Fiber(StrCat("parker", i), [&, i] {
      ParkNode node;
      if (i == 0) {
        single = &node;
      } else {
        queue.Push(&node);
      }
      ++parked;
      node.Park();
      woken.push_back(i);
    });
  }
  while (parked < kNumFibers) {
    ThisFiber::Yield();
  }

  {
    WakeList wakes;
    wakes.Add(single);
    queue.WakeAll(&wakes);
    EXPECT_TRUE(queue.empty());
    queue.WakeAll(&wakes);  // An empty queue leaves the list unchanged.
  }
  JoinFibers(fbs);
  EXPECT_THAT(woken, UnorderedElementsAre(0, 1, 2, 3));

  // The queue is reusable after WakeAll() detaches its chain.
  Fiber fb("reparker", [&] {
    ParkNode node;
    queue.Push(&node);
    node.Park();
  });
  while (queue.empty()) {
    ThisFiber::Yield();
  }
  WakeList wakes;
  EXPECT_TRUE(queue.WakeOne(&wakes));
  EXPECT_TRUE(queue.empty());
  wakes.Wake();
  fb.Join();
}

// A node built with wake_to_front is queued ahead of a fiber that became ready earlier. By
// default it is queued behind it.
TEST_F(FiberTest, ParkNodeWakeToFront) {
  for (bool to_front : {false, true}) {
    string order;
    ParkNode* parked = nullptr;
    Fiber parker("parker", [&] {
      ParkNode node(to_front);
      parked = &node;
      node.Park();
      order += 'p';
    });
    while (!parked) {
      ThisFiber::Yield();
    }
    Fiber ready("ready", [&] { order += 'r'; });
    {
      WakeList wakes;
      wakes.Add(parked);
    }
    parker.Join();
    ready.Join();
    EXPECT_EQ(to_front ? "pr" : "rp", order) << to_front;
  }
}

// A thread with the default dispatcher may exit right after its parked fiber is woken, while the
// remote waker is still notifying that thread's dispatcher.
TEST_F(FiberTest, ParkedThreadExitsRightAfterWake) {
  for (unsigned i = 0; i < 500; ++i) {
    atomic<ParkNode*> published{nullptr};
    thread th([&] {
      ParkNode node;
      published.store(&node, memory_order_release);
      node.Park();
    });

    ParkNode* node;
    while ((node = published.load(memory_order_acquire)) == nullptr) {
      this_thread::yield();
    }
    WakeList wakes;
    wakes.Add(node);
    wakes.Wake();
    th.join();
  }
}

TEST_P(ProactorTest, ParkWakeArrivesBeforePark) {
  atomic<ParkNode*> published{nullptr};
  atomic_bool woken{false};

  Fiber fb = proactor()->LaunchFiber("parker", [&] {
    ParkNode node;
    published.store(&node, memory_order_release);

    // Spin without yielding, so the wake is queued before Park() suspends.
    while (!woken.load(memory_order_acquire)) {
    }
    node.Park();
  });

  ParkNode* node;
  while ((node = published.load(memory_order_acquire)) == nullptr) {
    this_thread::yield();
  }
  {
    WakeList wakes;
    wakes.Add(node);
  }
  woken.store(true, memory_order_release);
  fb.Join();
}

// Two fibers on different threads pass a turn back and forth. The waker hands the turn over
// before waking, so the woken fiber proceeds without re-checking under the lock.
TEST_P(ProactorTest, ParkHandoffPingPong) {
  constexpr unsigned kRounds = 20000;
  ProactorThread other(0, GetParam());
  base::SpinLock lock;
  unsigned turn = 0;           // Protected by `lock`.
  ParkNode* parked = nullptr;  // Protected by `lock`.
  unsigned passes[2] = {0, 0};

  auto player = [&](unsigned me) {
    for (unsigned i = 0; i < kRounds; ++i) {
      std::unique_lock lk(lock);
      if (turn != me) {
        // Player 0 is woken to the front, so both remote wake paths run.
        ParkNode node(me == 0);
        parked = &node;
        lk.unlock();
        node.Park();
        EXPECT_EQ(turn, me);
      } else {
        lk.unlock();
      }
      ++passes[me];

      WakeList wakes;
      std::lock_guard guard(lock);
      turn = 1 - me;
      if (parked) {
        wakes.Add(std::exchange(parked, nullptr));
      }
    }
  };

  Fiber fb0 = proactor()->LaunchFiber("player0", [&] { player(0); });
  Fiber fb1 = other.get()->LaunchFiber("player1", [&] { player(1); });
  fb0.Join();
  fb1.Join();

  EXPECT_EQ(passes[0], kRounds);
  EXPECT_EQ(passes[1], kRounds);
  EXPECT_EQ(parked, nullptr);
}

// Fibers on several threads wait for each generation in a ParkQueue and re-check after waking.
TEST_P(ProactorTest, ParkQueueWakeAllAcrossThreads) {
  constexpr unsigned kThreads = 4;
  constexpr unsigned kFibersPerThread = 8;
  constexpr unsigned kWaiters = kThreads * kFibersPerThread;
  constexpr unsigned kRounds = 200;

  auto ths = MakeProactorThreads(kThreads, GetParam());

  base::SpinLock lock;
  ParkQueue queue;           // Protected by `lock`.
  unsigned generation = 0;   // Protected by `lock`.
  atomic_uint published{0};  // Incremented under `lock` when a node is pushed.
  atomic_uint arrivals{0};
  vector<Fiber> fbs;

  for (unsigned i = 0; i < kWaiters; ++i) {
    ProactorBase* p = ths[i % kThreads]->get();
    fbs.push_back(p->LaunchFiber(StrCat("waiter", i), [&] {
      unsigned seen = 0;

      // Reused across rounds: a woken node must be publishable again.
      ParkNode node;
      for (unsigned r = 0; r < kRounds; ++r) {
        std::unique_lock lk(lock);
        while (generation == seen) {
          queue.Push(&node);
          published.fetch_add(1, memory_order_relaxed);
          lk.unlock();
          node.Park();
          lk.lock();
        }
        seen = generation;
        arrivals.fetch_add(1, memory_order_relaxed);
      }
    }));
  }

  // Wake only after every waiter has parked for this round, so each round exercises WakeAll()
  // on all nodes and each waiter parks exactly once per round.
  for (unsigned r = 0; r < kRounds; ++r) {
    while (published.load(memory_order_relaxed) < (r + 1) * kWaiters) {
      this_thread::yield();
    }
    WakeList wakes;
    std::lock_guard guard(lock);
    ++generation;
    queue.WakeAll(&wakes);
  }

  JoinFibers(fbs);
  EXPECT_EQ(published.load(), kRounds * kWaiters);
  EXPECT_EQ(arrivals.load(), kRounds * kWaiters);
  EXPECT_TRUE(queue.empty());
}

TEST_P(ProactorTest, BriefDontBlock) {
  Done done;

  proactor()->AwaitBrief([&] {
#ifndef NDEBUG
    EXPECT_DEATH(done.WaitFor(1ms), "Should not preempt");
#endif
  });
}

TEST_P(ProactorTest, Timeout) {
  auto race_notifications = [&](auto consume, auto notify) {
    auto consumer = proactor()->LaunchFiber("consumer", consume);
    Fiber producer("producer", [&] {
      for (unsigned i = 0; i < kTimeoutIterations; ++i) {
        notify();
        ThisFiber::SleepFor(1us);
      }
    });
    consumer.Join();
    producer.Join();
  };

  // A false predicate must time out both with and without remote notifications.
  EventCount ec;
  auto wait = [&] { WaitForTimeouts(ec); };
  proactor()->Await(wait);
  race_notifications(wait, [&] { ec.notify(); });

  // A late notification must not wake a timed-out consumer suspended relocking the mutex.
  Mutex mu;
  CondVar cv;
  race_notifications(
      [&] {
        unique_lock lk(mu);
        for (unsigned i = 0; i < kTimeoutIterations; ++i)
          cv.wait_until(lk, chrono::steady_clock::now() + 10us);
      },
      [&] {
        lock_guard lk(mu);
        cv.notify_one();
      });
}

// A notification must neither end an infinite wait early nor be reported as a timeout.
TEST_P(ProactorTest, WaitForever) {
  constexpr auto kForever = chrono::steady_clock::time_point::max();

  // Notified by a fiber of the same thread, first while the condition does not hold yet.
  proactor()->Await([&] {
    auto check_wait = [](auto wait, auto notify) {
      bool ready = false;
      Fiber waiter(Launch::dispatch, "waiter", [&] {
        wait([&] { return ready; });
        EXPECT_TRUE(ready);
      });
      notify();
      ThisFiber::Yield();
      ready = true;
      notify();
      waiter.Join();
    };

    EventCount ec;
    check_wait([&](auto pred) { EXPECT_EQ(cv_status::no_timeout, ec.await_until(pred, kForever)); },
               [&] { EXPECT_TRUE(ec.notify()); });

    CondVarAny cv;
    NoOpLock lk;
    check_wait([&](auto pred) { EXPECT_TRUE(cv.wait_until(lk, kForever, pred)); },
               [&] { cv.notify_one(); });
  });

  // Notified by another thread.
  EventCount ec;
  atomic_bool ready{false};
  Fiber waiter = proactor()->LaunchFiber("waiter", [&] {
    EXPECT_EQ(cv_status::no_timeout,
              ec.await_until([&] { return ready.load(memory_order_relaxed); }, kForever));
    EXPECT_TRUE(ready.load());
  });
  while (!ec.notify()) {
    ThisFiber::SleepFor(10us);
  }
  ready.store(true, memory_order_relaxed);
  ec.notify();
  waiter.Join();
}

TEST_F(FiberTest, EpollPollTimeout) {
  EXPECT_EQ(0, EpollProactor::PollTimeoutMs(0ns));
  EXPECT_EQ(1, EpollProactor::PollTimeoutMs(1ns));
  EXPECT_EQ(1, EpollProactor::PollTimeoutMs(1ms));
  EXPECT_EQ(2, EpollProactor::PollTimeoutMs(1ms + 1ns));

  // Longer than INT_MAX and UINT32_MAX milliseconds.
  constexpr int kMaxTimeout = numeric_limits<int>::max();
  EXPECT_EQ(kMaxTimeout, EpollProactor::PollTimeoutMs(chrono::hours(24 * 30)));
  EXPECT_EQ(kMaxTimeout, EpollProactor::PollTimeoutMs(chrono::hours(24 * 50)));
  EXPECT_EQ(kMaxTimeout, EpollProactor::PollTimeoutMs(chrono::steady_clock::duration::max()));
}

TEST_P(ProactorTest, Mutex) {
  auto ths = MakeProactorThreads(kNumThreads, GetParam());
  Fiber fbs[kNumThreads];

  Mutex mu;

  for (unsigned i = 0; i < kNumThreads; ++i) {
    fbs[i] = ths[i]->get()->LaunchFiber([&] { lock_guard lk(mu); });
  }

  JoinFibers(fbs);
}

TEST_P(ProactorTest, DragonflyBug1591) {
  for (bool ipv6 : {false, true}) {
    SCOPED_TRACE(ipv6 ? "IPv6" : "IPv4");
    auto sock = std::unique_ptr<FiberSocketBase>(proactor()->CreateSocket());
    auto sock2 = std::unique_ptr<FiberSocketBase>(proactor()->CreateSocket());

    int next_step = 0;
    auto start_step = [&next_step](int step) {
      while (next_step < step) {
        ThisFiber::Yield();
      }
      LOG(INFO) << "step " << step;
    };
    auto end_step = [&next_step]() { next_step++; };

    Mutex m1, m2;
    auto fb_server = proactor()->LaunchFiber("server", [&] {
      start_step(0);

      // Create the correct socket type based on IP version
      if (ipv6) {
        auto create_ec = sock->Create(AF_INET6);
        ASSERT_FALSE(create_ec) << create_ec.message();
      }

      auto ec = sock->Listen(0, /*backlog=*/10);
      ASSERT_FALSE(ec) << ec.message();
      end_step();

      start_step(2);
      FiberSocketBase::AcceptResult a_res = sock->Accept();
      a_res.value()->SetProactor(proactor());
      ASSERT_TRUE(a_res.has_value()) << a_res.error().message();
      unique_ptr<FiberSocketBase> guard(a_res.value());

      m1.lock();
      end_step();

      start_step(4);
      for (size_t i = 0; i < 100; i++) {
        ec = a_res.value()->Write(io::Buffer("TRIGGERS A READ IN THE OTHER SOCKET"sv));
        ThisFiber::SleepFor(1ms);
      }

      ec = a_res.value()->Close();
      ec = sock->Close();

      m1.unlock();
      end_step();
    });

    auto fb_client = proactor()->LaunchFiber("client", [&] {
      start_step(1);

      auto localhost = boost::asio::ip::make_address(ipv6 ? "::1" : "127.0.0.1");
      auto ep = FiberSocketBase::endpoint_type{localhost, sock->LocalEndpoint().port()};
      auto ec = sock2->Connect(ep);
      end_step();

      start_step(3);
      ASSERT_FALSE(ec) << ec.message();
      uint8_t buf[128];
      // This triggers the dangling read_req_ bug on timeout.
      sock2->set_timeout(1);
      auto res = sock2->Recv(buf);
      ASSERT_FALSE(res.has_value()) << "Receive should fail on timeout";
      end_step();

      // Now try to acquire the lock. Since it was acquired by the other fiber in step #2,
      // this will stall. Make sure that we don't get spurios wakeups because of the socket.
      m1.lock();
      m1.unlock();
      ec = sock2->Close();
    });

    fb_client.Join();
    fb_server.Join();
  }
}

TEST_P(ProactorTest, DumpFiberStacks) {
  ProactorThread pth(0, proactor()->GetKind());

  Fiber fb = proactor()->LaunchFiber([&] {
    ThisFiber::SetName("migrated");
    int i = 42;
    ThisFiber::PrintLocalsCallback locals([&] { return absl::StrCat("i=", i, "\n"); });

    proactor()->Migrate(pth.get());
    ThisFiber::SleepFor(30ms);
  });

  fb2::PrintFiberStackTracesInThread();
  pth.get()->Await([]() { fb2::PrintFiberStackTracesInThread(); });

  fb.Join();
}

TEST_P(ProactorTest, Periodic) {
  unsigned cnt = 0;

  proactor()->Await([&] {
    auto task_id = proactor()->AddPeriodic(1, [&] { ++cnt; });
    ThisFiber::SleepFor(20ms);
    LOG(INFO) << "Canceling periodic";
    proactor()->CancelPeriodic(task_id);
    LOG(INFO) << "After canceling periodic";
  });
  LOG(INFO) << "Periodic finished";
  EXPECT_GT(cnt, 0u);
}

TEST_P(ProactorTest, Background) {
  auto fb = proactor()->LaunchFiber(
      Fiber::Opts{.priority = FiberPriority::BACKGROUND, .name = "background"}, [&] {
        EXPECT_EQ(ThisFiber::Priority(), FiberPriority::BACKGROUND);
        for (unsigned i = 0; i < 1000; ++i) {
          ThisFiber::Yield();
        }
      });
  fb.Join();
}

TEST_P(ProactorTest, Mixed) {
  vector<Fiber> fibers;
  for (size_t i = 0; i < 100u; i++) {
    Fiber::Opts opts{
        .priority = i % 2 == 0 ? FiberPriority::NORMAL : FiberPriority::BACKGROUND,  //
        .name = absl::StrCat("fb", i)                                                //
    };
    auto fb = proactor()->LaunchFiber(opts, [times = i * 2 + 500] {
      for (unsigned i = 0; i < times; ++i) {
        ThisFiber::Yield();
      };
    });
    fibers.emplace_back(std::move(fb));
  }
  JoinFibers(fibers);
}

TEST_P(ProactorTest, FiberFile) {
  string path = base::GetTestTempPath("fiber_write.bin");
  FiberQueueThreadPool tp(1);

  proactor()->Await([&] {
    auto res = OpenFiberWriteFile(path, &tp);
    ASSERT_TRUE(res.has_value()) << res.error().message();
    unique_ptr<io::WriteFile> file(std::move(res.value()));
    std::ignore = file->Close();
  });
}

TEST_P(ProactorTest, ReadyFdsDoNotStarveScheduler) {
  if (GetParam() == ProactorBase::IOURING) {
    GTEST_SKIP() << "Skipped test on uring";
  }

  EpollProactor* epoll_proactor = static_cast<EpollProactor*>(proactor());
  constexpr size_t kEvBatchSize = 128;
  auto run_case = [&](size_t ready_fd_count, uint32_t event_mask,
                      size_t callbacks_before_draining) {
    vector<int> event_fds(ready_fd_count);
    vector<int> write_fds(ready_fd_count);
    for (size_t i = 0; i < event_fds.size(); ++i) {
      int pipe_fds[2];
      ASSERT_EQ(0, pipe(pipe_fds)) << "pipe failed: " << strerror(errno);
      event_fds[i] = pipe_fds[0];
      write_fds[i] = pipe_fds[1];
    }

    Done fiber_finished;
    atomic_bool cancelled{false};
    atomic_uint completion_count{0};
    vector<unsigned> arm_indices(ready_fd_count);

    epoll_proactor->AwaitBrief([&] {
      for (size_t i = 0; i < event_fds.size(); ++i) {
        arm_indices[i] = epoll_proactor->Arm(
            event_fds[i],
            [&](uint32_t, int, EpollProactor*) {
              completion_count.fetch_add(1, memory_order_relaxed);
            },
            event_mask);
      }

      Fiber("ReadyFdDrainFb", [&] {
        while (completion_count.load(memory_order_relaxed) < callbacks_before_draining &&
               !cancelled.load(memory_order_acquire)) {
          ThisFiber::SleepFor(1ms);
        }

        if (!cancelled.load(memory_order_acquire)) {
          uint64_t val = 0;
          for (size_t i = 0; i < event_fds.size(); ++i) {
            EXPECT_EQ(sizeof(val), read(event_fds[i], &val, sizeof(val)));
            epoll_proactor->Disarm(event_fds[i], arm_indices[i]);
          }
        }
        fiber_finished.Notify();
      }).Detach();

      uint64_t val = 1;
      for (int fd : write_fds) {
        EXPECT_EQ(sizeof(val), write(fd, &val, sizeof(val)));
      }
    });

    bool success = fiber_finished.WaitFor(chrono::seconds(1));
    if (!success) {
      cancelled.store(true, memory_order_release);
      ASSERT_TRUE(fiber_finished.WaitFor(chrono::seconds(1)));
    }

    for (int fd : event_fds) {
      close(fd);
    }
    for (int fd : write_fds) {
      close(fd);
    }

    ASSERT_TRUE(success) << "epoll completion loop starved scheduler";
  };

  // Level-triggered epoll repeatedly reports unread pipes until the drain fiber runs.
  run_case(kEvBatchSize, EpollProactor::EPOLL_IN, 1);

  // An edge-triggered fourth batch must remain queued for the next loop iteration. If the
  // bounded drain polls it after the third batch without dispatching it, this fiber cannot drain.
  uint32_t edge_mask = EpollProactor::EPOLL_IN;
#ifdef __linux__
  edge_mask |= EPOLLET;
#endif
  run_case(4 * kEvBatchSize, edge_mask, 4 * kEvBatchSize);
}

// Stress test for SimpleChannel::Pop() TOCTOU race.
TEST_F(FiberTest, SimpleChannelPopRace) {
  constexpr unsigned kNumProducers = 4;
  constexpr unsigned kItemsPerProducer = 3;
  constexpr unsigned kIterations = 10000;
  constexpr int kExpectedTotal = kNumProducers * kItemsPerProducer;

  using Channel = SimpleChannel<int, base::mpmc_bounded_queue<int>>;

  auto proactor_threads = MakeProactorThreads(kNumProducers + 1, ProactorBase::EPOLL);

  for (unsigned iter = 0; iter < kIterations; iter++) {
    Channel channel(2, kNumProducers);
    int popped = 0;
    int missed = 0;

    vector<Fiber> fibers;

    // Consumer fiber on proactor 0.
    fibers.push_back(proactor_threads[0]->get()->LaunchFiber([&] {
      int val;
      while (channel.Pop(val))
        popped++;
      // Items found here were missed by Pop() due to the TOCTOU race.
      while (channel.TryPop(val))
        missed++;
    }));

    // Producer fibers on proactors 1..N.
    for (unsigned p = 0; p < kNumProducers; p++) {
      fibers.push_back(proactor_threads[p + 1]->get()->LaunchFiber([&] {
        for (unsigned i = 0; i < kItemsPerProducer; i++)
          channel.Push(1);
        channel.StartClosing();
      }));
    }

    JoinFibers(fibers);

    ASSERT_EQ(missed, 0) << "Pop() has a TOCTOU race: items pushed between "
                            "TryPop and IsClosing checks are lost, iter "
                         << iter;
    ASSERT_EQ(popped + missed, kExpectedTotal) << "Data loss at iteration " << iter;
  }
}

//
// Persistent Waiter Tests ---
//

TEST_F(FiberTest, PersistentWaiterNotifications) {
  EventCount ec;
  unsigned counter{};
  auto cb = [&counter] { ++counter; };
  detail::Waiter waiter{cb};

  {
    auto sub = ec.subscribe_persistent(&waiter);
    EXPECT_TRUE(waiter.IsLinked());
    EXPECT_TRUE(waiter.is_persistent());

    // A single persistent waiter can receive repeated notify() as well as notifyAll().
    ec.notify();
    ec.notify();
    EXPECT_EQ(counter, 2u);
    EXPECT_TRUE(waiter.IsLinked());
    for (unsigned i = 0; i < 3; ++i)
      ec.notifyAll();
    EXPECT_EQ(counter, 5u);
    EXPECT_TRUE(waiter.IsLinked());
    EXPECT_TRUE(waiter.is_persistent());

    // With a one-shot fiber behind the persistent waiter, only broadcast is safe.
    bool ready = false;
    Fiber fb(Launch::dispatch, "oneshot", [&] { ec.await([&] { return ready; }); });
#ifndef NDEBUG
    EXPECT_DEATH(ec.notify(), "causes starvation");
#endif
    ready = true;
    ec.notifyAll();
    fb.Join();
    EXPECT_EQ(counter, 6u);
    EXPECT_TRUE(waiter.IsLinked());
  }

  EXPECT_FALSE(waiter.IsLinked());
  EXPECT_FALSE(waiter.is_persistent());

  // Subsequent notifications must not reach the unlinked waiter.
  ec.notifyAll();
  EXPECT_EQ(counter, 6u);
}

TEST_F(FiberTest, PersistentWaiterSubKeyMoveAndReuse) {
  EventCount ec;
  unsigned counter{};
  auto cb = [&counter] { ++counter; };
  detail::Waiter waiter{cb};

  std::optional<EventCount::SubKey> holder;
  {
    auto sub = ec.subscribe_persistent(&waiter);
    holder.emplace(std::move(sub));
    // Original sub is moved-from; waiter must still be linked via holder.
  }

  EXPECT_TRUE(waiter.IsLinked());
  EXPECT_TRUE(waiter.is_persistent());
  ec.notifyAll();
  EXPECT_EQ(counter, 1u);

  // Destroy holder - should unlink.
  holder.reset();
  EXPECT_FALSE(waiter.IsLinked());
  EXPECT_FALSE(waiter.is_persistent());

  ec.notifyAll();
  EXPECT_EQ(counter, 1u);

  // Reuse the same waiter for a one-shot subscription.
  auto sub = ec.check_or_subscribe([&] { return false; }, &waiter);
  ASSERT_TRUE(sub.has_value());
  EXPECT_TRUE(waiter.IsLinked());
  EXPECT_FALSE(waiter.is_persistent());

  ec.notifyAll();
  // One-shot waiter should be unlinked after notification.
  EXPECT_FALSE(waiter.IsLinked());
  EXPECT_EQ(counter, 2u);
}

#if defined(__linux__) || defined(__FreeBSD__)

// Returns the list of cpus this process is allowed to run on.
static vector<unsigned> OnlineCpuList() {
  cpu_set_t allowed;
  CPU_ZERO(&allowed);
  CHECK_EQ(0, sched_getaffinity(0, sizeof(allowed), &allowed));
  vector<unsigned> online;
  for (unsigned c = 0; c < CPU_SETSIZE; ++c) {
    if (CPU_ISSET(c, &allowed))
      online.push_back(c);
  }
  return online;
}

class ProactorPoolCpuTest : public testing::TestWithParam<ProactorBase::Kind> {
 protected:
  static vector<int> PinnedCpus(size_t pool_size, const string& tail_cpus) {
    auto previous = absl::GetFlag(FLAGS_proactor_tail_cpus);
    absl::Cleanup restore = [&] { absl::SetFlag(&FLAGS_proactor_tail_cpus, previous); };
    absl::SetFlag(&FLAGS_proactor_tail_cpus, tail_cpus);

    unique_ptr<Pool> pool;
#ifdef __linux__
    if (GetParam() == ProactorBase::IOURING)
      pool.reset(Pool::IOUring(kRingDepth, pool_size));
    else
#endif
      pool.reset(Pool::Epoll(pool_size));
    pool->Run();
    vector<int> cpus(pool_size, -1);
    pool->AwaitBrief([&](unsigned index, ProactorBase*) { cpus[index] = sched_getcpu(); });
    pool->Stop();
    return cpus;
  }
};

INSTANTIATE_TEST_SUITE_P(Engines, ProactorPoolCpuTest, testing::ValuesIn(kBackends), BackendName);

// Verifies that proactor_tail_cpus pins the listed cpu(s) to the highest thread indices,
// and every other online cpu to the lower indices, in ascending order.
TEST_P(ProactorPoolCpuTest, TailCpus) {
  vector<unsigned> online = OnlineCpuList();
  if (online.size() < 2) {
    GTEST_SKIP() << "Needs at least 2 online cpus";
  }

  string tail = StrCat(online.front());
  vector<unsigned> expected = online;
  rotate(expected.begin(), expected.begin() + 1, expected.end());
  EXPECT_THAT(PinnedCpus(online.size(), tail), ElementsAreArray(expected));

  if (online.size() > 2) {
    // The tail still lands on the last thread when the pool is smaller than the CPU set.
    EXPECT_THAT(PinnedCpus(2, tail), ElementsAre(online[1], online[0]));
    // More tail CPUs than threads: fall back to the default ascending spread.
    EXPECT_THAT(PinnedCpus(2, absl::StrJoin(online, ",")), ElementsAre(online[0], online[1]));
  }
}

#endif  // defined(__linux__) || defined(__FreeBSD__)

}  // namespace fb2
}  // namespace util
