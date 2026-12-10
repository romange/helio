// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <pthread.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Waddress"
#include "base/function2.hpp"
#pragma GCC diagnostic pop

#include <absl/container/flat_hash_map.h>

#include <functional>

#include "base/mpmc_bounded_queue.h"
#include "util/fiber_socket_base.h"
#include "util/fibers/detail/result_mover.h"
#include "util/fibers/fibers.h"
#include "util/fibers/synchronization.h"

namespace util {
class LinuxSocketBase;

namespace fb2 {

// A proxy class that binds ProactorBase to fibers scheduler.
class ProactorDispatcher;

class ProactorBase {
  ProactorBase(const ProactorBase&) = delete;
  void operator=(const ProactorBase&) = delete;
  friend class ProactorDispatcher;

 public:
  enum { kTaskQueueLen = 256 };

  enum Kind { EPOLL = 1, IOURING = 2 };
  enum EpollFlags : uint8_t { EPOLL_IN = 1, EPOLL_OUT = 4 };

  // Corresponds to level 0.
  // Idle tasks will rest at least kIdleCycleMaxMicros / (2^level) time between runs.
  static const uint32_t kIdleCycleMaxMicros = 1000000u;

  // The "hottest" task can have this maxlevel.
  // In that case, proactor will always spin calling that task until it will cool down.
  static const uint32_t kOnIdleMaxLevel = 21;

  ProactorBase();
  virtual ~ProactorBase();

  // Runs the poll-loop. Stalls the calling thread which will become the "Proactor" thread.
  void Run();

  //! Signals proactor to stop. Does not wait for it.
  void Stop();

  //! Creates a new socket that can be used with this proactor.
  virtual FiberSocketBase* CreateSocket() = 0;

  /**
   * @brief Returns true if the called is running in this Proactor thread.
   *
   * @return true
   * @return false
   */
  bool InMyThread() const;

  // pthread id.
  pthread_t thread_id() const {
    return thread_id_;
  }

  int sys_tid() const {
    return sys_thread_id_;
  }

  static bool IsProactorThread() {
    return tl_info_.owner != nullptr;
  }

  // Returns thread-local instance of proactor in this thread.
  // Returns null if no Proactor is registered in this thread.
  static ProactorBase* me() {
    return tl_info_.owner;
  }

  static void RegisterSignal(std::initializer_list<uint16_t> signals, ProactorBase* proactor,
                             std::function<void(int)> cb);

  // Unregisters any callbacks assigned the the signals.
  // If ignore is true, installs SIG_IGN handler for the signals, otherwise SIG_DFL.
  static void ClearSignal(std::initializer_list<uint16_t> signals, bool install_ignore);

  // Returns an 0 <= index < N, where N is the number of proactor threads in the pool of called
  // from Proactor thread. Returns -1 if Proactor is not part of the pool.
  // Can be accessed from any thread.
  int32_t GetPoolIndex() const {
    return pool_index_;
  }

  bool IsTaskQueueFull() const {
    return task_queue_.is_full();
  }

  // Fire and forget - does not wait for the function to run called.
  // `f` should not block, lock on mutexes or Await.
  // Might block the calling fiber if the queue is full.
  // Returns false if the task was enqueued without waiting, true otherwise.
  template <typename Func> bool DispatchBrief(Func&& brief);

  // DispatchLocalBrief is similar to DispatchBrief but is used to dispatch tasks asynchronously
  // to the same proactor thread.
  // Unlike DispatchBrief, it never blocks, and if the task queue is full,
  // it will unload the queue by fetching and running tasks until there is space in the queue.
  template <typename Func> void DispatchLocalBrief(Func&& brief);

  //! Similarly to DispatchBrief but 'f' is wrapped in fiber.
  //! f is allowed to fiber-block or await.
  template <typename Func, typename... Args> void Dispatch(Func&& f, Args&&... args) {
    // Ideally we want to forward args into lambda but it's too complicated before C++20.
    // So I just copy them into capture.
    // We forward captured variables so we need lambda to be mutable.
    DispatchBrief([f = std::forward<Func>(f), args...]() mutable {
      Fiber("Dispatched", std::forward<Func>(f), std::forward<Args>(args)...).Detach();
    });
  }

  //! Similarly to DispatchBrief but waits 'f' to return.
  template <typename Func> auto AwaitBrief(Func&& brief) -> decltype(brief());

  // Runs possibly awaiting function 'f' safely in Proactor thread and waits for it to finish,
  // If we are in his thread already, runs 'f' directly, otherwise
  // runs it wrapped in a fiber. Should be used instead of 'AwaitBrief' when 'f' itself
  // awaits on something.
  // To summarize: 'f' may not block its thread, but allowed to block its fiber.
  template <typename Func> auto Await(Func&& f, const Fiber::Opts& = {}) -> decltype(f());

  // Please note that this function uses Await, therefore can not be used inside
  // Proactor main fiber (i.e. Async callbacks).
  template <typename... Args> Fiber LaunchFiber(Args&&... args) {
    Fiber fb;

    // It's safe to use & capture since we await before returning.
    AwaitBrief([&] { fb = Fiber(std::forward<Args>(args)...); });
    return fb;
  }

  using OnIdleTask = std::function<int32_t()>;
  using PeriodicTask = std::function<void()>;

  /**
   * @brief Adds a task that should run when Proactor loop is idle. The task should return
   *        a freqency level to run - between -1 and kOnIdleMaxLevel. A negative level will
   *        unregister the task. The level 0 is the least intense. The higher the level,
   *        the more frequenty the task will run with kOnIdleMaxLevel being the most intense.
   *        Another way to remove the task is to call RemoveOnIdleTask with the task id returned
   *        by this function.
   * @tparam Func
   * @param f
   * @return uint32_t an unique ids denoting this task. Should be passed to RemoveOnIdleTask().
   */
  uint32_t AddOnIdleTask(OnIdleTask f, std::string name = {});

  //! Must be called from the proactor thread.
  //! PeriodicTask should not block since it runs from I/O loop.
  uint32_t AddPeriodic(uint32_t ms, PeriodicTask f);

  //! Must be called from the proactor thread.
  //! Blocking until the task has been cancelled. Should not run directly from I/O loop
  //! i.e. only from Await or another fiber.
  void CancelPeriodic(uint32_t id);

  bool RemoveOnIdleTask(uint32_t id);

  // Migrates the calling fibers to the destination proactor.
  // Calling fiber must belong to this proactor.
  void Migrate(ProactorBase* dest);

  virtual Kind GetKind() const = 0;

  uint32_t task_queue_full_event_count() const {
    return tq_full_ev_.load(std::memory_order_relaxed);
  }

  uint32_t wakeup_event_count() const {
    return tq_wakeup_ev_.load(std::memory_order_relaxed);
  }

  uint32_t wakeup_skipped_event_count() const {
    return tq_wakeup_skipped_ev_.load(std::memory_order_relaxed);
  }

  struct Stats {
    uint64_t num_stalls = 0, completions_fetches = 0, loop_cnt = 0;
    uint64_t num_task_runs = 0, task_interrupts = 0;
    uint64_t num_completions = 0;

    // Number of times we called io_uring_submit_and_get_events(),
    // and number of SQES submitted.
    uint64_t uring_submit_calls = 0, uring_submit_sqes = 0;

    // Zero-copy send counters (io_uring only).
    uint64_t uring_zc_send_bytes = 0;
    uint64_t uring_zc_copied_sends = 0;
    uint64_t uring_zc_fallbacks = 0;
    Stats& operator+=(const Stats& other);
  };

  const Stats& stats() const {
    return stats_;
  }

  // Returns the idle ratio of the proactor thread. The number is between 0 and 1.
  double IdleRatio() const {
    return double(load_numerator_) / load_denominator_;
  }

  // Returns current busy cycles count since the last call to epoll_wait or equivalent.
  uint64_t GetCurrentBusyCycles() const;

  // Deprecated.
  void SetBusyPollUsec(uint32_t usec) {
  }

  // Adaptive idle polling, disabled when `max_usec` is 0 (the default). An idle loop also polls
  // while the time since its last useful work is below an adaptive window. When a wake from another
  // thread ends a sleep within `max_usec` of going idle, the window doubles (first to 50 usec),
  // capped at `max_usec`. After any idle period longer than `max_usec` it halves, dropping to 0
  // below 50 usec. I/O and timer wakes never grow it, so an idle proactor still sleeps.
  // Only UringProactor implements it. Must be called from the proactor thread.
  void SetAdaptivePollMaxUsec(uint32_t max_usec);

  // Returns the current adaptive poll window. Must be called from the proactor thread.
  uint64_t AdaptivePollUsec() const;

  struct AdaptivePollStats {
    uint64_t grows = 0, shrinks = 0;
  };

  // Must be called from the proactor thread.
  AdaptivePollStats adaptive_poll_stats() const {
    return adaptive_poll_stats_;
  }

  // Processes at most max_items I/O work items on this thread, without
  // switching fibers or waiting for I/O. One queued-submission flush counts as one item,
  // regardless of the number of SQEs submitted. Callbacks are atomic and run on the caller's stack.
  // The caller must hold no spinlock or other lock needed by a callback.
  // The caller must not hold an unprepared SubmitEntry, since queued SQEs may be submitted.
  // Does not run tasklets or perform L2 cleanup. This bounds processed item count, not callback,
  // submission, or kernel execution time. Returns whether any work was done.
  // Must not be called from the dispatcher fiber: it DCHECKs and returns false in release builds.
  // Must not be called from a FiberSwitchHook: during the SUSPEND event the suspending fiber is
  // still the active one, so a completion that targets it would skip its wakeup and the fiber
  // would never resume.
  bool RunBoundedWork(unsigned max_items = 16);

  // Issues a single CPU spin-wait hint (pause on x86, sb/isb on ARM).
  static void Pause();

 protected:
  enum { WAIT_SECTION_STATE = 1UL << 31 };
  static constexpr unsigned kMaxSpinLimit = 5;

  struct PeriodicItem {
    PeriodicTask task;

    // We must keep it as timespec because io-uring accesses timespec asynchronously
    // after the submition.
    struct timespec period;

    uint32_t val1;  // implementation dependent payload.
    uint32_t val2;  // implementation dependent payload.

    // for iouring the completions arrive asynchronously. We need to keep the reference count
    // to make sure this record is alive when the completion arrives.
    uint8_t ref_cnt = 1;
  };

  // Called only from external threads.
  virtual void WakeRing() = 0;
  virtual void MainLoop(detail::Scheduler* sched) = 0;

  // Returns pending submissions and work waiting for the next iteration of MainLoop(), see
  // DispatchPolicy::GetPendingWork(). Proactors add the I/O events they can count cheaply.
  virtual DispatchPolicy::PendingWork GetPendingWork() const {
    return {.tasks = !task_queue_.empty()};
  }

  ABSL_MUST_USE_RESULT virtual bool FlushSubmissions() {
    return false;
  }

  // Handles at most max_items I/O work items without waiting or switching fibers.
  virtual unsigned RunBoundedIoWork(unsigned max_items) = 0;

  void WakeupIfNeeded();

  virtual void SchedulePeriodic(uint32_t id, PeriodicItem* item) = 0;
  virtual void CancelPeriodicInternal(PeriodicItem* item) = 0;

  // Returns true if we should continue spinning or false otherwise.
  // TODO: this function assumes that the io loop progresses if it returns false.
  //       We should fix it by returning the next call time and handle it in the loop
  //       accordingly.
  bool RunOnIdleTasks();

  static uint64_t GetClockNanos() {
    // absl::GetCurrentTimeNanos() might be non-monotonic and sync with the system clock.
    // but it's much more efficient than clock_gettime.
    return absl::GetCurrentTimeNanos();
  }

  // Returns true if we should poll scheduler tasks that run periodically but not too often.
  bool ShouldPollL2Tasks(uint64_t now) const {
    return now - last_level2_cycle_ >= l2_poll_interval_cycles_;
  }

  // Runs all the tasks that should run periodically but not too often. Skips the run if
  // they recently run.
  // Returns true if there are fibers that became ready as a result.
  bool RunL2Tasks(detail::Scheduler* scheduler);

  void IdleEnd(uint64_t start);

  void ResetBusyPoll();

  // Returns true if an idle loop should keep polling instead of sleeping in the kernel.
  bool ShouldBusyPoll() const;

  // Updates the adaptive poll window after a kernel sleep. `idle_cycles` spans from the last
  // useful work until the wake; `remote_wake` is true if another thread woke this proactor.
  void AdaptPollWindow(uint64_t idle_cycles, bool remote_wake);

  uint64_t busy_poll_start_cycle() const {
    return busy_poll_start_cycle_;
  }

  pthread_t thread_id_ = 0U;
  int sys_thread_id_ = 0;
  int32_t pool_index_ = -1;
  int wake_fd_ = -1;
  bool is_stopped_ = true;

  std::atomic_uint32_t tq_seq_{0};
  std::atomic_uint32_t tq_full_ev_{0};            // task queue full events.
  std::atomic_uint32_t tq_wakeup_ev_{0};          // task queue wakeup events.
  std::atomic_uint32_t tq_wakeup_skipped_ev_{0};  // task queue wakeup prevented events.

  Stats stats_;

  // We use fu2 function to allow moveable semantics.
  using Fu2Fun =
      fu2::function_base<true /*owns*/, false /*non-copyable*/, fu2::capacity_fixed<16, 8>,
                         false /* non-throwing*/, false /* strong exceptions guarantees*/, void()>;
  struct Tasklet : public Fu2Fun {
    using Fu2Fun::Fu2Fun;
    using Fu2Fun::operator=;
  };
  static_assert(sizeof(Tasklet) == 32, "");

  using FuncQ = base::mpmc_bounded_queue<Tasklet>;

  FuncQ task_queue_;
  EventCount task_queue_avail_;

  uint32_t next_task_id_{1};

  // Runs tasks when there is available cpu time and no I/O events demand it.
  struct OnIdleWrapper {
    OnIdleTask task;
    std::string task_name;
    uint64_t next_ts;  // when to run the next time in cycles.
    uint32_t generation;

    bool IsValid(uint64_t curr_gen) const {
      return task && generation == curr_gen;
    }
  };

  std::vector<OnIdleWrapper> on_idle_arr_;
  uint32_t on_idle_next_ = 0;
  uint32_t on_idle_generation_ = 0;

  absl::flat_hash_map<uint32_t, PeriodicItem*> periodic_map_;
  uint64_t busy_poll_start_cycle_ = 0;
  uint64_t busy_poll_cycle_limit_ = 0;
  uint64_t adaptive_poll_cycles_ = 0;
  uint64_t adaptive_poll_start_cycles_ = 0;
  uint64_t adaptive_poll_max_cycles_ = 0;
  AdaptivePollStats adaptive_poll_stats_;
  uint64_t io_wait_end_cycle_ = 0;
  struct TLInfo {
    ProactorBase* owner = nullptr;
  };
  static __thread TLInfo tl_info_;

 private:
  template <typename Func> bool EmplaceTaskQueue(Func&& f) {
    if (task_queue_.try_enqueue(std::forward<Func>(f))) {
      WakeupIfNeeded();

      return true;
    }
    return false;
  }

  bool running_bounded_work_ = false;
  uint64_t last_level2_cycle_ = 0;
  uint64_t l2_poll_interval_cycles_ = 0;
  uint64_t cpu_measure_cycle_start_ = 0, cpu_idle_cycles_ = 0;
  uint64_t load_numerator_ = 0, load_denominator_ = 1;
};

class ProactorDispatcher : public DispatchPolicy {
 public:
  explicit ProactorDispatcher(ProactorBase* proactor) : proactor_(proactor) {
  }

 private:
  void Run(detail::Scheduler* sched);
  void Notify() final;

  PendingWork GetPendingWork() final {
    return proactor_->GetPendingWork();
  }

  ABSL_MUST_USE_RESULT bool FlushSubmissions() final {
    return proactor_->FlushSubmissions();
  }

  ProactorBase* proactor_;
};

// Implementation
// **********************************************************************
//

inline void ProactorBase::WakeupIfNeeded() {
  // Release: a proactor that reads this bump must also see the queued task. With relaxed ordering
  // ARM64 may expose the bump first, which likely caused the missed notifications seen there.
  // The proactors reset tq_seq_ with an RMW for the same reason, so a bump is never wiped unread.
  auto current = tq_seq_.fetch_add(2, std::memory_order_acq_rel);
  if (current == WAIT_SECTION_STATE) {
    // We protect WakeRing using tq_seq_. That means only one thread at a time
    // can enter here. Moreover tq_seq_ == WAIT_SECTION_STATE only when
    // proactor enters WAIT section, therefore we do not race over SQE ring with proactor thread.
    WakeRing();
  } else {
    tq_wakeup_skipped_ev_.fetch_add(1, std::memory_order_relaxed);
  }
}

template <typename Func> bool ProactorBase::DispatchBrief(Func&& f) {
  if (EmplaceTaskQueue(std::forward<Func>(f)))
    return false;

  tq_full_ev_.fetch_add(1, std::memory_order_relaxed);

  // If EventCount::Wait appears on profiler radar, it's most likely because the task queue is
  // too overloaded. It's either the CPU is overloaded or we are sending too many tasks through it.
  while (true) {
    EventCount::Key key = task_queue_avail_.prepareWait();

    if (EmplaceTaskQueue(std::forward<Func>(f))) {
      break;
    }
    task_queue_avail_.wait(key.epoch());
  }

  return true;
}

template <typename Func> void ProactorBase::DispatchLocalBrief(Func&& brief) {
  assert(InMyThread());
  while (true) {
    if (EmplaceTaskQueue(std::forward<Func>(brief)))
      return;

    Tasklet task;
    if (task_queue_.try_dequeue(task)) {
      task();
    }
  }
}

template <typename Func> auto ProactorBase::AwaitBrief(Func&& brief) -> decltype(brief()) {
  if (InMyThread()) {
    return brief();
  }

  if (IsProactorThread()) {
    // TODO:
  }

  using ResultType = decltype(brief());
  util::detail::ResultMover<ResultType> mover;
  Done done;

  // Store done-ptr by value to increase the refcount while lambda is running.
  DispatchBrief([&mover, brief = std::forward<Func>(brief), done]() mutable {
    mover.Apply(brief);
    done.Notify();
  });

  done.Wait();

  return std::move(mover).get();
}

// Runs possibly awating function 'f' safely in proactor thread and waits for it to finish,
// If we are in proactor thread already, runs 'f' directly, otherwise
// runs it wrapped in a fiber. Should be used instead of 'Await' when 'f' itself
// awaits on something.
// To summarize: 'f' should not block its thread, but allowed to block its fiber.
template <typename Func>
auto ProactorBase::Await(Func&& f, const Fiber::Opts& opts) -> decltype(f()) {
  if (InMyThread()) {
    return f();
  }

  using ResultType = decltype(f());
  util::detail::ResultMover<ResultType> mover;
  auto fb = LaunchFiber(opts, [&] { mover.Apply(std::forward<Func>(f)); });
  fb.Join();

  return std::move(mover).get();
}

}  // namespace fb2

// TODO:
using fb2::ProactorBase;

namespace detail {

// GLIBC/MUSL has 2 flavors of strerror_r.
// this wrappers work around these incompatibilities.
inline char const* strerror_r_helper(char const* r, char const*) noexcept {
  return r;
}

inline char const* strerror_r_helper(int r, char const* buffer) noexcept {
  return r == 0 ? buffer : "Unknown error";
}

inline std::string SafeErrorMessage(int ev) noexcept {
  char buf[128];

  return strerror_r_helper(strerror_r(ev, buf, sizeof(buf)), buf);
}

}  // namespace detail
}  // namespace util
