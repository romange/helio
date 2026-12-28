// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <atomic>
#include <boost/context/fiber.hpp>
#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>
#include <chrono>
#include <string>
#include <utility>

#include "base/cycle_clock.h"
#include "base/mpsc_intrusive_queue.h"
#include "base/pmr/memory_resource.h"
#include "util/fibers/detail/wait_queue.h"
#include "util/fibers/event_count.h"

namespace util {
namespace fb2 {

namespace detail {
class Scheduler;
}

enum class Launch {
  dispatch,  // switch to the fiber immediately
  post       // enqueue the fiber for activation but continue with the current fiber.
};

enum class FiberPriority : uint8_t {
  NORMAL = 0,      // default priority
  BACKGROUND = 1,  // background priority, runs when no NORMAL fibers are ready.
  HIGH = 2,        // High priority, activated earlier than other fibers.
};

enum class FiberSwitchHookEvent : uint8_t {
  SUSPEND,
  RESUME,
};

// Runs inside the fiber context switch path. The callback must not preempt. It must not run
// proactor completions either (ProactorBase::RunBoundedWork, or waiting on fb2::IoSpinLock):
// on SUSPEND the suspending fiber is still active, so a completion that wakes it is dropped.
struct FiberSwitchHook {
  using Callback = void (*)(FiberSwitchHookEvent) noexcept;

  Callback callback = nullptr;

  explicit operator bool() const noexcept {
    return callback != nullptr;
  }

  void Run(FiberSwitchHookEvent e) const noexcept;
};

// based on boost::context::fixedsize_stack but uses pmr::memory_resource for allocation.
class FixedStackAllocator {
 public:
  using stack_context = boost::context::stack_context;

  FixedStackAllocator(PMR_NS::memory_resource* mr, std::size_t size = 64 * 1024)
      : mr_(mr), size_(size) {
  }

  stack_context allocate() {
    void* vp = mr_->allocate(size_);
    stack_context sctx;
    sctx.size = size_;
    sctx.sp = static_cast<char*>(vp) + sctx.size;
    return sctx;
  }

  void deallocate(stack_context& sctx) BOOST_NOEXCEPT_OR_NOTHROW {
    void* vp = static_cast<char*>(sctx.sp) - sctx.size;
    mr_->deallocate(vp, sctx.size);
  }

 private:
  PMR_NS::memory_resource* mr_;
  std::size_t size_;
};

namespace detail {

using FI_ListHook =
    boost::intrusive::list_member_hook<boost::intrusive::link_mode<boost::intrusive::safe_link>>;

using FI_SleepHook =
    boost::intrusive::set_member_hook<boost::intrusive::link_mode<boost::intrusive::safe_link>>;

class Scheduler;

class FiberInterface {
  friend class Scheduler;

  static constexpr uint64_t kRemoteFree = 1;

 protected:
  // holds its own fiber_context when it's not active.
  // the difference between fiber_context and continuation is that continuation is launched
  // straight away via callcc and fiber is created without switching to it.

  // TODO: I still do not know how continuation_fcontext and fiber_fcontext achieve this
  // difference because their code looks very similar except some renaming.
  //
  // Important: this should be the first data member in the class,
  // because it should be destroyed the last:
  // It indirectly deallocates the memory that backs up this instance so other objects will become
  // garbage. We also solve this problem by moving the entry before calling the d'tor inside
  // intrusive_ptr_release but just in case we keep the ordering here as well.
  ::boost::context::fiber_context entry_;  // 8 bytes

 public:
  enum Type : uint8_t { MAIN, DISPATCH, WORKER };
  constexpr static int kScopeCount = 4;

  // public hooks for intrusive data structures.
  FI_ListHook list_hook;  // used to add to ready/terminate queues.
  FI_SleepHook sleep_hook;
  FI_ListHook fibers_hook;  // For a list of all fibers in the thread

  // init_count is the initial use_count of the fiber, dispatch fiber has count 0.
  FiberInterface(Type type, FiberPriority prio, uint32_t init_count,
                 std::string_view nm = std::string_view{});

  virtual ~FiberInterface();

  // Switch functions
  ::boost::context::fiber_context SwitchTo(uint64_t tsc);
  void SwitchToAndExecute(std::function<void()> fn);

  using PrintFn = std::function<void(FiberInterface*)>;

  // ExecuteInFiberStack function must be called from the thread where this fiber is running.
  // 'fn' should not preempt (i.e. should not use any fiber-blocking primitives),
  void ExecuteOnFiberStack(PrintFn fn);

  // Deprecated. Use detail::PrintAllFiberStackTraces() below.
  static void PrintAllFiberStackTraces();

  void Start(Launch launch);

  void Join();

  void Yield();

  // inline. Returns true if the fiber timed out by reaching tp. time_point::max() waits forever.
  bool WaitUntil(std::chrono::steady_clock::time_point tp);

  // Schedules another fiber without switching to it.
  // other can belong to another thread. With `to_front`, other is queued ahead of the ready
  // fibers of its priority on its thread.
  void ActivateOther(FiberInterface* other, bool to_front = false);

  void Suspend();

  // Detaches itself from the thread scheduler.
  void DetachScheduler();

  // Attaches itself to a thread scheduler and makes it ready to run.
  // Must be detached first.
  void AttachScheduler();

  bool IsDefined() const {
    return bool(entry_);
  }

  FiberPriority Priority() const {
    return prio_;
  }

  // We need refcounting for referencing handles via .
  friend void intrusive_ptr_add_ref(FiberInterface* ctx) noexcept {
    ctx->use_count_.fetch_add(1, std::memory_order_relaxed);
  }

  friend void intrusive_ptr_release(FiberInterface* ctx) noexcept {
    if (1 == ctx->use_count_.fetch_sub(1, std::memory_order_release)) {
      std::atomic_thread_fence(std::memory_order_acquire);

      // At this time, entry_ contains the jump point to a stack inside Terminate() right before
      // it returns (where it preempted).
      //
      // The order here is important:
      // When we get here
      // 1. we first move the entry out of the object, so that ~FiberInterface won't destroy it.
      // 2. Then we call the destructor
      // 3. Then we switch to entry and after the switch we release the stack as well.
      boost::context::fiber c = std::move(ctx->entry_);

      // destruct object
      ctx->~FiberInterface();

      // jumps back to end of the Terminate function,
      // exits the fiber and deallocates the stack.
      std::move(c).resume();
    }
  }

  Scheduler* scheduler() {
    return scheduler_;
  }

  Type type() const {
    return type_;
  }

  // For MPSCIntrusiveQueue queue.
#if defined(__clang__)
  // clang ubsan checks that dest is a proper object but it breaks with MPSCIntrusiveQueue
  // setting a stub.next field since the stub is not properly initialized.
  __attribute__((no_sanitize("undefined")))
#endif
  friend void MPSC_intrusive_store_next(FiberInterface* dest, FiberInterface* next_node) {
    dest->remote_next_.store(next_node, std::memory_order_relaxed);
  }

  friend FiberInterface* MPSC_intrusive_load_next(const FiberInterface& src) {
    return src.remote_next_.load(std::memory_order_acquire);
  }

  void SetName(std::string_view nm);

  const char* name() const {
    return name_;
  }

  uint32_t DEBUG_use_count() const {
    return use_count_.load(std::memory_order_relaxed);
  }

  Waiter CreateWaiter() {
    return Waiter{this};
  }

  // Like CreateWaiter(), but for a wait that ends with WaitUntil(): the notifier that pops the
  // waiter and the timeout race to claim the wait, and only the winner wakes us. So when we time
  // out, no activation is on its way to us, and a notifier that finds our waiter afterwards skips
  // it. Must be called before the waiter is linked.
  Waiter CreateClaimableWaiter() {
    wait_claim_.store(kClaimable, std::memory_order_relaxed);
    Waiter res{this};
    res.claimable_ = true;
    return res;
  }

  // Is called by `notifier` for our claimable waiter that it popped from its wait queue. Returns
  // false if our wait timed out, then `notifier` must not wake us.
  bool ClaimWaitForNotify(FiberInterface* notifier);

  // Embedded, zero-allocation blocking counter reused by every BlockingCounter constructed
  // while this fiber is active (see synchronization.h). Assumes no nested/concurrent
  // rounds on the same fiber - a round must finish (Wait() returns) before the next one
  // Start()s. This is enforced by EmbeddedBlockingCounter::Start()'s DCHECK in debug builds.
  EmbeddedBlockingCounter& blocking_counter() {
    return blocking_counter_;
  }

  // Must be called by a fiber that resumed on its own (e.g. timed out) after a remote waker had
  // detached it from a wait queue, before the fiber waits again. If the remote activation is
  // still in the remote queue, suspends until our scheduler pulls it from there.
  void AwaitRemoteWake();

  bool IsScheduledRemotely() const {
    return uint64_t(remote_next_.load(std::memory_order_relaxed)) != kRemoteFree;
  }

  uint32_t stack_size() const {
    return stack_size_;
  }

  uint64_t preempt_cnt() const {
    return preempt_cnt_;
  }

  FiberSwitchHook SetSwitchHook(FiberSwitchHook hook) noexcept {
    return std::exchange(switch_hook_, hook);
  }

  // Nesting depths of ScopeGuard, see fibers.h. Unlike the atomic section, they are kept per
  // fiber, because the guard stays alive while the fiber suspends or migrates to another thread.
  void EnterScope(uint8_t scope_id) {
    assert(scope_id < kScopeCount && scope_depth_[scope_id] < 255u);
    ++scope_depth_[scope_id];
  }

  void LeaveScope(uint8_t scope_id) {
    assert(scope_id < kScopeCount && scope_depth_[scope_id] > 0u);
    --scope_depth_[scope_id];
  }

  unsigned scope_depth(uint8_t scope_id) const {
    return scope_depth_[scope_id];
  }

  // Assigns a print callback that is called by Scheduler::PrintAllFiberStackTraces.
  // Please note that there can be at most one callback at any time during the lifetime of fiber.
  void SetPrintStacktraceCb(std::function<std::string()> cb) {
    (void)cb;
#ifndef NDEBUG
    stacktrace_print_cb_ = std::move(cb);
#endif
  }

  uintptr_t stack_bottom() const {
    return reinterpret_cast<uintptr_t>(stack_bottom_);
  }

  void CheckStackMargin();

  size_t GetStackMargin(const void* stack_address) const;

  static uint64_t TL_Epoch() {
    return tl.epoch;
  }

  uint64_t GetRunningTimeCycles() const;

  void SetReadyStart(uint64_t tsc) {
    ready_tsc_ = tsc;
  }

  // Sets the start of the CPU time measurement for active fiber.
  // Used externally for dispatch fiber only when it is activated after being blocked on
  // I/O wait.
  void SetCpuStart() {
    cpu_tsc_ = base::CycleClock::Now();
  }

 protected:
  static constexpr uint16_t kTerminatedBit = 0x1;
  static constexpr uint16_t kBusyBit = 0x2;

  // used to set up a critical section when scheduling a fiber from another thread.
  static constexpr uint16_t kScheduleRemote = 0x4;

  // Set with kScheduleRemote by ScheduleFromRemote(fibi, true): the owning thread queues the
  // fiber at the front when it pulls it from the remote queue.
  static constexpr uint16_t kWakeToFront = 0x8;

  // States of wait_claim_.
  enum WaitClaim : uint8_t { kNoClaim, kClaimable, kNotified, kTimedOut };

  // Is called by the scheduler when our wait timed out. Returns false if a notifier claimed our
  // wait first, then its activation wakes us.
  bool ClaimWaitForTimeout();

  ::boost::context::fiber_context Terminate();
  void InitStackBottom(uint8_t* stack_bottom, uint32_t stack_size);

  std::atomic<uint32_t> use_count_;  // used for intrusive_ptr refcounting.

#if 0
  // trace_ variable - used only for debugging purposes.
  enum TraceState : uint8_t {
    TRACE_NONE,
    TRACE_SLEEP_WAKE,
    TRACE_TERMINATE,
    TRACE_READY
  } trace_ = TRACE_NONE;
#define FIBER_TRACE(fi, state) (fi)->trace_ = (FiberInterface::state)
#else
#define FIBER_TRACE(fi, state) (void)0
#endif
  Type type_;

  // Who claimed our claimable wait (see CreateClaimableWaiter), reset when the wait ends. Unlike
  // flags_, which other threads modify at any time, only we and the claimants of our wait write it,
  // so a notifier on our thread needs no read-modify-write.
  std::atomic<uint8_t> wait_claim_{kNoClaim};

  std::atomic<uint16_t> flags_{0};

  // FiberInterfaces that join on this fiber to terminate are added here.
  WaitQueue join_q_;

  // See blocking_counter() above.
  EmbeddedBlockingCounter blocking_counter_;

  Scheduler* scheduler_ = nullptr;

  std::atomic<FiberInterface*> remote_next_{nullptr};

  // number of times this fiber was preempted.
  uint64_t preempt_cnt_ = 0;

  FiberSwitchHook switch_hook_;

  // used for sleeping with a timeout. Specifies the time when this fiber should be woken up.
  std::chrono::steady_clock::time_point tp_;

  // A timestamp counter when this fiber became active or suspended (in cycles).
  uint64_t cpu_tsc_ = 0;
  uint64_t ready_tsc_ = 0;

  char name_[24];
  FiberPriority prio_;

  // Number of bytes at the stack bottom filled with a pattern for CheckStackMargin.
  uint16_t stack_fill_ = 0;
  uint32_t stack_size_ = 0;
  uint8_t scope_depth_[kScopeCount] = {0};
  uint8_t* stack_bottom_ = nullptr;

  static __thread struct TL {
    uint64_t epoch = 0;
  } tl;

 private:
#ifndef NDEBUG
  std::function<std::string()> stacktrace_print_cb_;
#endif

  // Handles all the stats and also updates the involved data structure before actually switching
  // the fiber context. Returns the active fiber before the context switch.
  FiberInterface* SwitchSetup(uint64_t tsc);
};

template <typename Fn, typename... Arg> class WorkerFiberImpl : public FiberInterface {
  using FbCntx = ::boost::context::fiber_context;

 public:
  template <typename StackAlloc>
  WorkerFiberImpl(std::string_view name, FiberPriority prio,
                  const boost::context::preallocated& palloc, StackAlloc&& salloc, Fn&& fn,
                  Arg&&... arg)
      : FiberInterface(WORKER, prio, 1, name), fn_(std::forward<Fn>(fn)),
        arg_(std::forward<Arg>(arg)...) {
    stack_size_ = palloc.sctx.size;  // The whole stack size that was allocated for this fiber.
    InitStackBottom(reinterpret_cast<uint8_t*>(palloc.sp) - palloc.size, palloc.size);

    entry_ = FbCntx(std::allocator_arg, palloc, std::forward<StackAlloc>(salloc),
                    [this](FbCntx&& caller) { return run_(std::move(caller)); });
#if defined(BOOST_USE_UCONTEXT)
    entry_ = std::move(entry_).resume();
#endif
  }

 private:
  FbCntx run_(FbCntx&& c) {
    // assert(!c)  <- we never pass the caller,
    // because with update c_ with it before switching.
    {
      // fn and tpl must be destroyed before calling terminate()
      auto fn = std::move(fn_);
      auto arg = std::move(arg_);

#if defined(BOOST_USE_UCONTEXT)
      std::move(c).resume();
#endif
      std::apply(std::move(fn), std::move(arg));
    }

    return Terminate();
  }

  // Without decay - fn_ can be a reference, depending how a function is passed to the constructor.
  typename std::decay<Fn>::type fn_;
  std::tuple<std::decay_t<Arg>...> arg_;
};

template <typename FbImpl>
boost::context::preallocated MakePreallocated(const boost::context::stack_context& sctx) {
  // reserve space for FbImpl control structure. fb_impl_ptr points to the address where FbImpl
  // will be placed.
  uintptr_t fb_impl_ptr =
      (reinterpret_cast<uintptr_t>(sctx.sp) - sizeof(FbImpl)) & ~static_cast<uintptr_t>(0xff);

  // stack_bottom is the real pointer allocated by salloc.allocate()
  // sctx.sp, points to the top (right boundary) of the allocated region.
  // The deeper the stack grows, the closer it gets to the stack_bottom.
  uintptr_t stack_bottom = reinterpret_cast<uintptr_t>(sctx.sp) - static_cast<uintptr_t>(sctx.size);
  const std::size_t size = fb_impl_ptr - stack_bottom;  // effective stack size.

  // we place FbImpl object at the top of the stack.
  void* sp_ptr = reinterpret_cast<void*>(fb_impl_ptr);

  return boost::context::preallocated{sp_ptr, size, sctx};
}

template <typename StackAlloc, typename Fn, typename... Arg>
static WorkerFiberImpl<Fn, Arg...>* MakeWorkerFiberImpl(std::string_view name, FiberPriority prio,
                                                        StackAlloc&& salloc, Fn&& fn,
                                                        Arg&&... arg) {
  boost::context::stack_context sctx = salloc.allocate();
  using WorkerImpl = WorkerFiberImpl<Fn, Arg...>;
  boost::context::preallocated palloc = MakePreallocated<WorkerImpl>(sctx);

  void* obj_ptr = palloc.sp;  // copy because we move palloc.

  // placement new of context on top of fiber's stack.
  // note, that obj_ptr is not real top of the stack, because boost places more records below it.
  WorkerImpl* fctx = new (obj_ptr) WorkerImpl{name,
                                              prio,
                                              std::move(palloc),
                                              std::forward<StackAlloc>(salloc),
                                              std::forward<Fn>(fn),
                                              std::forward<Arg>(arg)...};
  return fctx;
}

FiberInterface* FiberActive() noexcept;
detail::Scheduler* FiberScheduler() noexcept;
void EnterFiberAtomicSection() noexcept;
void LeaveFiberAtomicSection() noexcept;
bool IsFiberAtomicSection() noexcept;

void PrintAllFiberStackTraces();
void ResetFiberRunSeq();

// Per-thread idle callback totals for the current dispatcher runtime interval.
struct OnIdleRunStats {
  uint64_t calls = 0;
  uint64_t cycles = 0;
  uint64_t max_cycles = 0;
  uint64_t slow_calls = 0;
  std::string worst_task;

  void Add(uint64_t task_cycles, uint64_t slow_warn_cycles, const std::string* task_name) {
    ++calls;
    cycles += task_cycles;
    slow_calls += task_cycles >= slow_warn_cycles;

    if (task_cycles > max_cycles) {
      max_cycles = task_cycles;
      if (!task_name)
        worst_task.clear();
      else if (task_cycles >= slow_warn_cycles)
        worst_task = *task_name;
    }
  }

  void Reset() {
    calls = cycles = max_cycles = slow_calls = 0;
    worst_task.clear();
  }
};

OnIdleRunStats& GetOnIdleRunStats();

// Runs fn on all fibers in the thread. See FiberInterface::ExecuteOnFiberStack for details.
void ExecuteOnAllFiberStacks(FiberInterface::PrintFn fn);

// A convenience function to improve the readability of the code.
void ActivateSameThread(FiberInterface* active, FiberInterface* other);

extern PMR_NS::memory_resource* default_stack_resource;
extern size_t default_stack_size;

}  // namespace detail
}  // namespace fb2
}  // namespace util

#ifndef __FIBERS_SCHEDULER_H__
#include "util/fibers/detail/fiber_interface_impl.h"
#endif
