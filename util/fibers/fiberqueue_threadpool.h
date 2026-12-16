// Copyright 2019, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//
#pragma once

#include "base/mpmc_bounded_queue.h"
#include "base/spinlock.h"
#include "util/fibers/detail/result_mover.h"
#include "util/fibers/park.h"
#include "util/fibers/synchronization.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Waddress"
#include "base/function2.hpp"
#pragma GCC diagnostic pop

namespace util {
namespace fb2 {
class FiberQueueThreadPool;

/**
 * @brief MPSC task queue serviced by one or more consumer fibers on a single thread.
 *
 * When the ring is full, Add() parks producers in FIFO order. Before running a batch, the
 * consumer fills the freed slots from waiters_ and wakes only the producers it served.
 * TryAdd() yields capacity to waiters unless it already passed the has_waiters_ check.
 *
 * AddSlow() rechecks capacity under the same lock that Refill() takes after draining:
 * either the consumer sees the waiter or the producer sees the free space and retries.
 *
 * Callable moves and destruction can run under push_mu_. They must be short, non-blocking,
 * non-throwing and must not switch fibers or re-enter the queue. The callback itself may block.
 */
class FiberQueue {
  friend class FiberQueueThreadPool;

  // Fixed-capacity, non-copyable, non-throwing callable. Callbacks up to 32 bytes are stored
  // inline (no heap allocation), unlike std::function.
  using Fu2Fun =
      fu2::function_base<true /* owns */, false /*non-copyable*/, fu2::capacity_fixed<32, 8>,
                         false /* non-throwing*/, false /* strong exceptions guarantees*/, void()>;

  struct Tasklet : public Fu2Fun {
    using Fu2Fun::Fu2Fun;
    using Fu2Fun::operator=;
  };

  static_assert(sizeof(Tasklet) == 48);

 public:
  explicit FiberQueue(unsigned queue_size = 128);

  template <typename F> bool TryAdd(F&& f) {
    // If producers are parked, free slots belong to them (see the class comment), so behave as if
    // the ring were full. try_enqueue() moves f only on success, so on failure the caller still
    // owns f and may retry or park with it.
    if (has_waiters_.load(std::memory_order_relaxed) || !queue_.try_enqueue(std::forward<F>(f)))
      return false;
    pull_ec_.notify();
    return true;
  }

  /**
   * @brief Submits a callback into the queue. Should not be called after calling Shutdown().
   *
   * @tparam F - callback type
   * @param f  - callback object
   * @return true if Add() parked, false if the task was enqueued without suspending.
   *         Add() parks at most once: when it returns, the task is already in the queue.
   */
  template <typename F> bool Add(F&& f) {
    if (TryAdd(std::forward<F>(f)))
      return false;
    return AddSlow(Tasklet(std::forward<F>(f)));
  }

  /**
   * @brief Sends f to consumer thread and waits for it to finish runnning.
   *
   * @tparam F
   * @param f - a callback
   * @return decltype(f())
   */
  template <typename F> auto Await(F&& f) -> decltype(f()) {
    Done done;
    using ResultType = decltype(f());
    util::detail::ResultMover<ResultType> mover;

    Add([&mover, f = std::forward<F>(f), done]() mutable {
      mover.Apply(f);
      done.Notify();
    });

    done.Wait();
    return std::move(mover).get();
  }

  /**
   * @brief Notifies Run() function to empty the queue and to exit.
   *        Does not block.
   */
  void Shutdown();

  void Run();

  static unsigned blocked_submitters() {
    return blocked_submitters_;
  }

 private:
  using FuncQ = base::mpmc_bounded_queue<Tasklet>;

  // A parked producer. Lives on the producer's stack for the duration of AddSlow(). Holds the task
  // that the consumer will move into the ring on the producer's behalf before waking it.
  struct Submitter : ParkNode {
    explicit Submitter(Tasklet&& task) : task(std::move(task)) {
    }
    Tasklet task;
  };

  // Slow path of Add(): either enqueues after all, or parks in the wait line until the consumer
  // has enqueued the task. Returns true if it parked.
  bool AddSlow(Tasklet task);

  // Called by the consumer after it dequeued `count` tasks. Moves up to `count` parked tasks into
  // the freed slots, oldest first, and wakes their producers.
  void Refill(unsigned count);

  FuncQ queue_;

  alignas(64) EventCount pull_ec_;  // Wakes a consumer when the ring becomes non-empty.

  // Equals !waiters_.empty(). Written under push_mu_; read without the lock by TryAdd() as the
  // admission gate. It is only a hint for newcomers: no wakeup depends on it, so relaxed is enough.
  alignas(64) std::atomic_bool has_waiters_{false};
  std::atomic_bool is_closed_{false};

  // Set by FiberQueueThreadPool. Notified after every drain so that any-worker submitters, which
  // do not join waiters_, can retry. nullptr for a standalone FiberQueue.
  EventCount* pool_space_ = nullptr;

  // Guards waiters_ and has_waiters_ writes. Wake fibers only after releasing the lock.
  alignas(64) base::TTASSpinLock push_mu_;
  // Producers parked until the consumer moves their tasks into the ring, oldest first. Shares a
  // cache line with its lock, away from has_waiters_, which every TryAdd() reads.
  ParkQueue waiters_;

  unsigned consumer_count_ = 0;  // Only accessed by Run() fibers on the consumer thread.

  static __thread unsigned blocked_submitters_;
};

// This thread pool has a global fiber-friendly queue for incoming tasks.
class FiberQueueThreadPool {
 public:
  explicit FiberQueueThreadPool(unsigned num_threads = 0, unsigned queue_size = 128);
  ~FiberQueueThreadPool();

  template <typename F> auto Await(F&& f) -> decltype(f()) {
    Done done;
    using ResultType = decltype(f());
    util::detail::ResultMover<ResultType> mover;

    Add([&, f = std::forward<F>(f), done]() mutable {
      mover.Apply(f);
      done.Notify();
    });

    done.Wait();
    return std::move(mover).get();
  }

  template <typename F> auto Await(size_t worker_index, F&& f) -> decltype(f()) {
    Done done;
    using ResultType = decltype(f());
    util::detail::ResultMover<ResultType> mover;

    Add(worker_index, [&, f = std::forward<F>(f), done]() mutable {
      mover.Apply(f);
      done.Notify();
    });

    done.Wait();
    return std::move(mover).get();
  }

  template <typename F> void Add(F&& f) {
    size_t start = next_index_.fetch_add(1, std::memory_order_relaxed) % worker_size_;
    Worker& main_w = workers_[start];
    while (true) {
      auto key = main_w.space.prepareWait();
      if (AddAnyWorker(start, std::forward<F>(f))) {
        break;
      }

      main_w.q->blocked_submitters_++;
      main_w.space.wait(key.epoch());
      main_w.q->blocked_submitters_--;
    }
  }

  /**
   * @brief Runs f on a worker pinned by "index". index does not have to be in range.
   *
   * @tparam F
   * @param index
   * @param f
   * @return true if Add() had to preempt, false is fast path without preemptions was executed.
   */
  template <typename F> bool Add(size_t index, F&& f) {
    return workers_[index % worker_size_].q->Add(std::forward<F>(f));
  }

  FiberQueue* GetQueue(size_t index) {
    return workers_[index % worker_size_].q.get();
  }

  void Shutdown();

 private:
  size_t wrapped_idx(size_t i) {
    return i < worker_size_ ? i : i - worker_size_;
  }

  template <typename F> bool AddAnyWorker(size_t start, F&& f) {
    for (size_t i = 0; i < worker_size_; ++i) {
      auto& w = workers_[wrapped_idx(start + i)];
      if (w.q->TryAdd(std::forward<F>(f))) {
        return true;
      }
    }
    return false;
  }

  void WorkerFunction(unsigned index);

  struct Worker {
    pthread_t tid;
    std::unique_ptr<FiberQueue> q;
    EventCount space;
  };

  std::unique_ptr<Worker[]> workers_;
  size_t worker_size_;

  std::atomic_ulong next_index_{0};
};

}  // namespace fb2
}  // namespace util
