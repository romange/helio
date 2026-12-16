// Copyright 2023, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//
#include "util/fibers/fiberqueue_threadpool.h"

#include <absl/strings/str_cat.h>

#include <mutex>
#include <thread>

#include "base/cycle_clock.h"
#include "base/pthread_utils.h"
#include "util/fibers/fibers.h"

namespace util {
namespace fb2 {

using namespace std;

__thread unsigned FiberQueue::blocked_submitters_ = 0;

FiberQueue::FiberQueue(unsigned queue_size) : queue_(queue_size) {
}

// The fast path failed: either the ring was full or other producers are already parked.
// Decide under push_mu_ whether to park, so that the decision cannot race with Refill().
bool FiberQueue::AddSlow(Tasklet task) {
  Submitter self(std::move(task));
  while (true) {
    {
      lock_guard lk(push_mu_);

      // Park behind existing waiters to preserve arrival order, or because there is no room.
      // See the class comment for why Refill() cannot miss us.
      if (!waiters_.empty() || queue_.is_full()) {
        if (waiters_.empty())
          has_waiters_.store(true, memory_order_relaxed);
        waiters_.Push(&self);
        break;
      }
    }

    // There is room and nobody is waiting. Retry the fast path; if another producer grabbed the
    // slot in the meantime, loop and re-evaluate.
    if (TryAdd(std::move(self.task)))
      return false;
  }

  // From here on, only the consumer touches `self`. It moves self.task into the ring and then
  // wakes us, so when Park() returns the task is already enqueued and `self` can be destroyed.
  ++blocked_submitters_;
  self.Park();
  --blocked_submitters_;
  return true;
}

// Hands up to `count` freed slots to parked producers, oldest first.
void FiberQueue::Refill(unsigned count) {
  WakeList wakes;
  {
    lock_guard lk(push_mu_);
    while (count-- && !waiters_.empty()) {
      // A TryAdd already past the gate can still take a slot. Leave the head in place
      // if the ring filled again.
      auto* head = static_cast<Submitter*>(waiters_.front());
      if (!queue_.try_enqueue(std::move(head->task)))
        break;
      waiters_.WakeOne(&wakes);
    }
    if (!wakes.empty() && waiters_.empty())
      has_waiters_.store(false, memory_order_relaxed);
  }
}

void FiberQueue::Run() {
  static constexpr unsigned kBatchSize = 16;
  static constexpr unsigned kRunBudgetUsec = 2000;  // 2ms uninterrupted run budget
  const uint64_t run_budget_cycles = base::CycleClock::FromUsec(kRunBudgetUsec);

  ++consumer_count_;
  bool is_closed = false;
  Tasklet batch[kBatchSize];
  static_assert(sizeof(batch) == 768);  // to make stack usage explicit.

  unsigned count = 0;

  auto cb = [&] {
    if (queue_.try_dequeue_sc(batch[0])) {
      count = 1;
      return true;
    }
    if (is_closed_.load(std::memory_order_acquire)) {
      is_closed = true;
      return true;
    }
    return false;
  };

  try {
    while (true) {
      pull_ec_.await(cb);

      if (is_closed)
        break;

      while (count < kBatchSize && queue_.try_dequeue_sc(batch[count])) {
        ++count;
      }

      // Hand the slots we just freed to parked producers before running the batch, not after.
      // Their tasks enter the ring now, and the producers can resume on their own threads while
      // we execute the batch, rather than waiting for it to finish.
      Refill(count);

      // Our batch may block. If work is still visible in the ring, pass the wakeup on to a peer
      // consumer: notifications are one per published task, and a peer that woke while the head
      // slot was claimed but not yet written has already gone back to sleep.
      if (consumer_count_ > 1 && !queue_.empty())
        pull_ec_.notify();

      // Any-worker submitters (FiberQueueThreadPool::Add without an index) are not in the wait
      // line. Let them retry; they may find room here or on another worker.
      if (pool_space_)
        pool_space_->notifyAll();

      for (unsigned i = 0; i < count; ++i) {
        batch[i]();
        // await() does not suspend while producers keep the queue nonempty.
        // Return to the dispatcher so I/O and timers can progress under load.
        if (ThisFiber::GetRunningTimeCycles() >= run_budget_cycles) {
          ThisFiber::Yield();
        }
      }
      count = 0;
    }
  } catch (const std::exception& ex) {
    LOG(FATAL) << "Exception " << ex.what();
  }
  --consumer_count_;
}

void FiberQueue::Shutdown() {
  is_closed_.store(true, memory_order_seq_cst);
  pull_ec_.notifyAll();
}

FiberQueueThreadPool::FiberQueueThreadPool(unsigned num_threads, unsigned queue_size) {
  if (num_threads == 0) {
    num_threads = std::thread::hardware_concurrency();
  }
  worker_size_ = num_threads;
  workers_.reset(new Worker[num_threads]);

  for (unsigned i = 0; i < num_threads; ++i) {
    string name = absl::StrCat("fq_pool", i);

    auto fn = std::bind(&FiberQueueThreadPool::WorkerFunction, this, i);
    workers_[i].q.reset(new FiberQueue(queue_size));
    workers_[i].q->pool_space_ = &workers_[i].space;
    workers_[i].tid = base::StartThread(name.c_str(), fn);
  }
}

FiberQueueThreadPool::~FiberQueueThreadPool() {
  VLOG(1) << "FiberQueueThreadPool::~FiberQueueThreadPool";

  Shutdown();
}

void FiberQueueThreadPool::Shutdown() {
  if (!workers_)
    return;

  for (size_t i = 0; i < worker_size_; ++i) {
    workers_[i].q->Shutdown();
  }

  for (size_t i = 0; i < worker_size_; ++i) {
    auto& w = workers_[i];
    pthread_join(w.tid, nullptr);
  }

  workers_.reset();
  VLOG(1) << "FiberQueueThreadPool::ShutdownEnd";
}

void FiberQueueThreadPool::WorkerFunction(unsigned index) {
  workers_[index].q->Run();

  VLOG(1) << "FiberQueueThreadPool::Exit";
}

}  // namespace fb2
}  // namespace util
