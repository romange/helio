// Copyright 2023, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//
#include "util/fibers/fiberqueue_threadpool.h"

#include <absl/strings/str_cat.h>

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

void FiberQueue::Run() {
  static constexpr unsigned kBatchSize = 16;
  static constexpr unsigned kRunBudgetUsec = 1000;
  const uint64_t run_budget_cycles = base::CycleClock::FromUsec(kRunBudgetUsec);

  bool is_closed = false;
  Tasklet batch[kBatchSize];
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

      push_ec_.notifyAll();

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
