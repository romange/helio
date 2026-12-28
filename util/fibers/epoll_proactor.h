// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <chrono>

#include "util/fibers/proactor_base.h"

namespace util {
namespace fb2 {

namespace detail {
class Scheduler;
}

class EpollProactor : public ProactorBase {
 public:
  EpollProactor();
  ~EpollProactor();

  // should be called from the thread that owns this EpollProactor before calling Run.
  void Init(unsigned pool_index);

  using IoResult = int;

  // event_mask passed from epoll_event.events or from kevent.
  // int error is kevent specific.
  using CbType = std::function<void(uint32_t, int, EpollProactor*)>;

  // Event bit for a read half-close: EPOLLRDHUP on Linux. On kqueue, set with EPOLL_IN for EV_EOF
  // without an error on the read filter.
  static constexpr uint32_t kReadHangup = 0x2000;

  // kqueue only: set with EPOLL_OUT for EV_EOF without an error on the write filter.
  static constexpr uint32_t kWriteHangup = 0x4000;

  // Returns the handler id for the armed event.
  unsigned Arm(int fd, CbType cb, uint32_t event_mask);
  void Disarm(int fd, unsigned arm_index);

  // The timeout in milliseconds for polling events until `duration` passes, rounded up. Durations
  // that do not fit are capped, so the caller must recompute the timeout after an early wakeup.
  static int PollTimeoutMs(std::chrono::steady_clock::duration duration);

  int ev_loop_fd() const {
    return epoll_fd_;
  }

  Kind GetKind() const final {
    return EPOLL;
  }

 private:
  void DispatchCompletions(const void* cevents, unsigned count);

  unsigned RunBoundedIoWork(unsigned max_items) final;
  void MainLoop(detail::Scheduler* sched) final;

  // epoll can not tell whether events are ready without a syscall, so it assumes one is.
  DispatchPolicy::PendingWork GetPendingWork() const final {
    DispatchPolicy::PendingWork res = ProactorBase::GetPendingWork();
    res.io_events = 1;
    return res;
  }

  LinuxSocketBase* CreateSocket() final;
  void SchedulePeriodic(uint32_t id, PeriodicItem* item) final;
  void CancelPeriodicInternal(PeriodicItem* item) final;
  void WakeRing() final;
  void PeriodicCb(PeriodicItem* item);

  void RegrowCentries();
  void ArmWakeupEvent();

  int epoll_fd_ = -1;

  // friend class EpollFiberAlgo;
  struct CompletionEntry {
    CbType cb;
#if !defined(__linux__)
    uint32_t event_mask = 0;
#endif

    // serves for linked list management when unused. Also can store an additional payload
    // field when in flight.
    int32_t index = -1;
    int32_t unused = -1;
  };

  std::vector<CompletionEntry> centries_;
  int32_t next_free_ce_ = -1;
};

}  // namespace fb2
}  // namespace util
