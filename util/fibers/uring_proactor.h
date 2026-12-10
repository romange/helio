// Copyright 2025, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <liburing.h>
#include <pthread.h>

#include "base/segment_pool.h"
#include "util/fibers/proactor_base.h"
#include "util/fibers/submit_entry.h"
#include "util/fibers/uring_types.h"

namespace util {
namespace fb2 {

namespace detail {
class Scheduler;
}

// Aligned buffer that is optionally part of registered buffer (io_uring_register_buffers)
// Deprecated in favor of RegisteredSlice;
struct UringBufDeprecated {
  io::MutableBytes bytes;           // buf, nbytes
  std::optional<unsigned> buf_idx;  // buf_idx
};

using UringBuf = UringBufDeprecated;

class UringProactor : public ProactorBase {
  UringProactor(const UringProactor&) = delete;
  void operator=(const UringProactor&) = delete;

 public:
  static constexpr unsigned kInvalidDirectFd = -1;

  UringProactor();
  ~UringProactor();

  void Init(unsigned pool_index, size_t ring_size, int wq_fd = -1);

  using IoResult = int;

  // detail::FiberInterface* is the current fiber.
  // IoResult is the I/O result of the completion event.
  // uint32_t - epoll flags.
  // uint32_t - the user tag supplied during event submission. See GetSubmitEntry below.
  using CbType =
      fu2::function_base<true /*owns*/, false /*non-copyable*/, fu2::capacity_fixed<16, 8>,
                         false /* aborts on undefined*/, false /* strong exceptions guarantees*/,
                         void(detail::FiberInterface*, IoResult, uint32_t, uint32_t) noexcept>;
  /**
   * @brief Get the Submit Entry object in order to issue I/O request.
   *
   * @param cb - completion callback.
   * @param submit_type - user tag to be supplied to the completion callback. This is useful to
   *                      distinguish between different CQEs when debugging problems.
   * @return SubmitEntry with initialized userdata.
   *
   */
  SubmitEntry GetSubmitEntry(CbType cb, uint32_t submit_tag = 0);

  // Returns number of entries available for submitting to io_uring.
  uint32_t GetSubmitRingAvailability() const {
    return io_uring_sq_space_left(&ring_);
  }

  // Waits till specified number of entries are available for submitting.
  // Returns true if preemption ocurred, false if io_uring has enough space from the beginning.
  bool WaitTillAvailable(uint32_t threshold) {
    return sqe_avail_.await([&] { return GetSubmitRingAvailability() >= threshold; });
  }

  bool HasPollFirst() const {
    return poll_first_;
  }

  bool HasBundleSupport() const {
    return bundle_f_;
  }

  bool HasDirectFD() const {
    return !register_fds_.empty();
  }

  bool HasSendZc() const {
    return send_zc_f_;
  }

  int ring_fd() const {
    return ring_.ring_fd;
  }

  // Returns direct fd or kInvalidDirectFd if it did not succeed.
  unsigned RegisterFd(int source_fd);

  // Returns a linux file descriptor given a valid fixed fd.
  int TranslateDirectFd(unsigned fixed_fd) const;

  // Unregisters a fixed fd. Returns linux fd or -1 if it did not succeed.
  int UnregisterFd(unsigned fixed_fd);

  LinuxSocketBase* CreateSocket() final;

  Kind GetKind() const final {
    return IOURING;
  }

  // Deprecated: not needed.
  void ConfigureSubmitWakeup(bool) {
  }

  // Deprecated: not needed.
  void ConfigureMsgRing(bool enable) {
  }

  // Deprecated: not needed.
  void SetSubmitQueueThreshold(uint32_t threshold) {
  }

  // Register buffer with given size and allocate backing storage, calls io_uring_register_buffers.
  // Returns 0 on success, errno on error.
  unsigned RegisterBuffers(size_t size);

  // Request buffer of given size from the buffer pool registered with RegisterBuffers.
  // Returns none if there's no space left in the pool.
  // Must be returned with ReturnBuffer.
  std::optional<UringBufDeprecated> RequestBuffer(size_t size);
  void ReturnBuffer(UringBufDeprecated buf);

  std::optional<RegisteredSlice> RequestRegisteredSlice(size_t size);
  void ReturnRegisteredSlice(RegisteredSlice buf);

  // Registers an iouring buffer ring (see io_uring_register_buf_ring(3)).
  // Available from kernel 5.19. nentries must be less than 2^15 and should be power of 2.
  // Registers a buffer ring with specified buffer group_id.
  // Returns 0 on success, errno on failure.
  int RegisterBufferRing(uint16_t group_id, uint16_t nentries, unsigned esize);

  static uint16_t BufRingIdFromFlags(uint32_t flags) {
    return static_cast<uint16_t>(flags >> IORING_CQE_BUFFER_SHIFT);
  }

  // Returns (ptr, segment_len) based on the received len and bufid.
  // Supports bundles and incremental buffers.
  std::pair<uint8_t*, uint32_t> BufRingGetBufPtr(uint16_t group_id, uint16_t bufid, uint32_t len);

  // Tracks the recv completion position. Required to synchronizing bundles or incremental buffers.
  // Returns the next bufid to use in case of bundles.
  uint16_t BufRingTrackRecvCompletion(uint16_t group_id, unsigned size, uint16_t bufid,
                                      bool incremental);

  // Returns bufring entry size for the given group_id.
  // -1 if group_id is invalid.
  int BufRingEntrySize(unsigned group_id) const;

  // Returns number of available entries at the time of the call.
  // Every time a kernel event with IORING_CQE_F_BUFFER is processed,
  // it consumes one or more entries from the buffer ring and available decreases.
  // ReplenishBuffer returns the entries back to the ring.
  // Returns number of available entries or -errno if group_id is invalid or kernel is too old.
  // Available since kernel 6.8.
  int BufRingAvailable(unsigned group_id) const;

  // Returns 0 on success, or -errno on failure.
  // See io_uring_prep_cancel(3) for flags.
  int CancelRequests(int fd, unsigned flags);

  using EpollCB = std::function<void(uint32_t)>;
  using EpollIndex = uintptr_t;
  EpollIndex EpollAdd(int fd, EpollCB cb, uint32_t event_mask);
  void EpollDel(EpollIndex id);

 private:
  friend class UringSocket;

  struct EpollEntry {
    EpollCB cb;
    int fd = -1;
    uint32_t event_mask = 0;

    int64_t index = -1;
  };

  void RearmEpoll(EpollEntry* entry);

  void ProcessCqeBatch(unsigned count, io_uring_cqe** cqes, detail::FiberInterface* current);
  unsigned ReapCompletions(unsigned count, unsigned max_items, io_uring_cqe** cqes,
                           detail::FiberInterface* current);

  void RegrowCentries();

  // Used with older kernels with msgring_f_ == 0.
  void ArmWakeupEvent();
  void SchedulePeriodic(uint32_t id, PeriodicItem* item) final;
  void CancelPeriodicInternal(PeriodicItem* item) final;

  void PeriodicCb(IoResult res, uint32_t task_id, PeriodicItem* item);

  unsigned RunBoundedIoWork(unsigned max_items) final;
  void MainLoop(detail::Scheduler* sched) final;
  void WakeRing() final;

  ABSL_MUST_USE_RESULT int SubmitPending();
  ABSL_MUST_USE_RESULT bool FlushSubmissions() final;

  // Counts unsubmitted SQEs separately from CQEs. Under DEFER_TASKRUN, completions are posted
  // only when we enter the kernel, which flags that some wait without telling how many, so
  // they count as one.
  DispatchPolicy::PendingWork GetPendingWork() const final {
    DispatchPolicy::PendingWork res = ProactorBase::GetPendingWork();
    unsigned kflags = IO_URING_READ_ONCE(*ring_.sq.kflags);
    res.submissions = io_uring_sq_ready(&ring_);
    res.io_events = io_uring_cq_ready(&ring_) +
                    ((kflags & (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW)) ? 1 : 0);
    return res;
  }

  io_uring ring_;

  uint8_t msgring_supported_f_ : 1;
  uint8_t poll_first_ : 1;
  uint8_t buf_ring_f_ : 1;
  uint8_t bundle_f_ : 1;
  uint8_t incremental_buf_ring_f_ : 1;
  // IORING_SETUP_TASKRUN_FLAG + COOP_TASKRUN enabled: kernel publishes
  // IORING_SQ_TASKRUN in sq_flags, so SubmitPending can skip the syscall when
  // SQ is empty and no task work or CQ overflow is pending. Otherwise we must
  // always enter the kernel.
  uint8_t taskrun_flag_f_ : 1;
  uint8_t send_zc_f_ : 1;
  uint8_t : 1;

  EventCount sqe_avail_;
  bool deferred_sqe_notify_ = false;

  struct CompletionEntry {
    CbType cb;

    // serves for linked list management.
    int64_t index = -1;
  };
  static_assert(sizeof(CompletionEntry) == 40, "");

  std::vector<CompletionEntry> centries_;
  std::vector<int> register_fds_;

  // we keep this vector only for iouring because its timers are one shot.
  // For epoll, periodic timers are refreshed automatically.
  // TODO: start using IORING_TIMEOUT_MULTISHOT (see io_uring_prep_timeout(3)).
  std::vector<std::pair<uint32_t, PeriodicItem*>> schedule_periodic_list_;

  struct BufRingGroup;

  std::vector<BufRingGroup> bufring_groups_;

  // Keeps track of requested buffers
  struct {
    uint8_t* backing = nullptr;
    base::SegmentPool segments;
  } buf_pool_;

  int32_t next_free_ce_ = -1;
  uint32_t pending_cb_cnt_ = 0;
  uint32_t pending_epoll_removals_ = 0;
  uint32_t next_free_index_ = 0;  // next available fd for register files.
  uint32_t direct_fds_cnt_ = 0;
  uint32_t get_entry_sq_full_ = 0, get_entry_await_ = 0;
  uint32_t epoll_add_id_ = 1;
  std::atomic_int64_t last_wake_ts_{0};
};

class FiberCall {
  FiberCall(const FiberCall&) = delete;
  void operator=(const FiberCall&) = delete;

 public:
  using IoResult = UringProactor::IoResult;

  explicit FiberCall(UringProactor* proactor, uint32_t timeout_msec = UINT32_MAX);

  ~FiberCall();

  SubmitEntry* operator->() {
    return &se_;
  }

  IoResult Get();

  uint32_t flags() const {
    return res_flags_;
  }

 private:
  SubmitEntry se_;

  detail::FiberInterface* me_;
  UringProactor::IoResult io_res_ = 0;
  uint32_t res_flags_ = 0;  // set by waker upon completion.
  bool was_run_ = false;
  timespec ts_;  // in case of timeout.
};

}  // namespace fb2
}  // namespace util
