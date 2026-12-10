// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "util/fibers/uring_proactor.h"

#include <absl/base/attributes.h>
#include <liburing.h>
#include <poll.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/syscall.h>

#include <bit>

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/histogram.h"
#include "base/logging.h"
#include "base/proc_util.h"
#include "util/fibers/detail/scheduler.h"
#include "util/fibers/uring_socket.h"

// We must ensure that there is no leakage of socket descriptors with enable_direct_fd enabled.
// See AcceptServerTest.Shutdown to trigger direct fd resize.
ABSL_FLAG(uint32_t, uring_direct_table_len, 0, "If positive create direct fd table of this length");
ABSL_FLAG(bool, uring_disable_iowait, false, "If true, disables iowait cpu accounting");

#define VPRO(verbosity) VLOG(verbosity) << "PRO[" << GetPoolIndex() << "] "

// #define CHECK_WAKE_LATENCY 1

using namespace std;

// #define DBG_EPOLL 1
namespace util {

using detail::SafeErrorMessage;

namespace fb2 {

static_assert(sizeof(FiberCall) == 48);

using detail::FiberInterface;

namespace {

void wait_for_cqe(io_uring* ring, unsigned wait_nr, __kernel_timespec* ts, sigset_t* sig = NULL) {
  struct io_uring_cqe* cqe_ptr = nullptr;

  int res = io_uring_wait_cqes(ring, &cqe_ptr, wait_nr, ts, sig);
  if (res < 0) {
    res = -res;
    LOG_IF(ERROR, res != EAGAIN && res != EINTR && res != ETIME) << SafeErrorMessage(res);
  }
}

constexpr uint64_t kIgnoreIndex = 0;
constexpr uint64_t kWakeIndex = 1;

constexpr uint64_t kUserDataCbIndex = 1024;
constexpr uint16_t kMsgRingSubmitTag = 1;
constexpr uint16_t kTimeoutSubmitTag = 2;
constexpr uint16_t kCqeBatchLen = 128;
constexpr size_t kAlign = 4096;
}  // namespace

struct UringProactor::BufRingGroup {
  io_uring_buf_ring* ring = nullptr;
  uint8_t* storage = nullptr;

  uint32_t entry_size = 0;

  // tracks the offset for incremental buffers.
  // See https://lore.gnuweeb.org/io-uring/20240824154555.110170-1-axboe@kernel.dk/
  uint32_t incr_offset = 0;

  // Tracks the head of the ring. Updated upon each multishot completion.
  // Relevant only for bundles.
  uint16_t cached_head = 0;

  uint8_t nentries_exp = 0;  // 2^nentries_exp is the number of entries.
  uint16_t reserved = 0;

  void AddToRing(uint16_t bid, uint16_t mask, uint16_t offset);

  uint16_t size() const {
    return 1U << nentries_exp;
  }

  const struct io_uring_buf& current_buf() const {
    return ring->bufs[cached_head & io_uring_buf_ring_mask(size())];
  }

  void AdvanceHead() {
    AddToRing(current_buf().bid, io_uring_buf_ring_mask(size()), 0);
    io_uring_buf_ring_advance(ring, 1);
    ++cached_head;
    incr_offset = 0;
  }

  // len is a positive result passed from the callback.
  pair<uint8_t*, uint32_t> GetBufPtr(uint16_t bid, uint32_t len);
};

void UringProactor::BufRingGroup::AddToRing(uint16_t bid, uint16_t mask, uint16_t offset) {
  uint8_t* cur_buf = storage + bid * entry_size;
  io_uring_buf_ring_add(ring, cur_buf, entry_size, bid, mask, offset);
}

pair<uint8_t*, uint32_t> UringProactor::BufRingGroup::GetBufPtr(uint16_t bid, uint32_t len) {
  DCHECK_LT(bid, size());

  DCHECK_EQ(bid, current_buf().bid);

  auto* start = storage + bid * entry_size + incr_offset;

  // Kernel sends us total len received that can overlap over multiple buffers and might need
  // alignment due to incr_offset. We adjust len and return the slice
  if (len + incr_offset > entry_size) {
    len = entry_size - incr_offset;
  }
  DCHECK(start + len <= storage + entry_size * size());
  return {start, len};
}

UringProactor::UringProactor() : ProactorBase() {
}

UringProactor::~UringProactor() {
  if (pending_epoll_removals_) {
    LOG(DFATAL) << "Pending epoll removals: " << pending_epoll_removals_;
  }

  CHECK(is_stopped_);
  if (thread_id_ != -1U) {
    if (buf_pool_.backing) {
      munmap(buf_pool_.backing, buf_pool_.segments.Size() * kAlign);
      io_uring_unregister_buffers(&ring_);
    }

    for (size_t i = 0; i < bufring_groups_.size(); ++i) {
      const auto& group = bufring_groups_[i];
      if (group.ring != nullptr) {
        io_uring_free_buf_ring(&ring_, group.ring, group.size(), i);
        delete[] group.storage;
      }
    }

    if (!register_fds_.empty()) {
      io_uring_unregister_files(&ring_);
    }
    io_uring_queue_exit(&ring_);
  }
  VLOG(1) << "Closing wake_fd " << wake_fd_ << " ring fd: " << ring_.ring_fd;
}

void UringProactor::Init(unsigned pool_index, size_t ring_size, int wq_fd) {
  CHECK_EQ(0U, ring_size & (ring_size - 1));
  CHECK_GE(ring_size, 8U);
  CHECK_EQ(0U, thread_id_) << "Init was already called";

  pool_index_ = pool_index;

  base::sys::KernelVersion kver;
  base::sys::GetKernelVersion(&kver);

  CHECK(kver.kernel > 5 || (kver.kernel == 5 && kver.major >= 10))
      << "Versions 5.10 or higher are supported";

  io_uring_params params;
  memset(&params, 0, sizeof(params));

  msgring_supported_f_ = 0;
  poll_first_ = 0;
  buf_ring_f_ = 0;
  bundle_f_ = 0;
  incremental_buf_ring_f_ = 0;
  taskrun_flag_f_ = 0;
  send_zc_f_ = 0;

  // If we setup flags that kernel does not recognize, it fails the setup call.
  if (kver.kernel > 5 || (kver.kernel == 5 && kver.major >= 19)) {
    params.flags |= IORING_SETUP_SUBMIT_ALL;
    // we can notify kernel that it can skip send/receive operations and do polling first.
    poll_first_ = 1;

    // io_uring_register_buf_ring is supported since 5.19.
    buf_ring_f_ = 1;

    // FLAGS_uring_direct_table_len is a failswitch to disable direct fds.
    register_fds_.resize(absl::GetFlag(FLAGS_uring_direct_table_len), -1);
  }

  if (kver.kernel > 6 || (kver.kernel == 6 && kver.major >= 1)) {
    // This has a positive effect on CPU usage, latency and throughput.
    // IORING_SETUP_TASKRUN_FLAG is required for the kernel to publish IORING_SQ_TASKRUN in
    // sq_flags so that io_uring_submit would enter kernel to fetch completions.
    params.flags |= (IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_COOP_TASKRUN |
                     IORING_SETUP_TASKRUN_FLAG | IORING_SETUP_SINGLE_ISSUER);
    taskrun_flag_f_ = 1;
  }

  // Officially it's from 6.12 but we take a margin here, just in case.
  if (kver.kernel > 6 || (kver.kernel == 6 && kver.major >= 14)) {
    incremental_buf_ring_f_ = 1;
  }

  // it seems that SQPOLL requires registering each fd, including sockets fds.
  // need to check if its worth pursuing.
  // For sure not in short-term.
  // params.flags = IORING_SETUP_SQPOLL;
  VLOG(1) << "Create uring of size " << ring_size;

  // If this fails with 'can not allocate memory' most probably you need to increase maxlock limit.
  int init_res = io_uring_queue_init_params(ring_size, &ring_, &params);
  if (init_res < 0) {
    init_res = -init_res;
    if (init_res == ENOMEM) {
      LOG(ERROR)
          << "io_uring does not have enough memory. That can happen when your max locked "
             "memory is too limited. If you run me via docker, try adding '--ulimit memlock=-1' to"
             "docker run command";
      exit(1);
    }
    LOG(FATAL) << "Error initializing io_uring: (" << init_res << ") "
               << SafeErrorMessage(init_res);
  }

  io_uring_probe* uring_probe = io_uring_get_probe_ring(&ring_);

  msgring_supported_f_ = io_uring_opcode_supported(uring_probe, IORING_OP_MSG_RING);
  // IORING_SEND_ZC_REPORT_USAGE was added in Linux 6.2.
  send_zc_f_ = (kver.kernel > 6 || (kver.kernel == 6 && kver.major >= 2)) &&
               io_uring_opcode_supported(uring_probe, IORING_OP_SEND_ZC) &&
               io_uring_opcode_supported(uring_probe, IORING_OP_SENDMSG_ZC);
  io_uring_free_probe(uring_probe);
  VLOG_IF(1, msgring_supported_f_) << "msgring supported!";

  unsigned req_feats = IORING_FEAT_SINGLE_MMAP | IORING_FEAT_FAST_POLL | IORING_FEAT_NODROP;
  CHECK_EQ(req_feats, params.features & req_feats)
      << "required feature feature is not present in the kernel";

  if (params.features & IORING_FEAT_RECVSEND_BUNDLE) {
    bundle_f_ = 1;
  }

  // io_uring_register_ring_fd "succeeds" on oracle linux 5.15 even though it should not
  // as this feature is available only from 5.18. The problem is that later during shutdown
  // io_uring_unregister_ring_fd deadlocks upon exit.
  if (kver.kernel >= 6) {
    int res = io_uring_register_ring_fd(&ring_);
    LOG_IF(WARNING, res < 0) << "io_uring_register_ring_fd failed: " << -res;

    if (absl::GetFlag(FLAGS_uring_disable_iowait)) {
      res = io_uring_set_iowait(&ring_, false);
      LOG_IF(WARNING, res < 0) << "Failed to disable iowait: " << -res;
    }
  }

  if (!register_fds_.empty()) {
    int res = io_uring_register_files(&ring_, register_fds_.data(), register_fds_.size());
    CHECK_EQ(0, res);
  }

  size_t sz = ring_.sq.ring_sz + params.sq_entries * sizeof(struct io_uring_sqe);
  LOG_FIRST_N(INFO, 1) << "IORing with " << params.sq_entries << " entries, allocated " << sz
                       << " bytes, cq_entries is " << *ring_.cq.kring_entries;

  ArmWakeupEvent();
  centries_.resize(params.sq_entries);  // .val = -1
  next_free_ce_ = 0;
  for (size_t i = 0; i < centries_.size() - 1; ++i) {
    centries_[i].index = i + 1;
  }

  thread_id_ = pthread_self();
  sys_thread_id_ = syscall(SYS_gettid);

  tl_info_.owner = this;
}

void UringProactor::ProcessCqeBatch(unsigned count, io_uring_cqe** cqes,
                                    detail::FiberInterface* current) {
  for (unsigned i = 0; i < count; ++i) {
    // copy cqe (16 bytes) because it helps when debugging, gdb can not access memory in kernel
    // space.
    io_uring_cqe cqe = *cqes[i];

    uint32_t user_data = cqe.user_data & 0xFFFFFFFF;
    uint32_t user_tag = cqe.user_data >> 32;
    if (user_data >= kUserDataCbIndex) {  // our heap range surely starts higher than 1k.
      if (ABSL_PREDICT_FALSE(cqe.user_data == UINT64_MAX)) {
        base::sys::KernelVersion kver;
        base::sys::GetKernelVersion(&kver);

        LOG(ERROR) << "Fatal error that is most likely caused by a bug in kernel.";

        LOG(ERROR) << "Kernel version: " << kver.kernel << "." << kver.major << "." << kver.minor;
        LOG(ERROR) << "If you are running on WSL2 or using Docker Desktop, try upgrading it "
                      "to kernel 5.15 or later.";
        LOG(ERROR) << "If you are running dragonfly - you can workaround the bug "
                      "with `--force_epoll` flag. Exiting...";
        exit(1);
      }

      size_t index = user_data - kUserDataCbIndex;
      DCHECK_LT(index, centries_.size());
      auto& e = centries_[index];

      DCHECK(e.cb) << index;

      if (cqe.flags & IORING_CQE_F_MORE) {
        // multishot operation. we keep the callback intact.
        e.cb(current, cqe.res, cqe.flags, user_tag);
      } else {
        CbType func = std::move(e.cb);

        // Set e to be the head of free-list.
        e.index = next_free_ce_;
        next_free_ce_ = index;
        --pending_cb_cnt_;
        func(current, cqe.res, cqe.flags, user_tag);
      }
      continue;
    }

    // We ignore ECANCELED because submissions with link_timeout that finish successfully generate
    // CQE with ECANCELED for the subsequent linked submission. See io_uring_enter(2) for more info.
    // ETIME is when a timer cqe fully completes.
    if (cqe.res < 0 && cqe.res != -ECANCELED && cqe.res != -ETIME) {
      LOG(WARNING) << "CQE error: " << -cqe.res << " cqe_type=" << user_tag;
    }

    if (user_data == kIgnoreIndex)
      continue;

    if (user_data == kWakeIndex) {
      // Path relevant only for older kernels. For new kernels we use MSG_RING.
      // We were woken up. Need to rearm wakeup poller.
      DCHECK_EQ(cqe.res, 8);
      DVLOG(2) << "PRO[" << GetPoolIndex() << "] Wakeup " << cqe.res << "/" << cqe.flags;

      ArmWakeupEvent();
      continue;
    }
    LOG(ERROR) << "Unrecognized user_data " << cqe.user_data;
  }
}

unsigned UringProactor::ReapCompletions(unsigned init_count, unsigned max_items,
                                        io_uring_cqe** cqes, detail::FiberInterface* current) {
  DCHECK_GT(init_count, 0U);
  unsigned batch_count = init_count;
  unsigned total = 0;
  do {
    ProcessCqeBatch(batch_count, cqes, current);
    io_uring_cq_advance(&ring_, batch_count);
    stats_.num_completions += batch_count;
    total += batch_count;
    if (total >= max_items)
      break;

    // There could be completions added during the processing of the batch,
    // so we check again.
    // A bounded slice only consumes visible CQEs here. The initial poll already serviced
    // deferred task work, so avoid another implicit GETEVENTS on an empty CQ.
    if (max_items != UINT_MAX && io_uring_cq_ready(&ring_) == 0)
      break;
    batch_count =
        io_uring_peek_batch_cqe(&ring_, cqes, std::min<unsigned>(kCqeBatchLen, max_items - total));
  } while (batch_count > 0);

  // In case some of the timer completions filled schedule_periodic_list_.
  for (auto& task_pair : schedule_periodic_list_) {
    SchedulePeriodic(task_pair.first, task_pair.second);
  }
  schedule_periodic_list_.clear();
  // Waking all SQ waiters is unbounded; leave it to the dispatcher.
  if (max_items == UINT_MAX)
    sqe_avail_.notifyAll();
  else
    deferred_sqe_notify_ = true;
  return total;
}

unsigned UringProactor::RunBoundedIoWork(unsigned max_items) {
  max_items = std::min<unsigned>(max_items, kCqeBatchLen);
  unsigned handled = 0;
  if (io_uring_sq_ready(&ring_) != 0) {
    int submitted = SubmitPending();
    if (submitted > 0) {
      // One nonwaiting submission batch counts as one work item. The ring may contain many SQEs.
      handled = 1;
      if (handled == max_items)
        return handled;
    }
  }

  if (io_uring_cq_ready(&ring_) == 0) {
    // SubmitPending() already entered the kernel; let the next slice check for its completions.
    if (handled)
      return handled;
    unsigned flags = IO_URING_READ_ONCE(*ring_.sq.kflags);
    if ((flags & (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW)) == 0)
      return 0;
    // min_complete is zero: service deferred kernel work, without waiting or submitting SQEs.
    int res = io_uring_get_events(&ring_);
    if (res < 0) {
      LOG_IF(DFATAL, res != -EINTR && res != -EBUSY) << "get_events failed: " << -res;
      return 0;
    }
    if (io_uring_cq_ready(&ring_) == 0)
      return 0;
  }
  io_uring_cqe* cqes[kCqeBatchLen];
  unsigned count = io_uring_peek_batch_cqe(&ring_, cqes, max_items - handled);
  if (!count)
    return handled;
  ++stats_.completions_fetches;
  return handled + ReapCompletions(count, max_items - handled, cqes, detail::FiberActive());
}

int UringProactor::SubmitPending() {
  // GETEVENTS also runs deferred kernel task work. It does not execute our completion callbacks.
  if (taskrun_flag_f_ && io_uring_sq_ready(&ring_) == 0) {
    unsigned kflags = IO_URING_READ_ONCE(*ring_.sq.kflags);
    if ((kflags & (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW)) == 0)
      return 0;
  }

  ++stats_.uring_submit_calls;
  int submitted = io_uring_submit_and_get_events(&ring_);
  if (submitted > 0) {
    stats_.uring_submit_sqes += submitted;
    DVLOG(3) << "Submitted " << submitted;
  } else if (submitted == -EBUSY) {
    VLOG(1) << "EBUSY " << io_uring_sq_ready(&ring_);
  } else if (submitted < 0 && submitted != -ETIME) {
    LOG(DFATAL) << "Error submitting to iouring: " << -submitted;
  }
  return submitted;
}

bool UringProactor::FlushSubmissions() {
  int submitted = SubmitPending();
  return submitted >= 0 && io_uring_sq_ready(&ring_) == 0;
}

SubmitEntry UringProactor::GetSubmitEntry(CbType cb, uint32_t submit_tag) {
  io_uring_sqe* res = io_uring_get_sqe(&ring_);
  if (res == NULL) {
    ++get_entry_sq_full_;
    int submitted = SubmitPending();
    if (submitted > 0) {
      res = io_uring_get_sqe(&ring_);
    } else {
      LOG(FATAL) << "Fatal error submitting to iouring: " << -submitted;
    }
  }

  memset(res, 0, sizeof(io_uring_sqe));

  if (cb) {
    if (next_free_ce_ < 0) {
      RegrowCentries();
      DCHECK_GT(next_free_ce_, 0);
    }
    res->user_data = (next_free_ce_ + kUserDataCbIndex) | (uint64_t(submit_tag) << 32);
    DCHECK_LT(unsigned(next_free_ce_), centries_.size());

    auto& e = centries_[next_free_ce_];
    DCHECK(!e.cb);  // cb is undefined.
    DVLOG(3) << "GetSubmitEntry: index: " << next_free_ce_;

    next_free_ce_ = e.index;
    e.cb = std::move(cb);
    ++pending_cb_cnt_;
  } else {
    res->user_data = kIgnoreIndex | (uint64_t(submit_tag) << 32);
  }

  return SubmitEntry{res};
}

unsigned UringProactor::RegisterBuffers(size_t size) {
  size = (size + kAlign - 1) / kAlign * kAlign;

  // Use mmap to create the backing
  void* ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (ptr == MAP_FAILED) {
    LOG(ERROR) << "Could not mmap " << size << " bytes";
    return errno;
  }

  iovec vec{ptr, size};
  int res = io_uring_register_buffers(&ring_, &vec, 1);
  if (res < 0) {
    LOG(ERROR) << "Error calling io_uring_register_buffers: " << SafeErrorMessage(-res);
    munmap(ptr, size);
    return -res;
  }

  buf_pool_.backing = reinterpret_cast<uint8_t*>(ptr);
  buf_pool_.segments.Grow(size / kAlign);

  return 0;
}

std::optional<UringBuf> UringProactor::RequestBuffer(size_t size) {
  if (buf_pool_.backing) {
    // We keep track not of bytes, but 4kb segments and round up
    size_t segment_cnt = (size + kAlign - 1) / kAlign;
    if (auto offset = buf_pool_.segments.Request(segment_cnt)) {
      uint8_t* ptr = buf_pool_.backing + *offset * kAlign;
      return UringBuf{{ptr, segment_cnt * kAlign}, 0};
    }
  }
  return std::nullopt;
}

void UringProactor::ReturnBuffer(UringBuf buf) {
  DCHECK(buf.buf_idx);

  size_t segments = (buf.bytes.data() - buf_pool_.backing) / kAlign;
  buf_pool_.segments.Return(segments);
}

optional<RegisteredSlice> UringProactor::RequestRegisteredSlice(size_t size) {
  if (buf_pool_.backing) {
    // We keep track not of bytes, but 4kb segments and round up
    size_t segment_cnt = (size + kAlign - 1) / kAlign;
    if (auto offset = buf_pool_.segments.Request(segment_cnt)) {
      uint8_t* ptr = buf_pool_.backing + *offset * kAlign;
      return RegisteredSlice{{ptr, segment_cnt * kAlign}, 0};
    }
  }
  return std::nullopt;
}

void UringProactor::ReturnRegisteredSlice(RegisteredSlice buf) {
  size_t segments = (buf.bytes.data() - buf_pool_.backing) / kAlign;
  buf_pool_.segments.Return(segments);
}

int UringProactor::RegisterBufferRing(uint16_t group_id, uint16_t nentries, unsigned esize) {
  CHECK_LT(nentries, 32768u);
  CHECK_EQ(0, nentries & (nentries - 1));  // power of 2.
  DCHECK(InMyThread());

  if (buf_ring_f_ == 0)
    return EOPNOTSUPP;

  if (bufring_groups_.size() <= group_id) {
    bufring_groups_.resize(group_id + 1);
  }

  static_assert(sizeof(BufRingGroup) == 32);
  auto& buf_group = bufring_groups_[group_id];
  CHECK(buf_group.ring == nullptr);

  int err = 0;

  int br_flags = 0;
  if (incremental_buf_ring_f_) {
    br_flags |= IOU_PBUF_RING_INC;
  }
  buf_group.ring = io_uring_setup_buf_ring(&ring_, nentries, group_id, br_flags, &err);

  if (buf_group.ring == nullptr) {
    return -err;  // err is negative.
  }

  err = io_uring_buf_ring_available(&ring_, buf_group.ring, group_id);
  DCHECK_EQ(0, err);

  unsigned mask = io_uring_buf_ring_mask(nentries);
  buf_group.storage = new uint8_t[size_t(nentries) * esize];
  buf_group.nentries_exp = absl::bit_width(nentries) - 1;
  buf_group.entry_size = esize;

  // buffers are ordered nicely at first, in sequential order inside a single range
  // but when we return them back to bufring, then will be reordered because
  // CQEs complete in arbitrary order.
  for (unsigned i = 0; i < nentries; ++i) {
    buf_group.AddToRing(i, mask, i);
  }

  // return the ownership to the ring.
  io_uring_buf_ring_advance(buf_group.ring, nentries);
  err = io_uring_buf_ring_available(&ring_, buf_group.ring, group_id);
  DCHECK_EQ(nentries, err);

  return 0;
}

pair<uint8_t*, uint32_t> UringProactor::BufRingGetBufPtr(uint16_t group_id, uint16_t bufid,
                                                         uint32_t len) {
  DCHECK_LT(group_id, bufring_groups_.size());
  auto& buf_group = bufring_groups_[group_id];

  // It might happen that kernel decides to advance the ring position and it sends us the next
  // buffer id. Sync our state accordingly.
  if (buf_group.current_buf().bid != bufid) {
    buf_group.AdvanceHead();
    DCHECK_EQ(buf_group.current_buf().bid, bufid);
  }
  return buf_group.GetBufPtr(bufid, len);
}

uint16_t UringProactor::BufRingTrackRecvCompletion(uint16_t group_id, unsigned size, uint16_t bufid,
                                                   bool incremental) {
  DCHECK_LT(group_id, bufring_groups_.size());
  auto& buf_group = bufring_groups_[group_id];

  DCHECK_EQ(bufid, buf_group.current_buf().bid);

  // The rules for incremental buffers are somewhat confusing with bundles.
  // Without bundles, it's simple - as we receive IORING_CQE_F_BUF_MORE in flags,
  // which is passed as "incremental" here. But with bundles, we do not get that flag
  // for some reason and it's just assumed that the last segment in the bundle
  // is incremental if its size less than the buffer size.
  if (incremental_buf_ring_f_ && incremental &&
      buf_group.incr_offset + size < buf_group.entry_size) {
    // incremental buffer - we need to update the offset.
    buf_group.incr_offset += size;
    DVLOG(1) << "Still using " << bufid << " with offset " << buf_group.incr_offset;
  } else {
    DVLOG(1) << "Advancing buf ring head from " << buf_group.cached_head;
    buf_group.AdvanceHead();
    bufid = buf_group.current_buf().bid;  // next buffer id.
  }
  return bufid;
}

int UringProactor::BufRingEntrySize(unsigned group_id) const {
  return group_id < bufring_groups_.size() && bufring_groups_[group_id].ring != nullptr
             ? bufring_groups_[group_id].entry_size
             : -1;
}

int UringProactor::BufRingAvailable(unsigned group_id) const {
  DCHECK_LT(group_id, bufring_groups_.size());
  auto& buf_group = bufring_groups_[group_id];

  int res = io_uring_buf_ring_available(const_cast<io_uring*>(&ring_), buf_group.ring, group_id);
  return res;
}

int UringProactor::CancelRequests(int fd, unsigned flags) {
  io_uring_sync_cancel_reg reg_arg;
  memset(&reg_arg, 0, sizeof(reg_arg));
  reg_arg.timeout.tv_nsec = -1;
  reg_arg.timeout.tv_sec = -1;
  reg_arg.flags = flags;
  reg_arg.fd = fd;

  return io_uring_register_sync_cancel(&ring_, &reg_arg);
}

UringProactor::EpollIndex UringProactor::EpollAdd(int fd, EpollCB cb, uint32_t event_mask) {
  CHECK_GT(event_mask, 0U);

  EpollEntry* entry = new EpollEntry();
  entry->cb = std::move(cb);
  entry->fd = fd;
  entry->event_mask = event_mask;

  RearmEpoll(entry);
#ifdef DBG_EPOLL
  LOG(INFO) << "EpollAdd fd " << fd << ", entry: " << entry << ", entry->index: " << entry->index;
#endif
  return reinterpret_cast<EpollIndex>(entry);
}

void UringProactor::RearmEpoll(EpollEntry* entry) {
  auto uring_cb = [entry, this](detail::FiberInterface* p, IoResult res, uint32_t flags,
                                uint32_t) noexcept {
#if DBG_EPOLL
    LOG(INFO) << "Epoll CB " << entry << " res:" << res << " flags " << flags;
#endif

    // EpollDel was called: no more notifications. The request's last CQE frees the entry, be it
    // ECANCELED from POLL_REMOVE or a multishot poll that the kernel ended, e.g. on CQ overflow.
    if (!entry->cb) {
      if ((flags & IORING_CQE_F_MORE) == 0) {
        LOG_IF(ERROR, res < 0 && res != -ECANCELED) << "EpollDel: unexpected error " << -res;
        pending_epoll_removals_--;
        delete entry;
      }
      return;
    }

    if (res >= 0) {
      CHECK(entry->cb);
      entry->cb(res);
      if ((flags & IORING_CQE_F_MORE) == 0) {
        // Kernel stopped multishot poll. Re-register.
        RearmEpoll(entry);
      }
    } else {
      res = -res;
      LOG_IF(ERROR, res != ECANCELED) << "EpollAdd: unexpected error " << res;
      static_cast<UringProactor*>(ProactorBase::me())->pending_epoll_removals_--;
      delete entry;
    }
  };

  SubmitEntry se = GetSubmitEntry(std::move(uring_cb), epoll_add_id_++);
  se.PrepPollAdd(entry->fd, entry->event_mask);
  entry->index = se.sqe()->user_data;
  se.sqe()->len = IORING_POLL_ADD_MULTI;
}

void UringProactor::EpollDel(EpollIndex id) {
  EpollEntry* entry = reinterpret_cast<EpollEntry*>(id);
  uint64_t uid = entry->index;
  int fd = entry->fd;

  // using io_uring_register_sync_cancel is not applicable here because of several reasons:
  // 1. it can race with EpollAdd requests that has not been processed yet, which will result
  //    with missing cancellation.
  // 2. It may race with callbacks that are already being in the completion queue.
  //    Imagine for example the peer shuts down the socket and we have a pending POLLHUP
  //    notification. io_uring_register_sync_cancel won't cancel the notification that is already
  //    in the queue.
  // Both scenarios lead to data race and crash as we delete the "entry" object at the end of
  // the call.

  // When using async POLL_REMOVE we **try** to guarantee serialized order.
  // The assumption is that callback will always run after issuing PrepPollRemove.
  IoResult res;
  pending_epoll_removals_++;

  // No notifications from now on. The request's last CQE frees the entry, possibly before
  // POLL_REMOVE completes, so the entry is not touched below.
  entry->cb = nullptr;

  do {
    FiberCall fc(this);
    fc->PrepPollRemove(uid);
    // IOSQE_IO_DRAIN does not work with POLL_REMOVE for some reason - it deadlocks.

#ifdef DBG_EPOLL
    LOG(INFO) << "Before calling PrepPollRemove fd: " << fd;
#endif
    res = fc.Get();
  } while (res == -EALREADY);

  // ENOENT: the kernel already ended the multishot poll; its queued last CQE frees the entry.
  VLOG_IF(1, res == -ENOENT) << "EpollDel: poll already ended " << fd;
  LOG_IF(ERROR, res < 0 && res != -ENOENT) << "EpollDel: unexpected result " << fd << " " << res;

#ifdef DBG_EPOLL
  LOG(INFO) << "EpollDel fd: " << fd << " uid: " << uid << " entry: " << entry;
#endif
}

void UringProactor::RegrowCentries() {
  size_t prev = centries_.size();
  VLOG(1) << "RegrowCentries from " << prev << " to " << prev * 2
          << " pending cb-cnt: " << pending_cb_cnt_;

  centries_.resize(prev * 2);  // grow by 2.
  next_free_ce_ = prev;
  for (; prev < centries_.size() - 1; ++prev)
    centries_[prev].index = prev + 1;
}

void UringProactor::ArmWakeupEvent() {
  struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
  CHECK_NOTNULL(sqe);

  io_uring_prep_poll_add(sqe, wake_fd_, POLLIN);
  uint8_t flag = 0;
  sqe->user_data = kIgnoreIndex;
  sqe->flags |= (flag | IOSQE_IO_LINK);
  sqe = io_uring_get_sqe(&ring_);

  // drain the signal.
  // we do not have to use threadlocal but we use it for performance reasons
  // to reduce cache thrashing.
  static thread_local uint64_t donot_care;
  io_uring_prep_read(sqe, wake_fd_, &donot_care, 8, 0);
  sqe->user_data = kWakeIndex;
  sqe->flags |= flag;
}

void UringProactor::SchedulePeriodic(uint32_t id, PeriodicItem* item) {
  VPRO(2) << "SchedulePeriodic " << id;

  SubmitEntry se = GetSubmitEntry(
      [this, id, item](detail::FiberInterface*, IoResult res, uint32_t flags, uint32_t) noexcept {
        this->PeriodicCb(res, id, std::move(item));
      });

  se.PrepTimeout(&item->period, false);
  DVLOG(2) << "Scheduling timer " << item << " userdata: " << se.sqe()->user_data;
  item->ref_cnt = 2;  // one for the map and one for the callback.
  item->val1 = se.sqe()->user_data;
}

void UringProactor::PeriodicCb(IoResult res, uint32 task_id, PeriodicItem* item) {
  if (item->ref_cnt <= 1) {  // has been removed from the map.
    delete item;
    return;
  }

  // -ECANCELED can happen only if in_map is false and it's handled above.
  CHECK_EQ(res, -ETIME);

  DCHECK(periodic_map_.find(task_id) != periodic_map_.end());
  DCHECK(item->task);
  item->task();

  schedule_periodic_list_.emplace_back(task_id, item);
}

void UringProactor::CancelPeriodicInternal(PeriodicItem* item) {
  auto* me = detail::FiberActive();
  auto cb = [me](detail::FiberInterface* current, IoResult res, uint32_t flags, uint32_t) noexcept {
    ActivateSameThread(current, me);
  };
  uint32_t val1 = item->val1;
  SubmitEntry se = GetSubmitEntry(std::move(cb));

  DVLOG(1) << "Cancel timer " << val1 << ", cb userdata: " << se.sqe()->user_data;
  se.PrepTimeoutRemove(val1);  // cancel using userdata id sent to io-uring.
  me->Suspend();
}

unsigned UringProactor::RegisterFd(int source_fd) {
  if (register_fds_.empty())
    return kInvalidDirectFd;

  // TODO: to create a linked list from free fds.
  auto next = std::find(register_fds_.begin() + next_free_index_, register_fds_.end(), -1);
  if (next == register_fds_.end())  // it is not possible to resize this table.
    return kInvalidDirectFd;

  *next = source_fd;
  next_free_index_ = next - register_fds_.begin();
  int res = io_uring_register_files_update(&ring_, next_free_index_, &source_fd, 1);
  if (res < 0) {
    LOG(ERROR) << "Error updating direct fds: " << -res << " " << SafeErrorMessage(-res);
    return kInvalidDirectFd;
  }
  ++next_free_index_;
  ++direct_fds_cnt_;

  return next_free_index_ - 1;
}

int UringProactor::TranslateDirectFd(unsigned fixed_fd) const {
  DCHECK_LT(fixed_fd, register_fds_.size());
  DCHECK_GE(register_fds_[fixed_fd], 0);

  return register_fds_[fixed_fd];
}

int UringProactor::UnregisterFd(unsigned fixed_fd) {
  DCHECK(!register_fds_.empty());

  if (register_fds_.empty())
    return -1;

  DCHECK_LT(fixed_fd, register_fds_.size());

  int fd = register_fds_[fixed_fd];
  DCHECK_GE(fd, 0);

  register_fds_[fixed_fd] = -1;

  int res = io_uring_register_files_update(&ring_, fixed_fd, &register_fds_[fixed_fd], 1);
  if (res <= 0) {
    LOG(FATAL) << "Error updating direct fds: " << -res << " " << SafeErrorMessage(-res);
  }
  --direct_fds_cnt_;
  if (fixed_fd < next_free_index_) {
    next_free_index_ = fixed_fd;
  }
  return fd;
}

LinuxSocketBase* UringProactor::CreateSocket() {
  return new UringSocket{-1, this};
}

void UringProactor::MainLoop(detail::Scheduler* scheduler) {
  struct io_uring_cqe* cqes[kCqeBatchLen];
  using namespace detail;

  uint32_t tq_seq = 0;
  uint32_t busy_sq_cnt = 0;
  Tasklet task;

  FiberInterface* dispatcher = detail::FiberActive();
  enum {
    JUMP_FROM_INIT,
    JUMP_FROM_READY,
    JUMP_FROM_L2,
    JUMP_FROM_SPIN,
    JUMP_FROM_TOTAL
  } jump_from = JUMP_FROM_INIT;
  unsigned jump_counts[JUMP_FROM_TOTAL] = {0};

  const uint64_t kTaskBudgetCycles = base::CycleClock::FromUsec(500);

  // The loop must follow these rules:
  // 1. if we task-queue is not empty or if we have ready fibers, then we should
  //    not stall in wait_for_cqe(.., 1, ...).
  //
  //
  // 2. Specifically, yielding fibers will cause that scheduler->HasReady() will return true.
  //    We still should not stall in wait_for_cqe if we have yielding fibers but we also
  //    should give a chance to reap completions.
  // 3. we should batch reaping of cqes if possible to improve performance of the IRQ handling.
  // 4. ProcessSleep does not have to be called every loop cycle since it does not really
  //    expect usec precision.
  // 6. ProcessSleep and ProcessRemoteReady may introduce ready fibers.
  while (true) {
    ++stats_.loop_cnt;
    bool has_cpu_work = false;

    int num_submitted = SubmitPending();
    if (std::exchange(deferred_sqe_notify_, false))
      sqe_avail_.notifyAll();
    bool ring_busy = false;

    if (num_submitted == -EBUSY) {
      ring_busy = true;
      num_submitted = 0;
      ++busy_sq_cnt;
    } else if (num_submitted == 0) {
      jump_counts[jump_from]++;
    } else if (num_submitted < 0 && num_submitted != -ETIME) {
      continue;
    }

    tq_seq = tq_seq_.load(memory_order_acquire);

    // This should handle wait-free and "brief" CPU-only tasks enqued using Async/Await
    // calls. We allocate quota of 500K nsec (500usec) of CPU time per iteration
    // To save redundant timer-calls we start measuring time only when if the queue is not empty.
    if (task_queue_.try_dequeue(task)) {
      uint32_t cnt = 0;
      uint64_t task_start = base::CycleClock::Now();
      do {
        task();
        ++cnt;
        if (base::CycleClock::Now() - task_start > kTaskBudgetCycles) {
          ++stats_.task_interrupts;
          has_cpu_work = true;
          break;
        }
      } while (task_queue_.try_dequeue(task));
      task = {};  // clean up resources associated with the task.
      stats_.num_task_runs += cnt;
      DVLOG(2) << "Tasks runs " << stats_.num_task_runs;

      // We notify second time to avoid deadlocks.
      // Without it ProactorTest.AsyncCall blocks.
      task_queue_avail_.notifyAll();
      ResetBusyPoll();
    }

    scheduler->ProcessRemoteReady();

    uint32_t cqe_count = io_uring_peek_batch_cqe(&ring_, cqes, kCqeBatchLen);
    if (cqe_count) {
      ++stats_.completions_fetches;

      ReapCompletions(cqe_count, UINT_MAX, cqes, dispatcher);

      ResetBusyPoll();
    }

    // Run() returns EXHAUSTED once the last ready fiber blocks, so check for work beforehand.
    bool had_ready = scheduler->HasAnyReady();
    RunFiberResult run_res = scheduler->Run(FiberPriority::NORMAL);
    if (had_ready) {
      ResetBusyPoll();
    }

    bool restart_tight_loop = false;
    if (run_res == RunFiberResult::HAS_ACTIVE) {
      // all our ready fibers have been processed. Lets try to submit more sqes.
      restart_tight_loop = true;
    } else if (has_cpu_work || io_uring_sq_ready(&ring_) > 0) {
      ResetBusyPoll();
      restart_tight_loop = true;
    } else {
      had_ready = scheduler->HasReady(FiberPriority::BACKGROUND);
      run_res = scheduler->Run(FiberPriority::BACKGROUND);
      if (had_ready) {
        ResetBusyPoll();
      }
      if (run_res == RunFiberResult::HAS_ACTIVE || io_uring_sq_ready(&ring_) > 0) {
        restart_tight_loop = true;
      }
    }

    if (restart_tight_loop) {
      // Continuously busy work skips RunL2Tasks() below; poll it periodically using the
      // already-sampled busy_poll_start_cycle_ so sleepers and terminated fibers do not starve.
      if (ABSL_PREDICT_FALSE(ShouldPollL2Tasks(busy_poll_start_cycle_))) {
        RunL2Tasks(scheduler);
      }
      jump_from = JUMP_FROM_READY;
      continue;
    }

    ///
    /// End of the tight loop that processes tasks, ready fibers, and submits sqes.
    ///
    bool activated = RunL2Tasks(scheduler);
    if (activated) {  // If we have ready fibers - restart the loop.
      jump_from = JUMP_FROM_L2;
      ResetBusyPoll();
      continue;
    }

    // A bounded slice that ran inside scheduler->Run() may have deferred the SQ notification
    // after the check at the top of the loop. Deliver it before going idle, otherwise
    // WaitTillAvailable() callers stay parked until an unrelated completion arrives.
    if (std::exchange(deferred_sqe_notify_, false) && sqe_avail_.notifyAll()) {
      jump_from = JUMP_FROM_READY;
      ResetBusyPoll();
      continue;
    }

    DCHECK(!has_cpu_work && !scheduler->HasAnyReady());

    // We put this check to follow up in case it breaks in the future.
    // In any case we have the io_uring_sq_ready() check below to protect us
    // in production.
    DCHECK_EQ(io_uring_sq_ready(&ring_), 0u);

    if (io_uring_sq_ready(&ring_) > 0) {
      jump_from = JUMP_FROM_READY;
      ResetBusyPoll();
      continue;
    }

    // DCHECK_EQ(io_uring_cq_ready(&ring_), 0u) does not hold because completions
    // can be updated asynchronously by the kernel (unless IORING_SETUP_DEFER_TASKRUN is set).

    bool should_spin = RunOnIdleTasks();
    if (should_spin) {
      jump_from = JUMP_FROM_SPIN;
      continue;  // continue spinning until on_idle_map_ is empty.
    }

    // Lets spin a bit to make a system a bit more responsive.
    // Important to spin a bit, otherwise we put too much pressure on  eventfd_write.
    // and we enter too often into kernel space.
    bool should_poll = ShouldBusyPoll();
    if (!ring_busy && should_poll) {
      Pause();

      // We should not spin too much using sched_yield or it burns a fuckload of cpu.
      scheduler->DestroyTerminated();
      jump_from = JUMP_FROM_SPIN;
      continue;
    }

    __kernel_timespec ts{0, 0};
    __kernel_timespec* ts_arg = nullptr;

    if (scheduler->HasSleepingFibers()) {
      constexpr uint64_t kNsFreq = 1000000000ULL;
      auto tp = scheduler->NextSleepPoint();
      auto now = chrono::steady_clock::now();
      if (now < tp) {
        auto ns = chrono::duration_cast<chrono::nanoseconds>(tp - now).count();
        ts.tv_sec = ns / kNsFreq;
        ts.tv_nsec = ns % kNsFreq;
      }
      ts_arg = &ts;
    }

    /**
     * If tq_seq_ has changed since it was cached into tq_seq, then
     * EmplaceTaskQueue succeeded and we might have more tasks to execute - lets
     * run the loop again. Otherwise, set tq_seq_ to WAIT_SECTION_STATE, marking that
     * we are going to stall now. Other threads will have to wake up the ring
     * (see WakeRing()) but only one will actually call WakeRing.
     * Important:
     *
     * 1. the task_queue_.empty() check is an optimization to avoid unnecessary stalls.
     * 2. It's possible that we may use weaker ordering than memory_order_acq_rel,
     *    but it's not worth the risk. We had a bug with missed notifications before, see
     *    WakeupIfNeeded() for details.
     * 3. In case compare fails, we do not care about the ordering because we reset tq_seq again
     *    at the beginning of the loop.
     */

#ifdef CHECK_WAKE_LATENCY
    last_wake_ts_.store(0, std::memory_order_relaxed);
#endif
    if (task_queue_.empty() && scheduler->RemoteEmpty() &&
        tq_seq_.compare_exchange_weak(tq_seq, WAIT_SECTION_STATE, memory_order_acq_rel,
                                      memory_order_relaxed)) {
      if (is_stopped_) {
        tq_seq_.store(0, memory_order_release);  // clear WAIT section
        break;
      }

      DCHECK(!scheduler->HasAnyReady());

      VPRO(2) << "wait_for_cqe " << stats_.loop_cnt;
      uint64_t idle_start_cycle = busy_poll_start_cycle_;
      uint64_t start_cycle = base::CycleClock::Now();
      wait_for_cqe(&ring_, 1, ts_arg);
      bool remote_wake = tq_seq_.load(memory_order_relaxed) != WAIT_SECTION_STATE;
      IdleEnd(start_cycle);
      AdaptPollWindow(io_wait_end_cycle_ - idle_start_cycle, remote_wake);
      VPRO(2) << "Woke up after wait_for_cqe, tq_seq_: " << tq_seq_.load(memory_order_relaxed)
              << " tasks:" << stats_.num_task_runs << " " << stats_.loop_cnt;

#ifdef CHECK_WAKE_LATENCY
      {
        int64_t now = absl::GetCurrentTimeNanos();
        int64_t last_wake_ts = last_wake_ts_.load(std::memory_order_relaxed);
        if (last_wake_ts && now - last_wake_ts > 300'0000) {  // 300 us
          LOG(INFO) << "WakeRing was sent " << (now - last_wake_ts) / 1000 << " usec ago";
        }
      }
#endif
      ++stats_.num_stalls;
      tq_seq = 0;

      // RMW: orders try_dequeue() strictly after the reset, so a wiped bump can't lose a wakeup.
      tq_seq_.exchange(0, std::memory_order_acquire);
    }
  }

  VPRO(1) << "jump_counts: ";
  for (unsigned i = 0; i < JUMP_FROM_TOTAL; ++i) {
    VPRO(1) << i << ": " << jump_counts[i];
  }
  VPRO(1) << "tq_wakeups/tq_wakeup_saved/tq_full/tq_task_int: " << tq_wakeup_ev_.load() << "/"
          << tq_wakeup_skipped_ev_.load() << "/" << tq_full_ev_.load() << "/"
          << stats_.task_interrupts;
  VPRO(1) << "busy_sq/get_entry_sq_full/get_entry_sq_err/get_entry_awaits/pending_callbacks: "
          << busy_sq_cnt << "/" << get_entry_sq_full_ << "/" << get_entry_await_ << "/"
          << pending_cb_cnt_;

  VPRO(1) << "centries size: " << centries_.size();
  centries_.clear();
  DCHECK_EQ(0u, direct_fds_cnt_);

  // Verify that all the buffers in in buffer groups are available to the kernel.
  for (size_t i = 0; i < bufring_groups_.size(); ++i) {
    const auto& group = bufring_groups_[i];
    if (group.ring == nullptr)
      continue;
    int res = io_uring_buf_ring_available(&ring_, group.ring, i);
    DCHECK_EQ(res, group.size());
  }
}

const static uint64_t wake_val = 1;

void UringProactor::WakeRing() {
  tq_wakeup_ev_.fetch_add(1, std::memory_order_relaxed);

  UringProactor* caller = static_cast<UringProactor*>(ProactorBase::me());

  // Caller can be equal to "this" in case of a signal handler running in the same thread
  // as the proactor. It does not matter for correctnes though.

#ifdef CHECK_WAKE_LATENCY
  last_wake_ts_.store(absl::GetCurrentTimeNanos(), memory_order_relaxed);
#endif

  if (caller && caller->msgring_supported_f_) {
    SubmitEntry se = caller->GetSubmitEntry(nullptr, kMsgRingSubmitTag);
    se.PrepMsgRing(ring_.ring_fd, 0, 0);
  } else {
    // it's wake_fd_ and not wake_fixed_fd_ deliberately since we use plain write and not iouring.
    CHECK_EQ(8, write(wake_fd_, &wake_val, sizeof(wake_val)));
  }
}

FiberCall::FiberCall(UringProactor* proactor, uint32_t timeout_msec) : me_(detail::FiberActive()) {
  auto waker = [this](detail::FiberInterface* current, UringProactor::IoResult res, uint32_t flags,
                      uint32_t) noexcept {
    io_res_ = res;
    res_flags_ = flags;
    was_run_ = true;
    DCHECK(me_) << io_res_ << " " << res_flags_;

    // RunBoundedWork might complete this call before its owner enters Get().
    if (current != me_)
      ActivateSameThread(current, me_);
  };

  if (timeout_msec != UINT32_MAX) {
    proactor->WaitTillAvailable(2);
  }
  se_ = proactor->GetSubmitEntry(std::move(waker));

  if (timeout_msec != UINT32_MAX) {
    se_.sqe()->flags |= IOSQE_IO_LINK;

    SubmitEntry tm = proactor->GetSubmitEntry(nullptr, kTimeoutSubmitTag);

    // We must keep ts_ as member function so it could be accessed after this function scope.
    ts_.tv_sec = (timeout_msec / 1000);
    ts_.tv_nsec = (timeout_msec % 1000) * 1000000;
    tm.PrepLinkTimeout(&ts_);  // relative timeout.
  }
}

FiberCall::~FiberCall() {
  CHECK(!me_) << "Get was not called!";
}

auto FiberCall::Get() -> IoResult {
  // In most cases our fibers wait on exactly one io_uring event, specifically the one that
  // was issued by this fiber call. However, it is possible and in fact in some cases we do that
  // that we issue asynchronously an io_uring request A (could be any call supported by io_uring)
  // and then issue another request B via FiberCall. Once completion A is being fullfilled, it may
  // wake this suspended fiber via its completion callback. In that case this fiber will wake up
  // even though the waker of this call was not run yet.
  // To avoid this, we suspend until we make sure our own waker runs.
  //
  // was_run_ can be set by the completion callback before this fiber enters Get().
  // Because of RunBoundedWork call.
  while (!was_run_) {
    me_->Suspend();
    LOG_IF(DFATAL, !was_run_) << "Woken up by the wrong notifier";
  }
  me_ = nullptr;

  return io_res_;
}

}  // namespace fb2
}  // namespace util
