// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <liburing.h>

#include <memory>

#include "util/fiber_socket_base.h"
#include "util/fibers/uring_proactor.h"

namespace util {

namespace fb2 {

class UringSocket : public LinuxSocketBase {
 public:
  using Proactor = UringProactor;

  template <typename T> using Result = io::Result<T>;

  UringSocket(int fd, Proactor* p);

  UringSocket(Proactor* p = nullptr) : UringSocket(-1, p) {
  }

  virtual ~UringSocket();

  // Creates a socket. Prerequisite: the socket has not been opened before
  // using Connect or created via Accept.
  error_code Create(unsigned short protocol_family = 2) final;

  ABSL_MUST_USE_RESULT AcceptResult Accept() final;

  ABSL_MUST_USE_RESULT error_code Connect(const endpoint_type& ep,
                                          std::function<void(int)> on_pre_connect) final;
  ABSL_MUST_USE_RESULT error_code Close() final;

  error_code CancelInFlightOps() final;

  io::Result<size_t> WriteSome(const iovec* v, uint32_t len) override;

  // Like WriteSome, but sends with IORING_OP_SEND_ZC / IORING_OP_SENDMSG_ZC. Returns once the
  // kernel has accepted the bytes, but the kernel may keep reading the pages that `v` points to
  // after that, until the peer acknowledges the data (it then posts a notification CQE). The
  // iovec array itself is not needed after the call returns; only the data pages are.
  //
  // Lease semantics:
  // `lease` is how the caller learns that the kernel is done with the pages. There is no
  // completion callback: the call keeps its own reference to `lease` until the kernel no longer
  // reads the pages, then drops it. Whatever runs when the *last* reference to the lease goes
  // away (the owned object's destructor, or a custom deleter) is the "pages are free" signal.
  //  * The pages must stay valid and unchanged until then. The caller may drop its own
  //    references right after the call; the lease keeps whatever it owns alive.
  //  * The release runs on whichever thread drops the last reference. Nothing moves it to a
  //    particular thread. The call drops its own reference in one of two places:
  //     - inside completion dispatch on this socket's proactor thread, when the kernel is done
  //       (the usual zero-copy case);
  //     - in the calling fiber before the call returns: on fallback to WriteSome (data copied),
  //       and on most errors.
  //    If the caller keeps a reference and drops it last, the release runs there instead, on
  //    the caller's thread. So a deleter that touches thread-affine state (for example a
  //    per-thread pool) must handle every one of these contexts. It must also be cheap and must
  //    not block or suspend the fiber (no fb2::Mutex, no I/O), and must be safe to run
  //    re-entrantly, inside this call.
  //  * Proactor shutdown destroys pending completion callbacks, which releases their leases
  //    even if the kernel has not posted the notification yet. Closing the socket does not
  //    prevent this (see below). If the pages may be reused after release, stop sending and
  //    wait, while the proactor still runs, until every outstanding lease has been released;
  //    only then call Stop().
  //  * On some errors the kernel still posts a notification, so the lease can be held after
  //    WriteSomeZeroCopy returned an error. Do not assume an error means an immediate release.
  //  * Reference counting composes: pass the same lease to several calls (partial writes, or
  //    several sockets), and the release runs once, after the last of them is done. Prefer one
  //    lease per buffer over one per call, since each new shared_ptr allocates a control block.
  //  * The lease is deliberately required. An empty lease (`{}` or `nullptr`) has no control
  //    block, so nothing is signalled. Pass one explicitly only for pages that live for the
  //    whole process (string literals, global constants). Closing the socket is not enough:
  //    sent data may stay in the retransmit queue, and the kernel reads it until it is freed.
  //
  // Any shared_ptr<T> converts to shared_ptr<const void> and shares T's control block, which
  // remembers how to destroy the real T. So the void-typed lease destroys T correctly.
  // Examples:
  //
  //   // 1. The lease owns the buffer; it is freed once the kernel is done with it.
  //   auto buf = std::make_shared<std::string>(std::move(data));
  //   iovec v{buf->data(), buf->size()};
  //   auto res = sock->WriteSomeZeroCopy(&v, 1, std::move(buf));
  //
  //   // 2. Null pointer with a custom deleter: owns nothing, runs an action on release.
  //   //    Not the same as an empty lease: it has a control block, so the deleter runs.
  //   std::shared_ptr<void> lease(nullptr, [pool, id](void*) { pool->Return(id); });
  //   auto res = sock->WriteSomeZeroCopy(&v, 1, std::move(lease));
  //
  //   // 3. Aliasing constructor: keep a larger owner alive while pointing at a slice of it.
  //   std::shared_ptr<const void> lease(block_owner, slice_ptr);
  //   auto res = sock->WriteSomeZeroCopy(&v, 1, std::move(lease));
  //
  // Falls back to WriteSome when zero-copy is unsupported (older kernels, UDS, socket timeout
  // set) or rejected (ENOBUFS, EOPNOTSUPP, EINVAL).
  // Zero-copy byte, copy, and fallback counts are recorded in ProactorBase::stats().
  ABSL_MUST_USE_RESULT Result<size_t> WriteSomeZeroCopy(const iovec* v, uint32_t len,
                                                        std::shared_ptr<const void> lease);
  void AsyncWriteSome(const iovec* v, uint32_t len, io::AsyncProgressCb cb) override;
  void AsyncReadSome(const iovec* v, uint32_t len, io::AsyncProgressCb cb) override;

  Result<size_t> RecvMsg(const msghdr& msg, int flags) override;
  Result<size_t> Recv(const io::MutableBytes& mb, int flags = 0) override;

  using FiberSocketBase::IsConnClosed;

  // Precondition: the callback must not be empty and must not throw.
  // It will be called from the proactor thread when an error event is detected on the socket.
  // See FiberSocketBase::RegisterOnErrorCb for when it is called and how long it stays registered.
  void RegisterOnErrorCb(std::function<void(uint32_t)> cb) final;

  void CancelOnErrorCb() final;
  void RegisterOnRecv(OnRecvCb cb) final;
  void ResetOnRecvHook() final;

  // Returns the native linux fd even for direct-fd iouring mode.
  native_handle_type native_handle() const final;

  bool HasRecvData() const {
    return has_recv_data_;
  }

  void EnableRecvMultishot() {
    enable_multi_shot_ = 1;
  }

  void set_bufring_id(uint16_t id) {
    bufring_id_ = id;
  }

 private:
  UringProactor* GetProactor() {
    return static_cast<Proactor*>(proactor());
  }

  const UringProactor* GetProactor() const {
    return static_cast<const UringProactor*>(proactor());
  }

  void OnSetProactor() final;
  void OnResetProactor() final;

  uint8_t register_flag() const {
    return is_direct_fd_ ? IOSQE_FIXED_FILE : 0;
  }

  void UpdateDfVal(unsigned val) {
    fd_ = (val << kFdShift) | (fd_ & ((1 << kFdShift) - 1));
  }

  struct ErrorCbRefWrapper;

  ErrorCbRefWrapper* error_cb_wrapper_ = nullptr;
  UringProactor::EpollIndex recv_poll_id_ = 0;

  union {
    uint16_t flags_;
    struct {
      uint16_t has_pollfirst_ : 1;
      uint16_t has_recv_data_ : 1;
      uint16_t is_direct_fd_ : 1;
      uint16_t enable_multi_shot_ : 1;
      uint16_t register_recv_multishot_ : 1;
    };
  };
  uint16_t bufring_id_ = 0;
};

}  // namespace fb2
}  // namespace util
