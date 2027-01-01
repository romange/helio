// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <utility>

#include "util/fiber_socket_base.h"
#include "util/fibers/epoll_proactor.h"

namespace util {
namespace fb2 {

class EpollSocket : public LinuxSocketBase {
 public:
  template <typename T> using Result = io::Result<T>;

  EpollSocket(int fd = -1);

  virtual ~EpollSocket();

  ABSL_MUST_USE_RESULT AcceptResult Accept() final;

  ABSL_MUST_USE_RESULT error_code Connect(const endpoint_type& ep,
                                          std::function<void(int)> on_pre_connect) final;
  ABSL_MUST_USE_RESULT error_code Close() final;

  // Really need here expected.
  Result<size_t> WriteSome(const iovec* ptr, uint32_t len) override;

  void AsyncWriteSome(const iovec* v, uint32_t len, io::AsyncProgressCb cb) override;
  void AsyncReadSome(const iovec* v, uint32_t len, io::AsyncProgressCb cb) override;

  Result<size_t> RecvMsg(const msghdr& msg, int flags) override;
  Result<size_t> Recv(const io::MutableBytes& mb, int flags = 0) override;

  error_code Shutdown(int how) override;

  void RegisterOnErrorCb(std::function<void(uint32_t)> cb) final;
  void CancelOnErrorCb() final;

  using FiberSocketBase::IsConnClosed;
  void RegisterOnRecv(std::function<void(const RecvNotification&)> cb) final;
  void ResetOnRecvHook() final;

 private:
  class PendingReq;

  struct AsyncReq {
    uint32_t len;
    iovec* vec;
    io::AsyncProgressCb cb;

    AsyncReq(iovec* v, uint32_t l, io::AsyncProgressCb _cb) : len(l), vec(v), cb(std::move(_cb)) {
    }

    // Caller is responsible for *calling* cb.
    // Returns true if the callback has run.
    std::pair<bool, Result<size_t>> Run(int fd, bool is_send);
  };

  EpollProactor* GetProactor() {
    return static_cast<EpollProactor*>(proactor());
  }
  void OnSetProactor() final;
  void OnResetProactor() final;

  // kevent pass error code together with completion event.
  void Wakey(uint32_t event_flags, int error, EpollProactor* cntr);

  void HandleAsyncRequest(unsigned epoll_mask);

  union {
    PendingReq* write_req_;
    AsyncReq* async_write_req_;
  };

  // Read path
  struct OnRecvRecord {
    std::function<void(const RecvNotification&)> cb;
  };

  union {
    PendingReq* read_req_;
    AsyncReq* async_read_req_;
    OnRecvRecord* on_recv_;
  };

  int32_t arm_index_ = -1;

  union {
    struct {
      uint8_t async_write_pending_ : 1;
      uint8_t async_read_pending_ : 1;
      uint8_t recv_hook_registered_ : 1;
      uint8_t read_notified_ : 1;
      uint8_t rdhup_reported_ : 1;  // The error callback was called for a read half-close.
      uint8_t read_eof_ : 1;        // kqueue only: the read side reached EOF.
      uint8_t write_eof_ : 1;       // kqueue only: the write side reached EOF.
      uint8_t hangup_seen_ : 1;     // A half-close, hangup or error arrived, with or without a cb.
    };
    uint8_t flags_;
  };
  std::function<void(uint32_t)> error_cb_;
};

constexpr size_t kSizeofEpollSocket = sizeof(EpollSocket);

}  // namespace fb2
}  // namespace util
