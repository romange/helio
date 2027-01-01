// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/base/attributes.h>

// for tcp::endpoint. Consider introducing our own.
#include <boost/asio/ip/tcp.hpp>
#include <functional>
#include <variant>

#include "io/io.h"

namespace util {

namespace fb2 {
class ProactorBase;
}  // namespace fb2

class FiberSocketBase : public io::Sink,
                        public io::AsyncSink,
                        public io::Source,
                        public io::AsyncSource {
  FiberSocketBase(const FiberSocketBase&) = delete;
  void operator=(const FiberSocketBase&) = delete;
  FiberSocketBase(FiberSocketBase&& other) = delete;
  FiberSocketBase& operator=(FiberSocketBase&& other) = delete;

 protected:
  explicit FiberSocketBase(fb2::ProactorBase* pb) : proactor_(pb) {
  }

 public:
  using endpoint_type = ::boost::asio::ip::tcp::endpoint;
  using error_code = std::error_code;
  using AcceptResult = ::io::Result<FiberSocketBase*>;
  using ProactorBase = fb2::ProactorBase;

  ABSL_MUST_USE_RESULT virtual error_code Shutdown(int how) = 0;

  ABSL_MUST_USE_RESULT virtual AcceptResult Accept() = 0;

  // For plain TCP sockets, an error leaves the socket closed. The caller can retry Connect()
  // on the same object without calling Close() first.
  ABSL_MUST_USE_RESULT virtual error_code Connect(const endpoint_type& ep,
                                                  std::function<void(int)> on_pre_connect = {}) = 0;

  ABSL_MUST_USE_RESULT virtual error_code Close() = 0;

  virtual bool IsOpen() const = 0;

  ::io::Result<size_t> virtual RecvMsg(const msghdr& msg, int flags) = 0;

  ::io::Result<size_t> Recv(const iovec* ptr, size_t len);

  // to satisfy io::Source concept.
  ::io::Result<size_t> ReadSome(const iovec* v, uint32_t len) final {
    return len > 1 ? Recv(v, len)
                   : Recv(io::MutableBytes{reinterpret_cast<uint8_t*>(v->iov_base), v->iov_len}, 0);
  }

  virtual ::io::Result<size_t> Recv(const io::MutableBytes& mb, int flags = 0) = 0;

  enum ProvidedType : uint8_t { kHeapType = 1, kBufRingType = 2 };

  struct ProvidedBuffer {
    union {
      uint8_t* start;
      struct {
        uint16_t buf_id;
        uint16_t buf_pos;
      };
    };

    int res_len;  // positive len, negative errno.
    uint32_t allocated;
    ProvidedType type;  // Buffer type.

    void SetError(uint16_t err) {
      res_len = -int(err);
      allocated = 0;
      start = nullptr;
    }
  };

  static bool IsConnClosed(const error_code& ec) {
    return (ec == std::errc::connection_aborted) || (ec == std::errc::connection_reset) ||
           (ec == std::errc::broken_pipe);
  }

  virtual void SetProactor(ProactorBase* p);

  ProactorBase* proactor() {
    return proactor_;
  }

  const ProactorBase* proactor() const {
    return proactor_;
  }

  // UINT32_MAX to disable timeout.
  virtual void set_timeout(uint32_t msec) = 0;
  virtual uint32_t timeout() const = 0;

  using AsyncSink::AsyncWrite;
  using AsyncSink::AsyncWriteSome;
  using AsyncSource::AsyncRead;
  using AsyncSource::AsyncReadSome;

  virtual endpoint_type LocalEndpoint() const = 0;
  virtual endpoint_type RemoteEndpoint() const = 0;

  //! Registers a callback that will be called if the socket is closed or has an error.
  //! Should not be called if a callback is already registered.
  //! A read half-close (peer FIN) calls it once with the POLLRDHUP bit (0x2000, also on kqueue,
  //! where it is EpollProactor::kReadHangup), and it stays armed. POLLERR or POLLHUP is the
  //! final call, which can also be the first one, e.g. after a reset. The callback is not called
  //! after the final call. Close() ends the registration. On io_uring it otherwise lasts until
  //! CancelOnErrorCb() (epoll ends it at the final call), so call CancelOnErrorCb() before
  //! registering again. The two calls may reach different copies of the callback, so it must
  //! not rely on state kept between calls.
  virtual void RegisterOnErrorCb(std::function<void(uint32_t)> cb) = 0;

  //! Cancels a callback that was registered with RegisterOnErrorCb. Must be reentrant.
  virtual void CancelOnErrorCb() = 0;

  struct RecvNotification {
    // For classic recv notifications, this contains RecvCompletion (false on close, true on data).
    // For iouring/bufring notifications, it contains either the positive error code,
    // or the received data buffer. In latter case, the callback must consume the data before
    // returning.
    using RecvCompletion = bool;
    std::variant<RecvCompletion, std::error_code, io::MutableBytes> read_result;
  };

  using OnRecvCb = std::function<void(const RecvNotification&)>;
  virtual void RegisterOnRecv(OnRecvCb cb) = 0;
  virtual void ResetOnRecvHook() = 0;

  virtual bool IsUDS() const = 0;

  using native_handle_type = int;
  virtual native_handle_type native_handle() const = 0;

  /// Creates a socket. By default with AF_INET family (2).
  virtual error_code Create(unsigned short protocol_family = 2) = 0;

  virtual ABSL_MUST_USE_RESULT error_code Bind(const struct sockaddr* bind_addr,
                                               unsigned addr_len) = 0;
  virtual ABSL_MUST_USE_RESULT error_code Listen(unsigned backlog) = 0;

  // Listens on all interfaces. If port is 0 then a random available port is chosen
  // by the OS.
  virtual ABSL_MUST_USE_RESULT error_code Listen(uint16_t port, unsigned backlog) = 0;

  // Listen on UDS socket. Must be created with Create(AF_UNIX) first.
  virtual ABSL_MUST_USE_RESULT error_code ListenUDS(const char* path, mode_t permissions,
                                                    unsigned backlog) = 0;

  // Try sending without blocking the calling fiber in case EAGAIN was encountered.
  virtual io::Result<size_t> TrySend(io::Bytes buf) = 0;
  virtual io::Result<size_t> TrySend(const iovec* v, uint32_t len) = 0;

  // Try receiving without blocking the calling fiber in case EAGAIN was encountered.
  virtual io::Result<size_t> TryRecv(io::MutableBytes buf) = 0;

 protected:
  virtual void OnSetProactor() {
  }

  virtual void OnResetProactor() {
  }

 private:
  // We must reference proactor in each socket so that we could support write_some/read_some
  // with predefined interface and be compliant with SyncWriteStream/SyncReadStream concepts.
  ProactorBase* proactor_;
};

class LinuxSocketBase : public FiberSocketBase {
 public:
  using FiberSocketBase::native_handle_type;

  virtual ~LinuxSocketBase();

  native_handle_type native_handle() const override {
    static_assert(int32_t(-1) >> kFdShift == -1);

    return ShiftedFd();
  }

  /// Creates a socket. By default with AF_INET family (2).
  error_code Create(unsigned short protocol_family = 2) override;

  ABSL_MUST_USE_RESULT error_code Bind(const struct sockaddr* bind_addr,
                                       unsigned addr_len) override;
  ABSL_MUST_USE_RESULT error_code Listen(unsigned backlog) override;

  // Listens on all interfaces. If port is 0 then a random available port is chosen
  // by the OS.
  ABSL_MUST_USE_RESULT error_code Listen(uint16_t port, unsigned backlog) override;

  // Listen on UDS socket. Must be created with Create(AF_UNIX) first.
  ABSL_MUST_USE_RESULT error_code ListenUDS(const char* path, mode_t permissions,
                                            unsigned backlog) override;

  error_code Shutdown(int how) override;

  // Cancels all pending async operations (reads and writes) submitted on this socket's fd,
  // forcing them to fail immediately instead of waiting to resolve naturally. Unlike
  // Shutdown()/Close(), this can interrupt an operation that is already in flight - e.g. a
  // write stalled because the peer isn't draining its receive buffer, which Shutdown()/Close()
  // cannot force to complete, since io_uring holds its own reference to a submitted operation
  // until it resolves on its own.
  virtual error_code CancelInFlightOps() = 0;

  // UINT32_MAX to disable timeout.
  void set_timeout(uint32_t msec) final override {
    timeout_ = msec;
  }

  uint32_t timeout() const final override {
    return timeout_;
  }

  //! Removes the ownership over file descriptor. Use with caution.
  void Detach() {
    fd_ = -1;
  }

  //! IsOpen does not promise that the socket is TCP connected or live,
  // just that the file descriptor is valid and its read side is not shut down.
  // A socket that only shut down its write side with Shutdown(SHUT_WR) is still open.
  bool IsOpen() const final {
    return (fd_ & IS_SHUTDOWN) == 0;
  }

  endpoint_type LocalEndpoint() const override;
  endpoint_type RemoteEndpoint() const override;

  bool IsUDS() const override {
    return fd_ & IS_UDS;
  }

  io::Result<size_t> TrySend(io::Bytes buf) override;
  io::Result<size_t> TrySend(const iovec* v, uint32_t len) override;
  io::Result<size_t> TryRecv(io::MutableBytes buf) override;

 protected:
  constexpr static unsigned kFdShift = 4;

  LinuxSocketBase(int fd, ProactorBase* pb)
      : FiberSocketBase(pb), fd_(fd > 0 ? fd << kFdShift : fd) {
  }

  int ShiftedFd() const {
    return fd_ >> kFdShift;
  }

  enum {
    IS_SHUTDOWN = 0x1,  // The read side is shut down: SHUT_RD or SHUT_RDWR.
    IS_UDS = 0x2,
    IS_WR_SHUTDOWN = 0x4,  // The write side is shut down: SHUT_WR or SHUT_RDWR.
  };

  // Flags which are passed on to peers produced by Accept()
  const static int32_t kInheritedFlags = IS_UDS;

  // kFdShift low bits are used for masking the state of fd.
  // gives me 256M descriptors.
  int32_t fd_;

 private:
  uint32_t timeout_ = UINT32_MAX;
};

void SetNonBlocking(int fd);

void SetCloexec(int fd);

bool posix_err_wrap(ssize_t res, FiberSocketBase::error_code* ec);

nonstd::unexpected<std::error_code> MakeUnexpected(std::errc code);

}  // namespace util
