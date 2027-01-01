// Copyright 2021, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//

#include <arpa/inet.h>
#include <gmock/gmock.h>
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <atomic>
#include <memory>
#include <thread>
#include <utility>

#include "absl/cleanup/cleanup.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "util/fiber_socket_base.h"
#include "util/fibers/fibers.h"
#include "util/fibers/synchronization.h"

#ifdef __linux__
#include "util/fibers/uring_proactor.h"
#include "util/fibers/uring_socket.h"
#endif
#include "util/fibers/epoll_proactor.h"

namespace util {
namespace fb2 {

using namespace testing;

#ifdef __linux__
constexpr uint32_t kRingDepth = 8;

void InitProactor(ProactorBase* p) {
  if (p->GetKind() == ProactorBase::IOURING) {
    static_cast<UringProactor*>(p)->Init(0, kRingDepth);
  } else {
    static_cast<EpollProactor*>(p)->Init(0);
  }
}
#else
void InitProactor(ProactorBase* p) {
  static_cast<EpollProactor*>(p)->Init(0);
}
#endif

int ConnectClient(uint16_t listen_port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  CHECK_GE(fd, 0) << "socket() failed: " << strerror(errno);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(listen_port);
  CHECK_EQ(1, inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr));
  CHECK_EQ(0, ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
      << "connect(AF_INET) failed: " << strerror(errno);

  return fd;
}

using namespace std;

// Struct to combine proactor type and IP version parameters
struct TestParams {
  string_view proactor_type;
  bool use_ipv6;

  TestParams(string_view type, bool ipv6) : proactor_type(type), use_ipv6(ipv6) {
  }

  string ToString() const {
    string ip_ver = use_ipv6 ? "IPv6" : "IPv4";
    return string(proactor_type) + "_" + ip_ver;
  }
};

class FiberSocketTest : public testing::TestWithParam<TestParams> {
 protected:
  void SetUp() final;

  void TearDown() final;

  void LaunchAcceptFiber(bool register_error_cb);

  static void SetUpTestCase() {
    testing::FLAGS_gtest_death_test_style = "threadsafe";
  }

  // Return the proactor type parameter
  string_view GetProactorType() const {
    return GetParam().proactor_type;
  }

  // Return whether to use IPv6
  bool UseIPv6() const {
    return GetParam().use_ipv6;
  }

  using IoResult = int;

  unique_ptr<ProactorBase> proactor_;
  thread proactor_thread_;
  unique_ptr<FiberSocketBase> listen_socket_;
  unique_ptr<FiberSocketBase> conn_socket_;

  uint16_t listen_port_ = 0;
  Fiber accept_fb_;
  std::error_code accept_ec_;
  FiberSocketBase::endpoint_type listen_ep_;
  std::atomic_uint conn_sock_err_mask_{0};
  std::atomic_uint conn_sock_err_count_{0};
  Done error_cb_called_;
};

INSTANTIATE_TEST_SUITE_P(Engines, FiberSocketTest,
                         testing::Values(TestParams("epoll", false)  // epoll with IPv4
                                         ,
                                         TestParams("epoll", true)  // epoll with IPv6
#ifdef __linux__
                                         ,
                                         TestParams("uring", false)  // uring with IPv4
                                         ,
                                         TestParams("uring", true)  // uring with IPv6
#endif
                                         ),
                         [](const auto& info) { return info.param.ToString(); });

void FiberSocketTest::SetUp() {
#if __linux__
  bool use_uring = GetProactorType() == "uring";
  ProactorBase* proactor = nullptr;
  if (use_uring)
    proactor = new UringProactor;
  else
    proactor = new EpollProactor;
#else
  ProactorBase* proactor = new EpollProactor;
#endif

  atomic_bool init_done{false};

  proactor_thread_ = thread{[proactor, &init_done] {
    InitProactor(proactor);
    init_done.store(true, memory_order_release);
    proactor->Run();
  }};

  proactor_.reset(proactor);

  error_code ec = proactor_->AwaitBrief([&] {
    listen_socket_.reset(proactor_->CreateSocket());

    // For IPv6, we need to explicitly create an IPv6 socket
    if (UseIPv6()) {
      auto create_ec = listen_socket_->Create(AF_INET6);
      if (create_ec) {
        LOG(ERROR) << "Failed to create IPv6 socket: " << create_ec.message();
        return create_ec;
      }
    }

    return listen_socket_->Listen(0, 0);
  });

  CHECK(!ec);
  listen_port_ = listen_socket_->LocalEndpoint().port();
  DCHECK_GT(listen_port_, 0);

  // Use IPv4 or IPv6 address based on the parameter
  boost::asio::ip::address address;
  if (UseIPv6()) {
    address = boost::asio::ip::make_address("::1");  // IPv6 loopback
  } else {
    address = boost::asio::ip::make_address("127.0.0.1");  // IPv4 loopback
  }
  listen_ep_ = FiberSocketBase::endpoint_type{address, listen_port_};
  conn_sock_err_mask_ = 0;
  conn_sock_err_count_.store(0, std::memory_order_relaxed);
  error_cb_called_.Reset();

  LaunchAcceptFiber(true);
}

void FiberSocketTest::LaunchAcceptFiber(bool register_error_cb) {
  accept_ec_.clear();
  accept_fb_ = proactor_->LaunchFiber("AcceptFb", [this, register_error_cb] {
    auto accept_res = listen_socket_->Accept();
    VLOG_IF(1, !accept_res) << "Accept res: " << accept_res.error();

    if (accept_res) {
      VLOG(1) << "Accepted connection " << *accept_res;
      FiberSocketBase* sock = *accept_res;
      conn_socket_.reset(sock);
      conn_socket_->SetProactor(proactor_.get());
      if (register_error_cb) {
        conn_socket_->RegisterOnErrorCb([this](uint32_t mask) {
          LOG(INFO) << "Error mask: " << mask;
          conn_sock_err_mask_ |= mask;
          conn_sock_err_count_.fetch_add(1, std::memory_order_relaxed);
          error_cb_called_.Notify();
        });
      }
    } else {
      accept_ec_ = accept_res.error();
    }
  });
}

void FiberSocketTest::TearDown() {
  VLOG(1) << "TearDown";

  proactor_->Await([&] {
    std::ignore = listen_socket_->Shutdown(SHUT_RDWR);
    if (conn_socket_) {
      conn_socket_->CancelOnErrorCb();
      std::ignore = conn_socket_->Close();
    }
  });

  accept_fb_.JoinIfNeeded();

  // We close here because we need to wake up listening socket.
  proactor_->Await([&] { std::ignore = listen_socket_->Close(); });

  proactor_->Stop();
  proactor_thread_.join();
  proactor_.reset();
}

TEST_P(FiberSocketTest, Basic) {
  unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());

  LOG(INFO) << "Running Basic test for " << (UseIPv6() ? "IPv6" : "IPv4") << " with "
            << GetProactorType() << " proactor";
  proactor_->Await([&] {
    ThisFiber::SetName("ConnectFb");

    LOG(INFO) << "Connecting to " << listen_ep_;
    error_code ec = sock->Connect(listen_ep_);
    accept_fb_.Join();
    VLOG(1) << "After join";
    ASSERT_FALSE(ec) << ec.message();
    ASSERT_FALSE(accept_ec_);
    uint8_t buf[16];
    VLOG(1) << "Before writesome";
    auto res = sock->WriteSome(io::Bytes(buf));
    EXPECT_EQ(16, res.value_or(0));

    VLOG(1) << "closing client sock " << sock->native_handle();
    std::ignore = sock->Close();
  });
}

TEST_P(FiberSocketTest, ReuseAfterRefusedConnect) {
  proactor_->Await([&] {
    // Keep the port bound but not listening so no other process can accept the first dial.
    unique_ptr<FiberSocketBase> reserved(proactor_->CreateSocket());
    absl::Cleanup close_reserved = [&] { std::ignore = reserved->Close(); };
    FiberSocketBase::endpoint_type ep{listen_ep_.address(), 0};
    ASSERT_FALSE(reserved->Create(ep.protocol().family()));
    ASSERT_FALSE(reserved->Bind(ep.data(), ep.size()));

    unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
    absl::Cleanup close_sock = [&] { std::ignore = sock->Close(); };
    const auto ec = sock->Connect(reserved->LocalEndpoint());
    ASSERT_TRUE(ec);
    if (GetProactorType() == "uring") {
      EXPECT_EQ(ec, errc::connection_refused);
    }
    EXPECT_FALSE(sock->IsOpen());
    ASSERT_EQ(sock->native_handle(), -1);

    // Retry on the same object without an intervening Close().
    ASSERT_FALSE(sock->Connect(listen_ep_));
    accept_fb_.Join();
    EXPECT_FALSE(accept_ec_);
    EXPECT_TRUE(sock->IsOpen());
  });
}

TEST_P(FiberSocketTest, Bug363) {
  proactor_->Await([&] {
    ThisFiber::SetName("ConnectFb");
    unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
    sock->set_timeout(3);

    std::ignore = sock->Connect(listen_ep_);
    accept_fb_.Join();

    // Explode the socket with Writes until it blocks. At this point the socket
    // should timeout;
    constexpr size_t kBufSize = 1024 * 100;
    std::unique_ptr<uint8_t[]> buf(new uint8_t[kBufSize]);
    memset(buf.get(), 0, kBufSize);
    for (int i = 0; i < 50; ++i) {
      auto res = sock->WriteSome(io::Bytes(buf.get(), kBufSize));
      if (!res) {
        EXPECT_EQ(res.error().value(), ECANCELED);
      }
    }

    std::ignore = sock->Close();
  });
}

TEST_P(FiberSocketTest, Timeout) {
#ifdef __APPLE__
  GTEST_SKIP() << "Skipped FiberSocketTest.Timeout test on MacOS";
  return;
#endif
  constexpr unsigned kNumSocks = 2;

  unique_ptr<FiberSocketBase> sock[kNumSocks];
  for (size_t i = 0; i < kNumSocks; ++i) {
    sock[i].reset(proactor_->CreateSocket());
    sock[i]->set_timeout(5);  // we set timeout that won't supposed to trigger.
  }

  proactor_->Await([&] {
    for (size_t i = 0; i < kNumSocks; ++i) {
      error_code ec = sock[i]->Connect(listen_ep_);
      EXPECT_FALSE(ec);
      ThisFiber::SleepFor(5ms);
    }
  });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  LOG(INFO) << "creating timedout socket";
  unique_ptr<FiberSocketBase> tm_sock(proactor_->CreateSocket());
  tm_sock->set_timeout(5);

  error_code tm_ec = proactor_->Await([&] { return tm_sock->Connect(listen_ep_); });
  EXPECT_FALSE(tm_sock->IsOpen());

  // sock[0] was accepted and then its peer was deleted.
  // therefore, we read from sock[1] that was opportunistically accepted with the ack from peer.
  uint8_t buf[16];
  io::Result<size_t> read_res = proactor_->Await([&] {
    auto res = sock[1]->Recv(buf, 0);
    std::ignore = tm_sock->Close();
    for (size_t i = 0; i < kNumSocks; ++i) {
      std::ignore = sock[i]->Close();
    }
    return res;
  });

  // In freebsd, we get connection_aborted (EV_EOF) immediately instead of timeout.
  ASSERT_TRUE(tm_ec == errc::operation_canceled || tm_ec == errc::connection_aborted ||
              tm_ec == errc::connection_reset)
      << tm_ec;
  EXPECT_EQ(read_res.error(), errc::operation_canceled);
}

TEST_P(FiberSocketTest, Poll) {
  unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
  struct linger ling;
  ling.l_onoff = 1;
  ling.l_linger = 0;
  LOG(INFO) << "Before connect";

  proactor_->Await([&] {
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);

    // We enforce RST event on server socket by setting linger option with timeout=0.
    // This way, client socket won't send any FIN notifications and will just disappear.
    // See https://stackoverflow.com/a/13088864/2280111
    CHECK_EQ(0, setsockopt(sock->native_handle(), SOL_SOCKET, SO_LINGER, &ling, sizeof(ling)));
  });
  accept_fb_.Join();

  LOG(INFO) << "Before close";
  proactor_->Await([&] { std::ignore = sock->Close(); });

  // The callback runs on the proactor thread, so wait for it instead of sleeping.
  ASSERT_TRUE(error_cb_called_.WaitFor(1s)) << "error callback did not fire";

  // POLLRDHUP is linux specific
#ifdef __linux__
  EXPECT_TRUE(POLLRDHUP & conn_sock_err_mask_) << conn_sock_err_mask_;
#endif

  // POLLERR does not appear on macos.
  EXPECT_TRUE((POLLHUP | POLLERR) & conn_sock_err_mask_) << conn_sock_err_mask_;
}

TEST_P(FiberSocketTest, PollCancel) {
  unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
  proactor_->Await([&] {
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);
  });
  accept_fb_.Join();
  proactor_->Await([&] {
    conn_socket_->CancelOnErrorCb();
    std::ignore = sock->Close();
  });
  usleep(100);

  // Should not be updated due to cancellation.
  EXPECT_EQ(0, conn_sock_err_mask_);
}

// Close() ends the error-callback registration on every backend, so CancelOnErrorCb() is not
// needed before it.
TEST_P(FiberSocketTest, CloseEndsErrorCb) {
  unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
  proactor_->Await([&] { EXPECT_FALSE(sock->Connect(listen_ep_)); });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  // conn_socket_ has the fixture's error callback registered; close it without cancelling.
  proactor_->Await([&] { EXPECT_FALSE(conn_socket_->Close()); });
  proactor_->Await([&] { std::ignore = sock->Close(); });

  EXPECT_FALSE(error_cb_called_.WaitFor(100ms)) << "callback fired after Close";
  EXPECT_EQ(0u, conn_sock_err_count_.load());
}

// A staged peer disconnect: the read half-close (EPOLLRDHUP) is reported once and keeps the
// error callback registered, so the following reset is reported too, as the final call.
TEST_P(FiberSocketTest, PollReadHalfCloseStaysArmed) {
  if (UseIPv6()) {
    GTEST_SKIP() << "PollReadHalfCloseStaysArmed is limited to IPv4";
  }

  int fd = ConnectClient(listen_port_);

  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  ASSERT_EQ(0, ::shutdown(fd, SHUT_WR));
  ASSERT_TRUE(error_cb_called_.WaitFor(1s)) << "first callback did not fire";
  error_cb_called_.Reset();
  EXPECT_FALSE(conn_sock_err_mask_ & (POLLHUP | POLLERR)) << "mask=" << conn_sock_err_mask_;
  LOG(INFO) << "First callback fired, now activating the second one";

  // We enforce RST event on server socket by setting linger option with timeout=0.
  struct linger ling;
  ling.l_onoff = 1;
  ling.l_linger = 0;
  CHECK_EQ(0, setsockopt(fd, SOL_SOCKET, SO_LINGER, &ling, sizeof(ling)));
  CHECK_EQ(0, ::close(fd));

  ASSERT_TRUE(error_cb_called_.WaitFor(1s)) << "second callback did not fire";
  error_cb_called_.Reset();
  ASSERT_FALSE(error_cb_called_.WaitFor(100ms)) << "callback fired after the final call";

  EXPECT_EQ(2u, conn_sock_err_count_.load())
      << "error callback fired " << conn_sock_err_count_.load()
      << " times, mask=" << conn_sock_err_mask_;
#ifdef __linux__
  EXPECT_TRUE(conn_sock_err_mask_ & POLLRDHUP) << "mask=" << conn_sock_err_mask_;
#endif
  EXPECT_TRUE(conn_sock_err_mask_ & (POLLHUP | POLLERR)) << "mask=" << conn_sock_err_mask_;
}

// Regression test for uring stale callback-slot cancellation: after socket A's
// error callback fires, socket B can reuse A's freed completion slot, and then
// A.CancelOnErrorCb() must not remove B's live poll request.
TEST_P(FiberSocketTest, PollCancelSlotReuse) {
  if (UseIPv6()) {
    GTEST_SKIP() << "PollSingleShot is limited to IPv4";
  }

  Done done;
  std::atomic_uint a_count{0}, b_count{0};

  // Accept connection A first and take ownership away from the fixture. The
  // fixture installs its own error callback, so we immediately cancel it below
  // and re-arm the socket under the precise sequence this regression needs.
  int fd_a = ConnectClient(listen_port_);
  absl::Cleanup close_fd_a = [&] {
    if (fd_a >= 0)
      ::close(fd_a);
  };
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);
  std::unique_ptr<FiberSocketBase> sock_a = std::move(conn_socket_);
  ASSERT_TRUE(sock_a);

  // The fixture no longer owns the accepted sockets: cancel and close them on every exit path.
  std::unique_ptr<FiberSocketBase> sock_b;
  absl::Cleanup close_socks = [&] {
    proactor_->Await([&] {
      for (FiberSocketBase* s : {sock_a.get(), sock_b.get()}) {
        if (s) {
          s->CancelOnErrorCb();
          std::ignore = s->Close();
        }
      }
    });
  };

  proactor_->Await([&] { sock_a->CancelOnErrorCb(); });

  // Accept connection B before A fires. This is important: if we accepted B
  // later, the accept machinery itself could consume the just-freed uring
  // completion slot and weaken the repro.
  LaunchAcceptFiber(false);
  int fd_b = ConnectClient(listen_port_);
  absl::Cleanup close_fd_b = [&] {
    if (fd_b >= 0)
      ::close(fd_b);
  };
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);
  sock_b = std::move(conn_socket_);
  ASSERT_TRUE(sock_b);

  // Arm A. The callback only records that A fired; the interesting part is what
  // happens to A's old poll slot after the callback returns.
  proactor_->Await([&] {
    sock_a->RegisterOnErrorCb([&](uint32_t) {
      a_count.fetch_add(1, std::memory_order_relaxed);
      done.Notify();
    });
  });

  // Trigger A's final callback with a reset (a FIN alone keeps A's poll armed). After it, A's poll
  // ends and its completion slot returns to the free-list, so a later stale CancelOnErrorCb() could
  // target a reused slot.
  struct linger ling;
  ling.l_onoff = 1;
  ling.l_linger = 0;
  ASSERT_EQ(0, setsockopt(fd_a, SOL_SOCKET, SO_LINGER, &ling, sizeof(ling)));
  ASSERT_EQ(0, ::close(std::exchange(fd_a, -1)));
  ASSERT_TRUE(done.WaitFor(1s)) << "A callback did not fire";
  done.Reset();

  EXPECT_EQ(1u, a_count.load());

  // This is the critical sequence:
  // 1. Let A's poll finish, then register B so it can reuse A's freed poll slot.
  // 2. Immediately cancel A.
  // A's stale cancel must not remove B's live poll.
  proactor_->Await([&] {
    ThisFiber::SleepFor(10ms);
    sock_b->RegisterOnErrorCb([&](uint32_t) {
      b_count.fetch_add(1, memory_order_relaxed);
      done.Notify();
    });
    sock_a->CancelOnErrorCb();
  });

  // If the bug is present, B's callback never arrives because A's stale remove
  // destroyed B's poll request.
  ASSERT_EQ(0, ::shutdown(fd_b, SHUT_WR)) << strerror(errno);
  bool b_fired = done.WaitFor(100ms);
  unsigned b_count_val = b_count.load();

  EXPECT_EQ(0, ::close(std::exchange(fd_b, -1)));

  ASSERT_TRUE(b_fired) << "stale cancel removed a reused poll slot";
  EXPECT_EQ(1u, b_count_val);
}

TEST_P(FiberSocketTest, AsyncWrite) {
  unique_ptr<FiberSocketBase> sock;
  Done done;
  proactor_->Dispatch([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);

    static char buf[] = "HELLO";
    sock->AsyncWrite(io::Buffer(buf), [done](error_code ec) mutable {
      EXPECT_FALSE(ec) << ec.message();
      done.Notify();
    });
  });
  done.Wait();

  proactor_->Await([&] { std::ignore = sock->Close(); });
}

#ifdef __linux__
TEST_P(FiberSocketTest, WriteSomeZeroCopy) {
  if (GetProactorType() != "uring") {
    GTEST_SKIP() << "Zero-copy sends are supported only on uring";
  }

  const string payload(1 << 20, 'z');
  const string tail = "tail-fallback";
  unique_ptr<FiberSocketBase> sock;
  unsigned calls = 0;

  // Lease deleters may run after the test body returns if a check fails while notifications
  // are pending, so they share ownership of the state they touch.
  struct ReleaseState {
    unsigned releases = 0;
    EventCount ec;
  };
  auto state = make_shared<ReleaseState>();
  auto make_lease = [state] {
    return shared_ptr<void>(nullptr, [state](void*) {
      ++state->releases;
      state->ec.notify();
    });
  };
  auto await_releases = [state](unsigned count) {
    return state->ec.await_until([&] { return state->releases >= count; },
                                 chrono::steady_clock::now() + 5s);
  };

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    ASSERT_FALSE(sock->Connect(listen_ep_));
    accept_fb_.Join();
    ASSERT_TRUE(conn_socket_);

    string received(payload.size() + tail.size(), '\0');
    size_t got = 0;
    Fiber reader("reader", [&] {
      while (got < received.size()) {
        auto res = conn_socket_->Recv(io::MutableBytes(
            reinterpret_cast<uint8_t*>(received.data()) + got, received.size() - got));
        if (!res || *res == 0)
          break;
        got += *res;
      }
    });
    // If a fatal assertion returns early, unblock and join the reader so that ~Fiber does not
    // abort the test binary.
    absl::Cleanup join_reader = [&] {
      if (reader.IsJoinable()) {
        ::shutdown(sock->native_handle(), SHUT_RDWR);
        reader.Join();
      }
    };

    auto* uring = static_cast<UringSocket*>(sock.get());
    auto* uring_proactor = static_cast<UringProactor*>(proactor_.get());
    const auto stats_before = proactor_->stats();

    // Alternate single-iovec (PrepSendZc) and multi-iovec (PrepSendMsgZc).
    for (size_t sent = 0; sent < payload.size();) {
      const size_t rem = payload.size() - sent;
      iovec vecs[2];
      uint32_t vlen = 1;
      if ((calls % 2) == 1 && rem > 1) {
        size_t first = rem / 2;
        vecs[0] = {const_cast<char*>(payload.data()) + sent, first};
        vecs[1] = {const_cast<char*>(payload.data()) + sent + first, rem - first};
        vlen = 2;
      } else {
        vecs[0] = {const_cast<char*>(payload.data()) + sent, rem};
      }
      ++calls;
      auto res = uring->WriteSomeZeroCopy(vecs, vlen, make_lease());
      ASSERT_TRUE(res) << res.error().message();
      sent += *res;
    }

    // Timeout forces fallback to regular WriteSome and releases the lease before returning.
    uring->set_timeout(5000);
    for (size_t sent = 0; sent < tail.size();) {
      iovec v{const_cast<char*>(tail.data()) + sent, tail.size() - sent};
      // Track this lease on its own: notifications of earlier zero-copy sends may be
      // dispatched while WriteSome is suspended, so `releases` can grow by more than one.
      auto tail_released = make_shared<bool>(false);
      shared_ptr<void> tail_lease(nullptr, [state, tail_released](void*) {
        *tail_released = true;
        ++state->releases;
        state->ec.notify();
      });
      ++calls;
      auto res = uring->WriteSomeZeroCopy(&v, 1, std::move(tail_lease));
      ASSERT_TRUE(res) << res.error().message();
      EXPECT_TRUE(*tail_released);
      sent += *res;
    }
    uring->set_timeout(UINT32_MAX);

    reader.Join();
    EXPECT_EQ(got, payload.size() + tail.size());
    EXPECT_EQ(received, payload + tail);

    // Every call releases its lease once the peer acknowledges the data.
    ASSERT_EQ(await_releases(calls), cv_status::no_timeout);
    EXPECT_EQ(state->releases, calls);

    const auto stats_after = proactor_->stats();
    EXPECT_GE(stats_after.uring_zc_fallbacks, stats_before.uring_zc_fallbacks + 1);
    if (uring_proactor->HasSendZc()) {
      EXPECT_EQ(stats_after.uring_zc_send_bytes - stats_before.uring_zc_send_bytes, payload.size());
      EXPECT_GT(stats_after.uring_zc_copied_sends, stats_before.uring_zc_copied_sends);
    }

    // A send the kernel rejects releases its lease: shut down the native socket directly so the
    // request is submitted and fails with EPIPE. With IORING_CQE_F_MORE the release comes with
    // the notification, possibly after the call returns.
    ASSERT_EQ(0, ::shutdown(sock->native_handle(), SHUT_WR)) << strerror(errno);
    iovec v{const_cast<char*>(payload.data()), 1};
    ++calls;
    auto res = uring->WriteSomeZeroCopy(&v, 1, make_lease());
    ASSERT_FALSE(res);
    EXPECT_EQ(res.error().value(), EPIPE) << res.error().message();
    ASSERT_EQ(await_releases(calls), cv_status::no_timeout);
    EXPECT_EQ(state->releases, calls);

    // After Shutdown(SHUT_WR) the call fails locally and releases the lease before returning.
    std::ignore = sock->Shutdown(SHUT_WR);
    ++calls;
    EXPECT_FALSE(uring->WriteSomeZeroCopy(&v, 1, make_lease()));
    EXPECT_EQ(state->releases, calls);
  });
  proactor_->Await([&] { std::ignore = sock->Close(); });
}
#endif

TEST_P(FiberSocketTest, UDS) {
  string path = base::GetTestTempPath("sock.uds");
  unlink(path.c_str());

  unique_ptr<FiberSocketBase> sock;
  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    EXPECT_FALSE(sock->Create(AF_UNIX));
    LOG(INFO) << "Socket created " << sock->native_handle();
    mode_t permissions = 0777;

    auto ec = sock->ListenUDS(path.c_str(), permissions, 1);
    EXPECT_FALSE(ec) << ec.message();

    // Get file permissions
    struct stat file_stat;
    if (stat(path.c_str(), &file_stat) == -1) {
      ASSERT_TRUE(false) << "Unable to stat file";
    }
    mode_t file_permissions = file_stat.st_mode & (S_IRWXU | S_IRWXG | S_IRWXO);
    EXPECT_EQ(file_permissions, permissions);

    LOG(INFO) << "Socket Listening";
  });

  bool got_connection = false;
  auto uds_accept = proactor_->LaunchFiber("AcceptFb", [&sock, &got_connection] {
    auto accept_res = sock->Accept();
    EXPECT_TRUE(accept_res) << accept_res.error().message();
    auto* linux_sock = dynamic_cast<LinuxSocketBase*>(*accept_res);
    EXPECT_NE(linux_sock, nullptr);
    EXPECT_TRUE(linux_sock->IsUDS());
    got_connection = true;
    std::ignore = linux_sock->Close();
    delete linux_sock;
  });

  proactor_->Await([&] {
    sockaddr_un addr;
    addr.sun_family = AF_UNIX;

    unique_ptr<FiberSocketBase> client_sock{proactor_->CreateSocket()};
    EXPECT_FALSE(client_sock->Create(AF_UNIX));

    auto client_path = (path + "-client");
    unlink(client_path.c_str());

    strcpy(addr.sun_path, client_path.c_str());
    auto ec = client_sock->Bind((struct sockaddr*)&addr, sizeof(addr));
    EXPECT_FALSE(ec) << ec.message();

    // socket->Connect()'s interface is limited to tcp connections, so use manual connect
    strcpy(addr.sun_path, path.c_str());
    int res = connect(client_sock->native_handle(), (struct sockaddr*)&addr, sizeof(addr));
    EXPECT_EQ(res, 0) << error_code{res, system_category()}.message();

    ec = client_sock->Close();
    EXPECT_FALSE(ec) << ec.message();
  });

  uds_accept.JoinIfNeeded();
  EXPECT_TRUE(got_connection);

  proactor_->Await([&] { std::ignore = sock->Close(); });

  LOG(INFO) << "Finished";
}

#if 0
TEST_P(FiberSocketTest, RecvProvided) {
  bool use_uring = GetProactorType() == "uring";
  if (!use_uring) {
    GTEST_SKIP() << "RecvProvided is supported only on uring";
    return;
  }
#ifdef __linux__
  constexpr unsigned kBufLen = 40;
  if (use_uring) {
    UringProactor* up = static_cast<UringProactor*>(proactor_.get());
    up->Await([up] { up->RegisterBufferRing(1, 4, kBufLen); });
  }
#endif

  unique_ptr<FiberSocketBase> sock;
  error_code ec;
  uint8_t buf[128];
  memset(buf, 'x', sizeof(buf));

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    ec = sock->Connect(listen_ep_);
    ASSERT_FALSE(ec);
    ec = sock->Write(io::Bytes(buf));
    ASSERT_FALSE(ec);
#ifdef __linux__
    if (use_uring) {
      reinterpret_cast<UringSocket*>(conn_socket_.get())->set_bufring_id(1);
    }
#endif
  });

  FiberSocketBase::ProvidedBuffer pbuf[8];

  unsigned res = proactor_->Await([&] {
    res = conn_socket_->RecvProvided(8, pbuf);
#ifdef __linux__
    if (use_uring) {
      bool has_more = static_cast<UringSocket*>(conn_socket_.get())->HasRecvData();
      EXPECT_TRUE(has_more);
    }
#endif
    return res;
  });

  // iouring returns a single buffer.
  ASSERT_TRUE(res > 0 && res < 8);
  proactor_->Await([&] { std::ignore = sock->Close(); });

  size_t total_size = 0;
  for (unsigned i = 0; i < res; ++i) {
    ASSERT_GT(pbuf[i].res_len, 0);
    total_size += pbuf[i].res_len;
  }

  ASSERT_LE(total_size, sizeof(buf));

  proactor_->Await([&] {
    for (unsigned i = 0; i < res; ++i) {
      conn_socket_->ReturnProvided(pbuf[i]);
    }
  });
}
#endif

#ifdef __linux__

#if 0
TEST_P(FiberSocketTest, RecvMultiShot) {
  bool use_uring = GetProactorType() == "uring";
  if (!use_uring) {
    GTEST_SKIP() << "RecvMultiShot is supported only on uring";
    return;
  }

  constexpr unsigned kBufLen = 40;
  constexpr unsigned kGid = 1;
  UringProactor* up = static_cast<UringProactor*>(proactor_.get());
  up->Await([up] { up->RegisterBufferRing(kGid, 4, kBufLen); });

  unique_ptr<FiberSocketBase> sock;
  error_code ec;
  array<uint8_t, 120> buf;
  buf.fill('x');

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    ec = sock->Connect(listen_ep_);
    ASSERT_FALSE(ec);
    ec = sock->Write(io::Bytes(buf));
    ASSERT_FALSE(ec);
  });

  proactor_->Await([&] {
    static_cast<UringSocket*>(conn_socket_.get())->set_bufring_id(1);
    static_cast<UringSocket*>(conn_socket_.get())->EnableRecvMultishot();
  });

  size_t total_size = 0;
  FiberSocketBase::ProvidedBuffer pbuf[8];
  unsigned res = proactor_->Await([&] { return conn_socket_->RecvProvided(8, pbuf); });
  ASSERT_TRUE(res > 0 && res < 8);
  for (unsigned i = 0; i < res; ++i) {
    ASSERT_GT(pbuf[i].res_len, 0);
    total_size += pbuf[i].res_len;
    uint16_t bid = pbuf[i].buf_id;
    auto compare = [](const uint8_t* b, unsigned len) {
      for (unsigned i = 0; i < len; ++i) {
        ASSERT_EQ('x', b[i]);
      }
    };

    while (unsigned(pbuf[i].res_len) > kBufLen) {
      uint8_t* b = up->GetBufRingPtr(kGid, bid);
      compare(b, kBufLen);
      pbuf[i].res_len -= kBufLen;
      ++pbuf[i].buf_pos;
      bid = up->GetBufIdByPos(kGid, pbuf[i].buf_pos);
    }
    compare(up->GetBufRingPtr(kGid, bid), pbuf[i].res_len);
  }

  proactor_->Await([&] {
    for (unsigned i = 0; i < res; ++i) {
      conn_socket_->ReturnProvided(pbuf[i]);
    }
  });

  EXPECT_EQ(total_size, buf.size());

  proactor_->Await([&] { std::ignore = sock->Close(); });
  res = proactor_->Await([&] { return conn_socket_->RecvProvided(8, pbuf); });

  ASSERT_EQ(res, 1);
  ASSERT_EQ(pbuf[0].res_len, -ECONNABORTED);
}

TEST_P(FiberSocketTest, MultiShotNobuf) {
  bool use_uring = GetProactorType() == "uring";
  if (!use_uring) {
    GTEST_SKIP() << "RecvMultiShot is supported only on uring";
    return;
  }

  UringProactor* up = static_cast<UringProactor*>(proactor_.get());
  up->Await([up] { up->RegisterBufferRing(2, 4, 4); });

  unique_ptr<FiberSocketBase> sock;
  error_code ec;
  uint8_t buf[16];
  memset(buf, 'x', sizeof(buf));

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    ec = sock->Connect(listen_ep_);
    ASSERT_FALSE(ec);
    ec = sock->Write(io::Bytes(buf));
    ASSERT_FALSE(ec);
  });

  proactor_->Await([&] {
    static_cast<UringSocket*>(conn_socket_.get())->set_bufring_id(0);  // invalid bufring.
    static_cast<UringSocket*>(conn_socket_.get())->EnableRecvMultishot();
  });

  unsigned res;
  FiberSocketBase::ProvidedBuffer pbuf[8];
  proactor_->Await([&] { res = conn_socket_->RecvProvided(8, pbuf); });
  ASSERT_EQ(res, 1);

  // with 6.8 kernel we get ENOBUFS, with newer kernels we get ENOENT.
  ASSERT_THAT(pbuf[0].res_len, AnyOf(-ENOBUFS, -ENOENT));
  proactor_->Await([&] { std::ignore = sock->Close(); });
}
#endif

TEST_P(FiberSocketTest, NotEmpty) {
  bool use_uring = GetProactorType() == "uring";
  bool has_poll_first = false;

  if (use_uring) {
    has_poll_first = static_cast<UringProactor*>(proactor_.get())->HasPollFirst();
  }

  if (!has_poll_first) {
    GTEST_SKIP() << "NotEmpty test is supported only on uring with poll first";
    return;
  }

  unique_ptr<FiberSocketBase> sock;
  error_code ec;
  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    ec = sock->Connect(listen_ep_);
  });
  ASSERT_FALSE(ec);
  constexpr size_t kBufSize = 8192;
  unique_ptr<uint8_t[]> buf(new uint8_t[kBufSize]);

  proactor_->Await([&] {
    ec = sock->Write(io::Bytes(buf.get(), kBufSize));
    io::Result<size_t> res = conn_socket_->Recv(io::MutableBytes(buf.get(), 16));
    ASSERT_EQ(16, res.value_or(0));
  });

  ASSERT_FALSE(ec);

  UringSocket* uring_sock = static_cast<UringSocket*>(conn_socket_.get());
  EXPECT_TRUE(uring_sock->HasRecvData());  // we have more pending data to read.

  proactor_->Await([&] { std::ignore = sock->Close(); });
}

TEST_P(FiberSocketTest, OpenMany) {
  bool use_uring = GetProactorType() == "uring";
  if (!use_uring) {
    GTEST_SKIP() << "OpenMany requires iouring";
    return;
  }

  proactor_->Await([&] {
    for (unsigned i = 0; i < 10000; ++i) {
      UringProactor* up = static_cast<UringProactor*>(proactor_.get());
      UringSocket sock(up);
      auto ec = sock.Create(AF_INET);
      ASSERT_FALSE(ec);
      ec = sock.Close();
      ASSERT_FALSE(ec);
      usleep(100);
    }
  });
}

#if 0
TEST_P(FiberSocketTest, SendProvided) {
  bool use_uring = GetProactorType() == "uring";
  if (!use_uring) {
    GTEST_SKIP() << "SendProvided requires iouring";
    return;
  }

  constexpr unsigned kBufGid = 3;
  UringProactor* up = static_cast<UringProactor*>(proactor_.get());
  up->Await([up] { up->RegisterBufferRing(kBufGid, 4 /*nentries*/, 7 /*esize*/); });

  unique_ptr<FiberSocketBase> sock;
  error_code ec;
  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    ec = sock->Connect(listen_ep_);
  });
  ASSERT_FALSE(ec);

  UringSocket* us = static_cast<UringSocket*>(sock.get());
  // With kernel 6.8 it produces error EOPNOTSUPP on the following call.
  proactor_->Await([&] {
    us->SendProvided(kBufGid, [](io::Result<size_t> res) {
      if (res) {
        LOG(INFO) << "SendProvided res: " << *res;
      } else {
        LOG(ERROR) << "SendProvided error: " << res.error();
      }
    });
  });
  proactor_->Await([&] { std::ignore = sock->Close(); });
}
#endif

#endif

TEST_P(FiberSocketTest, OnRecvHook) {
  unique_ptr<FiberSocketBase> sock;
  Done done;
  atomic_int recv_count = 0;

  // Create a socket and register OnRecv hook.
  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);

    sock->RegisterOnRecv([&](const FiberSocketBase::RecvNotification& notif) { ++recv_count; });
  });

  // From another socket write some data to trigger the OnRecv hook.
  proactor_->Await([&] {
    uint8_t buf[16];
    memset(buf, 'y', sizeof(buf));
    error_code ec = conn_socket_->Write(io::Bytes(buf));
    EXPECT_FALSE(ec);
  });

  // Make sure the OnRecv hook was called.
  ThisFiber::SleepFor(10ms);
  EXPECT_EQ(recv_count, 1);
  proactor_->Await([&] { std::ignore = sock->Close(); });
}

TEST_P(FiberSocketTest, OnRecvHookReset) {
  unique_ptr<FiberSocketBase> sock;

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);

    sock->RegisterOnRecv([&](const FiberSocketBase::RecvNotification& notif) {});
    sock->ResetOnRecvHook();
    std::ignore = sock->Shutdown(SHUT_RDWR);
    ThisFiber::SleepFor(10ms);
    std::ignore = sock->Close();
  });
}

TEST_P(FiberSocketTest, ShutdownWhileReading) {
  unique_ptr<FiberSocketBase> sock;
  Done pre_read;

  auto fb = proactor_->LaunchFiber([&] {
    sock.reset(proactor_->CreateSocket());
    EXPECT_FALSE(sock->Connect(listen_ep_));
    accept_fb_.Join();
    std::array<char, 1> a;
    const io::MutableBytes buffer{reinterpret_cast<unsigned char*>(a.data()), a.size()};

    pre_read.Notify();
    auto read_res = sock->ReadAtLeast(buffer, 1);

    ASSERT_TRUE(read_res);
    ASSERT_EQ(*read_res, 0);  // EOF
  });

  // Make sure the socket is within RecvMsg
  pre_read.Wait();
  ThisFiber::SleepFor(10ms);

  proactor_->Await([&] { EXPECT_FALSE(sock->Shutdown(SHUT_RDWR)); });

  fb.Join();
  proactor_->Await([&] { std::ignore = sock->Close(); });
}

// Shutdown(SHUT_WR) is a half-close: sends fail, receives still return the peer's data, and the
// peer's FIN gives a blocked reader EOF and fires the final error callback with POLLHUP.
TEST_P(FiberSocketTest, ShutdownWrite) {
  unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
  absl::Cleanup close_sock = [&] { proactor_->Await([&] { std::ignore = sock->Close(); }); };
  proactor_->Await([&] { ASSERT_FALSE(sock->Connect(listen_ep_)); });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  // conn_socket_ has the fixture's error callback. The timeouts turn a missing FIN into a
  // failed read instead of a hang.
  uint8_t buf[16];
  iovec vec{buf, sizeof(buf)};
  proactor_->Await([&] {
    sock->set_timeout(1000);
    conn_socket_->set_timeout(1000);
    ASSERT_FALSE(sock->Write(io::Buffer("hello")));
    ASSERT_FALSE(conn_socket_->Shutdown(SHUT_WR));
    EXPECT_TRUE(conn_socket_->IsOpen());
    EXPECT_TRUE(conn_socket_->Write(io::Buffer("x")));

    auto res = sock->Recv(buf, 0);
    ASSERT_TRUE(res) << res.error().message();
    EXPECT_EQ(0u, *res);

    res = conn_socket_->Recv(&vec, 1);
    ASSERT_TRUE(res) << res.error().message();
    EXPECT_EQ("hello", string_view(reinterpret_cast<char*>(buf), *res));
  });
  ASSERT_FALSE(error_cb_called_.WaitFor(50ms)) << "write half-close fired the error callback";

  bool read_started = false, read_done = false;
  auto reader = proactor_->LaunchFiber([&] {
    read_started = true;
    auto res = conn_socket_->Recv(buf, 0);
    read_done = true;
    ASSERT_TRUE(res) << res.error().message();
    EXPECT_EQ(0u, *res);
  });
  proactor_->Await([&] {
    ThisFiber::SleepFor(10ms);

    // An early EOF after the local SHUT_WR would have ended the read before the peer's FIN.
    ASSERT_TRUE(read_started);
    EXPECT_FALSE(read_done) << "Recv returned before the peer's FIN";
    ASSERT_FALSE(sock->Shutdown(SHUT_WR));
  });
  reader.Join();
  ASSERT_TRUE(error_cb_called_.WaitFor(1s)) << "closing both directions did not fire the callback";
  EXPECT_TRUE(conn_sock_err_mask_ & POLLHUP) << "mask=" << conn_sock_err_mask_;

  // A later read-side shutdown still takes effect. The kernel may report ENOTCONN, since both
  // directions are already closed.
  proactor_->Await([&] {
    std::ignore = conn_socket_->Shutdown(SHUT_RD);
    EXPECT_FALSE(conn_socket_->IsOpen());
    EXPECT_EQ(0u, conn_socket_->Recv(buf, 0).value_or(1));
    EXPECT_EQ(0u, conn_socket_->Recv(&vec, 1).value_or(1));
    EXPECT_EQ(0u, conn_socket_->TryRecv(buf).value_or(1));
  });
}

// AsyncRead must stop at EOF, after the peer's FIN or a local read-side shutdown, instead of
// reissuing reads that make no progress.
TEST_P(FiberSocketTest, AsyncReadEof) {
  unique_ptr<FiberSocketBase> sock(proactor_->CreateSocket());
  absl::Cleanup close_sock = [&] { proactor_->Await([&] { std::ignore = sock->Close(); }); };
  proactor_->Await([&] { ASSERT_FALSE(sock->Connect(listen_ep_)); });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  // Runs `shutdown` and then AsyncRead on `reader`, and expects the read to end with EOF.
  auto expect_eof = [&](FiberSocketBase* reader, auto shutdown) {
    // Each read has its own state, shared with its callback, so a late completion cannot touch a
    // later read or freed memory.
    struct ReadState {
      uint8_t buf[16];
      Done done;
      error_code ec;
    };
    auto state = std::make_shared<ReadState>();
    proactor_->Await([&] {
      // The timeout ends a read that never sees EOF on epoll, where AsyncReadSome reads inline.
      reader->set_timeout(1000);
      shutdown();
      reader->AsyncRead(io::MutableBytes(state->buf), [state](error_code e) {
        state->ec = e;
        state->done.Notify();
      });
    });

    bool completed = state->done.WaitFor(2s);
    if (!completed) {
      // Unblock the pending read before the test ends.
      proactor_->Await([&] { std::ignore = reader->Shutdown(SHUT_RDWR); });
    }
    ASSERT_TRUE(completed) << "AsyncRead did not complete";
    EXPECT_EQ(state->ec, errc::connection_aborted) << state->ec.message();
  };

  // The server shuts down its own read side first, while no Shutdown has been called on it yet;
  // the client never sent a FIN.
  expect_eof(conn_socket_.get(), [&] { EXPECT_FALSE(conn_socket_->Shutdown(SHUT_RD)); });

  // The client reads after the server's FIN. It is sent with ::shutdown directly, so this case
  // does not depend on how Shutdown() tracks the server's earlier read-side shutdown.
  expect_eof(sock.get(), [&] {
    EXPECT_EQ(0, ::shutdown(conn_socket_->native_handle(), SHUT_WR)) << strerror(errno);
  });
}

TEST_P(FiberSocketTest, LeakAsyncWrite) {
  unique_ptr<FiberSocketBase> sock;
  constexpr size_t kBufSize = 10 * 1024 * 1024;
  std::unique_ptr<uint8_t[]> buf(new uint8_t[kBufSize]);
  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);

    sock->AsyncWrite(io::Bytes(buf.get(), kBufSize), [](error_code ec) {});
  });

  // Close immediately without waiting for completion
  proactor_->Await([&] { std::ignore = sock->Close(); });
}

// Regression test: an AsyncWrite stalled because the peer never drains its receive buffer
// must not stay pending forever - CancelInFlightOps() should force it to resolve promptly.
TEST_P(FiberSocketTest, CancelInFlightOpsAsync) {
  unique_ptr<FiberSocketBase> sock;
  Done write_done;
  error_code write_ec;
  bool write_completed = false;

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);
  });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  // Shrink the outgoing buffer so a large write genuinely cannot complete synchronously while
  // nobody drains the peer (conn_socket_ never reads in this test).
  proactor_->AwaitBrief([&] {
    int sndbuf = 1024;
    CHECK_EQ(0, setsockopt(sock->native_handle(), SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)));
  });

  constexpr size_t kBufSize = 16 * 1024 * 1024;  // Exceeds any realistic kernel socket buffer.
  std::unique_ptr<uint8_t[]> buf(new uint8_t[kBufSize]);
  proactor_->Await([&] {
    sock->AsyncWrite(io::Bytes(buf.get(), kBufSize), [&](error_code ec) {
      write_ec = ec;
      write_completed = true;
      write_done.Notify();
    });
  });

  // The write must still be stuck - nobody is reading conn_socket_.
  EXPECT_FALSE(write_done.WaitFor(100ms))
      << "write should not have completed - nobody is draining the peer";
  EXPECT_FALSE(write_completed);

  // CancelInFlightOps() must force the outstanding write to resolve instead of leaving it
  // stuck forever.
  error_code cancel_ec = proactor_->Await(
      [&] { return static_cast<LinuxSocketBase*>(sock.get())->CancelInFlightOps(); });
  EXPECT_FALSE(cancel_ec) << cancel_ec.message();

  ASSERT_TRUE(write_done.WaitFor(3s))
      << "AsyncWrite callback did not fire after CancelInFlightOps()";
  EXPECT_TRUE(write_ec) << "expected an error after cancellation";

  proactor_->Await([&] { std::ignore = sock->Close(); });
}

// Same regression, but for the synchronous Write() path: a fiber blocked inside it must also be
// woken by CancelInFlightOps(), not just pending AsyncWrite()s. Write() loops over WriteSome()
// until everything is sent, suspending the fiber via PendingReq when the buffer is full - a
// completely separate code path (on epoll) from the async one, which is what actually needs
// covering here (WriteSome() alone would return early after a single partial send, never
// blocking, so it wouldn't exercise the suspend path at all).
TEST_P(FiberSocketTest, CancelInFlightOpsSync) {
  unique_ptr<FiberSocketBase> sock;

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);
  });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  // Shrink the outgoing buffer so a large write genuinely cannot complete synchronously while
  // nobody drains the peer (conn_socket_ never reads in this test).
  proactor_->AwaitBrief([&] {
    int sndbuf = 1024;
    CHECK_EQ(0, setsockopt(sock->native_handle(), SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)));
  });

  constexpr size_t kBufSize = 16 * 1024 * 1024;  // Exceeds any realistic kernel socket buffer.
  std::unique_ptr<uint8_t[]> buf(new uint8_t[kBufSize]);

  error_code write_ec;
  bool write_completed = false;

  // Write() suspends the calling fiber until everything is sent, so run it on its own fiber and
  // observe it from here.
  LOG(WARNING) << "diag: launching write_fb";
  Fiber write_fb = proactor_->LaunchFiber("BlockedWrite", [&] {
    LOG(WARNING) << "diag: write_fb started, calling Write()";
    write_ec = sock->Write(io::Bytes(buf.get(), kBufSize));
    LOG(WARNING) << "diag: write_fb Write() returned ec=" << write_ec.message();
    write_completed = true;
  });

  // The write must still be stuck - nobody is reading conn_socket_.
  LOG(WARNING) << "diag: sleeping 100ms";
  ThisFiber::SleepFor(100ms);
  LOG(WARNING) << "diag: woke up, write_completed=" << write_completed;
  EXPECT_FALSE(write_completed) << "write should not have completed - nobody is draining the peer";

  // CancelInFlightOps() must wake the suspended fiber instead of leaving it stuck forever.
  LOG(WARNING) << "diag: calling CancelInFlightOps()";
  error_code cancel_ec = proactor_->Await(
      [&] { return static_cast<LinuxSocketBase*>(sock.get())->CancelInFlightOps(); });
  LOG(WARNING) << "diag: CancelInFlightOps() returned ec=" << cancel_ec.message();
  EXPECT_FALSE(cancel_ec) << cancel_ec.message();

  LOG(WARNING) << "diag: joining write_fb";
  write_fb.Join();
  LOG(WARNING) << "diag: write_fb joined";
  EXPECT_TRUE(write_completed);
  EXPECT_TRUE(write_ec) << "expected an error after cancellation";

  proactor_->Await([&] { std::ignore = sock->Close(); });
}

// Regression test: CancelInFlightOps()'s fd-wide cancel used to be able to silently sweep up an
// unrelated RegisterOnErrorCb() poll registered on the very same socket, leaving UringSocket's
// error_cb_wrapper_ dangling - which later crashed Close() via LOG(DFATAL). Registering an error
// callback alongside a stalled write must not trip that; Close() below must not crash.
TEST_P(FiberSocketTest, CancelInFlightOpsWithErrorCb) {
  unique_ptr<FiberSocketBase> sock;
  Done write_done;
  error_code write_ec;

  proactor_->Await([&] {
    sock.reset(proactor_->CreateSocket());
    error_code ec = sock->Connect(listen_ep_);
    EXPECT_FALSE(ec);
    sock->RegisterOnErrorCb([](uint32_t) {});
  });
  accept_fb_.Join();
  ASSERT_FALSE(accept_ec_);

  // Shrink the outgoing buffer so a large write genuinely cannot complete synchronously while
  // nobody drains the peer (conn_socket_ never reads in this test).
  proactor_->AwaitBrief([&] {
    int sndbuf = 1024;
    CHECK_EQ(0, setsockopt(sock->native_handle(), SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf)));
  });

  constexpr size_t kBufSize = 16 * 1024 * 1024;  // Exceeds any realistic kernel socket buffer.
  std::unique_ptr<uint8_t[]> buf(new uint8_t[kBufSize]);
  proactor_->Await([&] {
    sock->AsyncWrite(io::Bytes(buf.get(), kBufSize), [&](error_code ec) {
      write_ec = ec;
      write_done.Notify();
    });
  });

  EXPECT_FALSE(write_done.WaitFor(100ms))
      << "write should not have completed - nobody is draining the peer";

  error_code cancel_ec = proactor_->Await(
      [&] { return static_cast<LinuxSocketBase*>(sock.get())->CancelInFlightOps(); });
  EXPECT_FALSE(cancel_ec) << cancel_ec.message();

  ASSERT_TRUE(write_done.WaitFor(3s))
      << "AsyncWrite callback did not fire after CancelInFlightOps()";
  EXPECT_TRUE(write_ec) << "expected an error after cancellation";

  // Must not crash: previously UringSocket::Close() would LOG(DFATAL) here because
  // error_cb_wrapper_ was left dangling by the broad cancel above. Deliberately NOT calling
  // CancelOnErrorCb() here first - CancelInFlightOps() must have already handled it internally.
  proactor_->Await([&] { std::ignore = sock->Close(); });
}

}  // namespace fb2
}  // namespace util
