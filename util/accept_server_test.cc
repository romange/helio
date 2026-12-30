// Copyright 2021, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//
#include "util/accept_server.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <netinet/tcp.h>

#include <boost/beast/http/dynamic_body.hpp>
#include <boost/beast/http/string_body.hpp>
#include <boost/beast/http/write.hpp>
#include <thread>

#include "base/gtest.h"
#include "base/logging.h"
#include "util/asio_stream_adapter.h"
#include "util/fibers/epoll_proactor.h"
#include "util/fibers/pool.h"
#include "util/listener_interface.h"

namespace util {

using namespace std;
namespace h2 = boost::beast::http;
using fb2::Pool;

#ifdef __linux__
#define USE_URING 1
#else
#define USE_URING 0
#endif

class TestConnection : public Connection {
 public:
  TestConnection(ProactorPool* pp) : pp_(pp) {
  }

  unsigned migrations = 0;

 protected:
  void HandleRequests() final;

 private:
  ProactorPool* pp_;
};

void TestConnection::HandleRequests() {
  ThisFiber::SetName("ServerConnection");

  char buf[128];
  boost::system::error_code ec;

  AsioStreamAdapter<FiberSocketBase> asa(*socket_);

  while (true) {
    size_t res = asa.read_some(boost::asio::buffer(buf), ec);

    // holds for macos or epoll.
    if (ec == std::errc::connection_aborted || ec == boost::asio::error::eof)
      break;

    CHECK(!ec) << ec << "/" << ec.message();
    if (res == 0)
      break;

    string_view sv(buf, res);
    if (sv == "migrate") {
      ++migrations;
      ProactorBase* other = (pp_->at(0) == socket_->proactor()) ? pp_->at(1) : pp_->at(0);
      CHECK(socket_->proactor() != other);
      listener()->Migrate(this, other);
      CHECK(socket_->proactor() == other);
    }
    asa.write_some(boost::asio::buffer(buf, res), ec);

    if (FiberSocketBase::IsConnClosed(ec))
      break;

    CHECK(!ec);
  }
  VLOG(1) << "TestConnection exit";
}

const char* kMaxConnectionsError = "max connections received";

class TestListener : public ListenerInterface {
 public:
  virtual Connection* NewConnection(ProactorBase* context) final {
    return new TestConnection(pool());
  }

  virtual void OnMaxConnectionsReached(FiberSocketBase* sock) override {
    sock->Write(io::Buffer(kMaxConnectionsError));
  }
};

class AcceptServerTest : public testing::TestWithParam<bool> {
 protected:
  void SetUp() override;

  void TearDown() override {
    client_sock_->proactor()->Await([&] { std::ignore = client_sock_->Close(); });
    as_->Stop(true);
    watchdog_done_.Notify();
    watchdog_fiber_.Join();
    pp_->Stop();
  }

  static void SetUpTestCase() {
  }

  bool UseIPv6() const {
    return GetParam();
  }

  FiberSocketBase::endpoint_type ep_;

  std::unique_ptr<ProactorPool> pp_;
  std::unique_ptr<AcceptServer> as_;
  std::unique_ptr<FiberSocketBase> client_sock_;
  TestListener* listener_;
  fb2::Fiber watchdog_fiber_;
  fb2::Done watchdog_done_;
};

// Add parameterization to run tests with both IPv4 and IPv6
INSTANTIATE_TEST_SUITE_P(IPVersions, AcceptServerTest, testing::Values(false, true),
                         [](const auto& info) { return info.param ? "IPv6" : "IPv4"; });

const uint16_t kPort = 1234;

void AcceptServerTest::SetUp() {
#if USE_URING
  ProactorPool* up = Pool::IOUring(16, 2);
#else
  ProactorPool* up = Pool::Epoll(2);
#endif
  pp_.reset(up);
  pp_->Run();

  as_.reset(new AcceptServer{up});
  listener_ = new TestListener();

  // Add appropriate listener based on the parameter
  auto ec = UseIPv6() ? as_->AddListener("::1", kPort, listener_)         // IPv6
                      : as_->AddListener("localhost", kPort, listener_);  // IPv4
  CHECK(!ec) << ec;
  as_->Run();

  ProactorBase* pb = pp_->GetNextProactor();
  client_sock_.reset(pb->CreateSocket());

  // Use IPv4 or IPv6 address based on the parameter
  boost::asio::ip::address address;
  if (UseIPv6()) {
    address = boost::asio::ip::make_address("::1");  // IPv6 loopback
  } else {
    address = boost::asio::ip::make_address("127.0.0.1");  // IPv4 loopback
  }
  ep_ = FiberSocketBase::endpoint_type{address, kPort};

  pb->Await([&] {
    ThisFiber::SetName("ClientConnect");
    FiberSocketBase::error_code ec = client_sock_->Connect(ep_);
    CHECK(!ec) << ec.message();
  });

  watchdog_fiber_ = pp_->GetNextProactor()->LaunchFiber([this] {
    ThisFiber::SetName("Watchdog");

    if (!watchdog_done_.WaitFor(10s)) {
      LOG(ERROR) << "Deadlock detected!!!!";

      fb2::Mutex m;
      pp_->AwaitFiberOnAll([&m](unsigned index, ProactorBase* base) {
        std::unique_lock lk(m);
        LOG(ERROR) << "Proactor ------------------------" << index << " ---------------:\n";
        fb2::PrintFiberStackTracesInThread();
        LOG(ERROR) << "Proactor ------------------------" << index << " end---------------\n";
      });
      LOG(FATAL) << "Deadlock detected!!!!";
    }
  });
}

void RunClient(FiberSocketBase* fs) {
  LOG(INFO) << ": Ping-client started";
  AsioStreamAdapter<> asa(*fs);

  ASSERT_TRUE(fs->IsOpen());

  h2::request<h2::string_body> req(h2::verb::get, "/", 11);
  req.body().assign("foo");
  req.prepare_payload();
  h2::write(asa, req);
  uint8_t buf[128];
  fs->Recv(io::MutableBytes(buf));
  LOG(INFO) << ": echo-client stopped";
}

TEST_P(AcceptServerTest, Basic) {
  LOG(INFO) << "Running Basic test for " << (UseIPv6() ? "IPv6" : "IPv4");
  client_sock_->proactor()->Await([&] { RunClient(client_sock_.get()); });
}

TEST_P(AcceptServerTest, Break) {
  usleep(1000);
}

TEST_P(AcceptServerTest, ConnectionsLimit) {
  listener_->SetMaxClients((1 << 16) - 1);
  ASSERT_EQ(listener_->GetMaxClients(), (1 << 16) - 1);
  listener_->SetMaxClients(1);
  ASSERT_EQ(listener_->GetMaxClients(), 1);
  this_thread::sleep_for(10ms);

#if 0  // this test does not work with direct-fd on kernels < 6.4
  std::thread t1([this] {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(fd, 0);

    const int val = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &val, sizeof(val));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(this->ep.port());
    addr.sin_addr.s_addr = INADDR_ANY;

    int res = connect(fd, (struct sockaddr*)&addr, sizeof(addr));
    ASSERT_EQ(res, 0);

    char buf[128];
    res = recv(fd, buf, sizeof(buf), 0);
    ASSERT_EQ(24, res);  // error message
    ASSERT_EQ(0, strcmp(buf, kMaxConnectionsError));
    res = send(fd, buf, sizeof(buf), MSG_NOSIGNAL);
    ASSERT_EQ(sizeof(buf), res);
    LOG(INFO) << "before receive";
    res = recv(fd, buf, sizeof(buf), MSG_NOSIGNAL);  // is stuck on < 6.4 kernels
    LOG(INFO) << "after receive";
    ASSERT_EQ(-1, res);
    close(fd);
  });
  t1.join();
#endif
  listener_->SetMaxClients((1 << 16) - 1);
  ASSERT_EQ(listener_->GetMaxClients(), (1 << 16) - 1);
}

TEST_P(AcceptServerTest, UDS) {
#ifdef __APPLE__
  GTEST_SKIP() << "Skipped AcceptServerTest.UDS test on MacOS";
  return;
#endif
  AcceptServer as{pp_.get(), false};
  const char kSockPath[] = "/tmp/uds.sock";
  unlink(kSockPath);
  auto ec = as.AddUDSListener(kSockPath, 0700, new TestListener);
  ASSERT_FALSE(ec) << ec;
  as.Run();
  as.Stop(true);
}

TEST_P(AcceptServerTest, Migrate) {
  // Make sure the connection is active.
  client_sock_->proactor()->Await([&] { RunClient(client_sock_.get()); });

  // Find the server connection.
  vector<pair<unsigned, Connection*>> conns;
  listener_->TraverseConnections([&](unsigned tid, Connection* c) { conns.emplace_back(tid, c); });
  ASSERT_EQ(1, conns.size());
  TestConnection* conn = (TestConnection*)conns[0].second;
  ASSERT_EQ(0, conn->migrations);

  uint8_t buf[32];

  LOG(INFO) << "Before migration loop";

  client_sock_->proactor()->Await([&] {
    ThisFiber::SetName("Client");
    for (unsigned i = 0; i < 200; ++i) {
      auto ec = client_sock_->Write(io::Buffer("migrate"));
      ASSERT_TRUE(!ec);
      VLOG(1) << "Write done " << i;
      auto res = client_sock_->Read(io::MutableBytes(buf, 7));
      ASSERT_TRUE(res && *res == 7);
      VLOG(1) << "Read done " << i;
    }
  });
  ASSERT_EQ(200, conn->migrations);
}

TEST_P(AcceptServerTest, Shutdown) {
  listener_->SetMaxClients(1 << 16);
  auto* proactor = client_sock_->proactor();

  proactor->Await([proactor, this] {
#ifdef __linux__
    constexpr auto kHupMask = POLLHUP | POLLRDHUP;
#else
    constexpr auto kHupMask = POLLHUP;
#endif

    constexpr unsigned kNumSocks = 2000;

    vector<unique_ptr<FiberSocketBase>> socks;
    vector<bool> error_notification(kNumSocks, false);

    unsigned called = 0;
    fb2::CondVarAny cond;

    for (unsigned i = 0; i < kNumSocks; ++i) {
      socks.emplace_back(proactor->CreateSocket());
      error_code ec = socks.back()->Connect(ep_);
      EXPECT_FALSE(ec);

      socks.back()->RegisterOnErrorCb([&, i](int err) {
#ifdef __linux__
        EXPECT_EQ(err, kHupMask);
#else
        // kqueue reports each direction separately, so the read half-close can come first.
        EXPECT_TRUE(err & (kHupMask | fb2::EpollProactor::kReadHangup)) << err;
        if ((err & kHupMask) == 0)
          return;  // Wait for the hangup.
#endif

        // MacOs can send multiple notifications per socket.
        if (!error_notification[i]) {
          ++called;
          error_notification[i] = true;
        }
        cond.notify_one();
      });
    }

    for (unsigned i = 0; i < socks.size(); ++i) {
      std::ignore = socks[i]->Shutdown(SHUT_RDWR);
    }
    fb2::NoOpLock lock;
    EXPECT_TRUE(cond.wait_for(lock, 1s, [&] { return called == kNumSocks; })) << called;

    // Please note that in perfect conditions like with this unit test,
    // we will get ErrorCb trigerred for every socket because both the server and the client
    // exchange FIN packets. With real world scenarios it's not guaranteed that Shutdown
    // will trigger POLLHUP delivery, because it depends on the other size sending FIN as well.
    // See https://man7.org/linux/man-pages/man2/poll.2.html for more details.
    EXPECT_GE(called, socks.size());
    for (unsigned i = 0; i < socks.size(); ++i) {
      socks[i]->CancelOnErrorCb();
      std::ignore = socks[i]->Close();
    }
  });
}

TEST_P(AcceptServerTest, BusyPort) {
  AcceptServer as{pp_.get(), false};

  auto ec = as.AddListener(UseIPv6() ? "::1" : "127.0.0.1", kPort, new TestListener());
  ASSERT_TRUE(ec);
}

#ifdef __linux__

// Runs with both proactor types because they wake a pending Accept() differently.
class PauseListeningTest : public testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    pp_.reset(GetParam() ? Pool::IOUring(16, 2) : Pool::Epoll(2));
    pp_->Run();
    as_.reset(new AcceptServer{pp_.get(), false});
    listener_ = new TestListener();

    uint16_t port = 0;
    pp_->at(0)->Await([&port] { PickFreePortOnThread(&port); });
    ASSERT_NE(0, port);

    error_code ec = as_->AddListener("127.0.0.1", port, listener_);
    ASSERT_FALSE(ec) << ec.message();
    ep_ = listener_->socket()->LocalEndpoint();
  }

  void TearDown() override {
    // Hangs if a paused listener is not woken up by the shutdown.
    as_->Stop(true);
    pp_->at(0)->Await([this] {
      for (auto& sock : socks_)
        std::ignore = sock->Close();
    });
    as_.reset();
    pp_->Stop();
  }

  static void PickFreePortOnThread(uint16_t* port) {
    unique_ptr<FiberSocketBase> probe{ProactorBase::me()->CreateSocket()};
    ASSERT_FALSE(probe->Create());
    FiberSocketBase::endpoint_type any{boost::asio::ip::make_address("127.0.0.1"), 0};
    ASSERT_FALSE(probe->Bind(any.data(), any.size()));
    *port = probe->LocalEndpoint().port();
    ASSERT_FALSE(probe->Close());
  }

  // Returns null if the connection was refused.
  FiberSocketBase* Connect() {
    return pp_->at(0)->Await([this] { return ConnectOnThread(); });
  }

  FiberSocketBase* ConnectOnThread() {
    unique_ptr<FiberSocketBase> sock{ProactorBase::me()->CreateSocket()};
    if (error_code ec = sock->Connect(ep_); ec) {
      // EpollSocket reports any asynchronous connect failure as connection_aborted.
      EXPECT_EQ(ec, GetParam() ? errc::connection_refused : errc::connection_aborted);
      std::ignore = sock->Close();
      return nullptr;
    }
    sock->set_timeout(5000);
    return socks_.emplace_back(std::move(sock)).get();
  }

  void Ping(FiberSocketBase* sock) {
    pp_->at(0)->Await([sock] { PingOnThread(sock); });
  }

  static void PingOnThread(FiberSocketBase* sock) {
    ASSERT_TRUE(sock);
    uint8_t buf[4];
    ASSERT_FALSE(sock->Write(io::Buffer("ping")));
    auto res = sock->Read(io::MutableBytes(buf));
    ASSERT_TRUE(res) << res.error().message();
    ASSERT_EQ(4u, *res);
  }

  unique_ptr<FiberSocketBase> ListenOnSamePort() {
    unique_ptr<FiberSocketBase> other;
    pp_->at(0)->Await([this, &other] { ListenOnSamePortOnThread(&other); });
    return other;
  }

  void ListenOnSamePortOnThread(unique_ptr<FiberSocketBase>* out) {
    // SO_REUSEADDR allows another socket to bind to the port as long as nobody listens on it.
    unique_ptr<FiberSocketBase> other{ProactorBase::me()->CreateSocket()};
    ASSERT_FALSE(other->Create());
    const int val = 1;
    ASSERT_EQ(0, setsockopt(other->native_handle(), SOL_SOCKET, SO_REUSEADDR, &val, sizeof(val)));
    ASSERT_FALSE(other->Bind(ep_.data(), ep_.size()));
    ASSERT_FALSE(other->Listen(1));
    *out = std::move(other);
  }

  void CloseSocket(unique_ptr<FiberSocketBase> sock) {
    pp_->at(0)->Await([&sock] { std::ignore = sock->Close(); });
  }

  unique_ptr<ProactorPool> pp_;
  unique_ptr<AcceptServer> as_;
  TestListener* listener_ = nullptr;
  FiberSocketBase::endpoint_type ep_;
  vector<unique_ptr<FiberSocketBase>> socks_;
};

INSTANTIATE_TEST_SUITE_P(Proactors, PauseListeningTest, testing::Values(false, true),
                         [](const auto& info) { return info.param ? "Uring" : "Epoll"; });

TEST_P(PauseListeningTest, PauseResume) {
  as_->Run();

  FiberSocketBase* first = Connect();
  Ping(first);

  for (unsigned i = 0; i < 5; ++i) {
    ASSERT_FALSE(listener_->PauseListening());
    ASSERT_FALSE(listener_->PauseListening());  // no-op
    EXPECT_EQ(nullptr, Connect());
    Ping(first);

    ASSERT_FALSE(listener_->ResumeListening());
    ASSERT_FALSE(listener_->ResumeListening());  // no-op
    EXPECT_EQ(ep_, listener_->socket()->LocalEndpoint());
    Ping(Connect());
  }

  // The accept loop may observe the interruption only after the listener has been resumed.
  for (unsigned i = 0; i < 100; ++i) {
    ASSERT_FALSE(listener_->PauseListening());
    ASSERT_FALSE(listener_->ResumeListening());
  }
  Ping(Connect());
  Ping(first);

  // Shut down while paused and with open connections.
  ASSERT_FALSE(listener_->PauseListening());
}

TEST_P(PauseListeningTest, StartPaused) {
  ASSERT_FALSE(listener_->PauseListening());
  as_->Run();

  EXPECT_EQ(nullptr, Connect());
  ASSERT_FALSE(listener_->ResumeListening());
  Ping(Connect());
}

TEST_P(PauseListeningTest, StopWithoutResume) {
  ASSERT_FALSE(listener_->PauseListening());
  as_->Run();
}

TEST_P(PauseListeningTest, PortTaken) {
  as_->Run();
  ASSERT_FALSE(listener_->PauseListening());

  unique_ptr<FiberSocketBase> other = ListenOnSamePort();
  ASSERT_TRUE(other);
  EXPECT_EQ(listener_->ResumeListening(), errc::address_in_use);
  CloseSocket(std::move(other));

  ASSERT_FALSE(listener_->ResumeListening());
  Ping(Connect());
}

// The options that are set on a paused socket apply to the connections accepted after resuming.
TEST_P(PauseListeningTest, SetOptionsWhilePaused) {
  as_->Run();

  auto max_seg = [](FiberSocketBase* sock) {
    int val = 0;
    socklen_t len = sizeof(val);
    EXPECT_EQ(0, getsockopt(sock->native_handle(), IPPROTO_TCP, TCP_MAXSEG, &val, &len));
    return val;
  };

  const int kMaxSeg = 1024;
  FiberSocketBase* before = Connect();
  Ping(before);
  EXPECT_GT(max_seg(before), kMaxSeg);

  ASSERT_FALSE(listener_->PauseListening());
  int fd = listener_->socket()->native_handle();
  ASSERT_EQ(0, setsockopt(fd, IPPROTO_TCP, TCP_MAXSEG, &kMaxSeg, sizeof(kMaxSeg)));
  ASSERT_FALSE(listener_->ResumeListening());

  FiberSocketBase* after = Connect();
  Ping(after);
  EXPECT_LE(max_seg(after), kMaxSeg);
}

TEST_P(PauseListeningTest, PortZero) {
  auto* listener = new TestListener;
  ASSERT_FALSE(as_->AddListener("127.0.0.1", 0, listener));
  as_->Run();
  EXPECT_EQ(listener->PauseListening(), errc::operation_not_supported);
  EXPECT_EQ(listener->ResumeListening(), errc::operation_not_supported);
}

TEST_P(PauseListeningTest, UDS) {
  const string path = absl::StrCat(testing::TempDir(), "/pause_listening_", getpid(), ".sock");
  unlink(path.c_str());
  absl::Cleanup remove_sock = [&path] { unlink(path.c_str()); };

  auto* listener = new TestListener;
  ASSERT_FALSE(as_->AddUDSListener(path.c_str(), 0700, listener));
  as_->Run();
  EXPECT_EQ(listener->PauseListening(), errc::operation_not_supported);
  EXPECT_EQ(listener->ResumeListening(), errc::operation_not_supported);
}

#endif  // __linux__

}  // namespace util
