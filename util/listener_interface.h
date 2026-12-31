// Copyright 2021, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//

#pragma once

#include <cstdint>
#include <memory>
#include <unordered_map>

#include "base/pmr/memory_resource.h"
#include "util/fiber_socket_base.h"
#include "util/fibers/synchronization.h"

namespace util {

class ProactorPool;
class Connection;
class AcceptServer;

/**
 * @brief Abstracts away connections implementation and their life-cycle.
 *
 */
class ListenerInterface {
 public:
  using ProactorBase = fb2::ProactorBase;

  virtual ~ListenerInterface();

  void InitByAcceptServer(ProactorPool* pool, PMR_NS::memory_resource* mr);

  //! Creates a dedicated handler for a new connection.
  //! Called per new accepted connection
  virtual Connection* NewConnection(fb2::ProactorBase* pb) = 0;

  //! Hook to be notified when listener interface start listening and accepting sockets.
  //! Called once.
  virtual void PreAcceptLoop(fb2::ProactorBase* pb) {
  }

  // Called by AcceptServer when shutting down start and before all connections are closed.
  virtual void PreShutdown() {
  }

  // Called by AcceptServer when shutting down finalized and after all connections are closed.
  virtual void PostShutdown() {
  }

  // Is called once when a server socket for this listener is configured and before
  // bind is called.
  virtual std::error_code ConfigureServerSocket(int fd);

  virtual fb2::ProactorBase* PickConnectionProactor(FiberSocketBase* sock);

  // This callback should not preempt because we traverse the list of connections
  // without locking it.
  // TraverseCB accepts the thread index and the connection pointer.
  using TraverseCB = std::function<void(unsigned, Connection*)>;

  // traverses all client connections in all threads. cb must be thread safe.
  // cb should not keep Connection* pointers beyond the run of this function because
  // Connection* are valid only during the call to cb.
  void TraverseConnections(TraverseCB cb);

  // traverses all client connection in current thread. cb must adhere to rules from
  // `TraverseConnections`. Specifically, cb should not fiber block so that the underlying
  // connection list won't change during the traversal.
  // Note: This function may preempt internally (e.g., waiting for active migrations to finish).
  Connection* TraverseConnectionsOnThread(TraverseCB cb, uint32_t limit, Connection* from);

  // Must be called from the connection fiber (that runs HandleRequests() function).
  // Moves the calling fiber from its thread to to dest proactor thread.
  // Updates socket_ and listener interface bookeepings.
  void Migrate(Connection* conn, fb2::ProactorBase* dest);

  FiberSocketBase* socket() {
    return sock_.get();
  }

  // Set the max clients value. Attempts to increase the rlimit for max open connections
  // if it is too low.
  void SetMaxClients(uint32_t max_clients);
  uint32_t GetMaxClients() const;

  void SetConnFiberStackSize(uint32_t size) {
    conn_fiber_stack_size_ = size;
  }

  // Stops accepting the new sockets. Any incomming connection is immediately closed.
  // The listener continues runnning.
  void pause_accepting() {
    pause_accepting_ = true;
  }

  void resume_accepting() {
    pause_accepting_ = false;
  }

  // Stops listening, so that new connections are refused by the kernel, unlike with
  // pause_accepting(). The port stays bound and the accepted connections are not affected.
  // Connections that wait in the kernel accept queue are reset.
  // Can be called before AcceptServer::Run() to start the server with a paused listener.
  // Does nothing if the listener is already paused. Supported only for TCP sockets bound to an
  // explicit (non-zero) port on Linux.
  //
  // The kernel resets some of the socket options when it stops listening, for example TCP_MAXSEG
  // and TCP_RTO_MIN_US. It is the responsibility of the caller to set them again on
  // socket()->native_handle() before calling ResumeListening(). ConfigureServerSocket() is not
  // called again.
  //
  // Both functions must be called after the listener was added to AcceptServer.
  // They can be called from any thread and block the calling fiber.
  ABSL_MUST_USE_RESULT std::error_code PauseListening();

  // Listens again on the same address. Does nothing if the listener is not paused.
  // Fails if another socket started listening on this port in the meantime, unless both sockets
  // use SO_REUSEPORT. Upon failure the listener stays paused and the call can be retried.
  ABSL_MUST_USE_RESULT std::error_code ResumeListening();

 protected:
  ProactorPool* pool() {
    return pool_;
  }

  virtual void OnConnectionStart(Connection* conn) {
  }

  virtual void OnConnectionClose(Connection* conn) {
  }

  // Called when a connection is rejected because max connections number was reached.
  // Override to send an error message to the socket.
  virtual void OnMaxConnectionsReached(FiberSocketBase* sock) {
  }

 private:
  struct TLConnList;  // threadlocal connection list. contains connections for that thread.
  using ListenerConnMap = std::unordered_map<ListenerInterface*, TLConnList*>;

  void RunAcceptLoop();

  void RunSingleConnection(Connection* conn);

  // Can be called from any thread. Blocks the calling fiber.
  void StopAccepting();

#ifdef __linux__
  std::error_code PauseListeningOnThread();
  std::error_code ResumeListeningOnThread();
#endif

  static ListenerConnMap* GetSafeTlsConnMap();

  static thread_local ListenerConnMap listener_map;

  std::unique_ptr<FiberSocketBase> sock_;
  // Number of max connections. Unlimited by default.
  uint32_t max_clients_{UINT32_MAX};

  uint32_t conn_fiber_stack_size_ = 64 * 1024;

  // Number of current open connections. Incremented in RunAcceptLoop, decremented at the end of
  // RunSingleConnection.
  std::atomic_uint32_t open_connections_{0};

  ProactorPool* pool_ = nullptr;
  PMR_NS::memory_resource* mr_;
  bool pause_accepting_ = false;

  // The fields below are accessed only from the proactor thread of sock_ once it is running.
  bool listen_paused_ = false;
  bool autobound_ = false;  // Set by AcceptServer when bound to port 0.

  // Incremented on every pause. Tells the accept loop that Accept() was interrupted by a pause
  // even if the listener has been resumed since then.
  uint32_t pause_epoch_ = 0;
  uint16_t backlog_ = 0;       // Set by AcceptServer.
  fb2::CondVarAny listen_cv_;  // Wakes the accept loop upon resume or shutdown.

  // we want to prevent from migrations running in parallel to traversals using
  // the following rules:
  // 1. Multiple traversals can run in parallel.
  // 2. Multiple migrations  can run in parallel.
  // 3. Traversals are not common, therefore to prevent starvation in frequent migration
  //    scenarios, traversals must be able to proceed.
  //
  // We divide this 64 bit integer into 32 high-bit migration counter and 32 low-bit
  // traversal counter. Any of the parties can progress only if the other is 0.
  // The code however is not symmetric, see cc file for more details.
  std::atomic_uint64_t migrate_traversal_state_{0};
  constexpr static uint64_t kMigrateVal = 1ULL << 32;
  constexpr static uint64_t kTraverseVal = 1ULL;
  friend class AcceptServer;
};

}  // namespace util
