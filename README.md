# Helio - backend development framework in C++ using io_uring and epoll event-loop.

=====

[![ci-tests](https://github.com/romange/async/actions/workflows/ci.yml/badge.svg)](https://github.com/romange/async/actions/workflows/ci.yml)

[![codecov](https://codecov.io/gh/romange/helio/graph/badge.svg?token=2TIU52DK17)](https://codecov.io/gh/romange/helio)

Async is a set of C++ primitives that allows you efficient and rapid development
in c++17 on Linux systems. The focus is mostly on backend development, data processing, etc.


1. Dependency on [abseil-cpp](https://github.com/abseil/abseil-cpp/)
2. Dependency on [Boost 1.71](https://www.boost.org/doc/libs/1_71_0/doc/html/)
3. Uses ninja-build on top of cmake
4. Built artifacts are docker-friendly.
6. HTTP server implementation.
7. Fibers library and fiber-friendly synchronization primitives.


I will gradually add explanations for the most crucial blocks in this library.

## Acknowledgments
Helio has utilized [Boost.Fiber](https://github.com/boostorg/fiber) until May 2023.
After this period, the fibers functionality
was integrated directly into Helio code. This transition involved adapting and reworking
portions of the original Boost.Fiber code to align with Helio's coding conventions
and architecture.

The design and implementation of Helio fibers draw significant inspiration from Boost.Fiber.
Certain segments of the Boost.Fiber code were selectively adopted and modified for
seamless incorporation into Helio. We extend our deepest gratitude and recognition to @olk
and all the contributors of Boost.Fiber for their foundational work.

The decision to replicate and modify the original code was driven by the necessity
for greater flexibility. Specifically, it was easier to evolve Helio's polling mechanism
when we had full control over the fibers internal interfaces.

## Differrences between Boost.Fiber and helio fb2 fibers.
Helio fb2 library adopts similar non-intrusive, shared nothing design similarly to Boost.Fiber.
However, helio's fb2 library is more opinionated and also provides full networking support
for asynchronous multi-threaded execution. helio fibers allows injecting a custom dispatch
policy "util::fb2::DispatchPolicy" directly into a dispatching fiber,
while Boost.Fiber requires using a separate fiber to handle the I/O polling.
In addition, Boost.Fiber inter-thread notification mechanism (aka remote ready queue)
required locking while helio fibers use a lockless queue.

## Setting Up & Building
   ```bash
   > sudo ./install-dependencies.sh
   > ./blaze.sh -release
   > cd build-opt && ninja -j4 echo_server

   ```
   *third_party* folder is checked out under build directories.

   To reuse built dependencies between worktrees, opt in when configuring each worktree:

   ```bash
   ./blaze.sh -DHELIO_SHARED_DEPS=ON
   ```

   The first configuration builds all enabled dependencies in `~/.cache/helio/deps` (or
   `$XDG_CACHE_HOME/helio/deps`); matching configurations reuse them. Set
   `-DHELIO_SHARED_DEPS_DIR=/path/to/cache` to choose another location. Each worktree
   still needs its own build directory. This mode supports single-configuration builds
   without PGO or custom toolchains. It rejects `-march=native`; on s390x, where that
   is the default, set `-DMARCH_OPT=...` to an explicit CPU baseline shared by the hosts.
   Helio builds dependencies in the consuming build directory if the parent sets include
   directories or uses generator expressions in directory compile definitions, compile options,
   or link options.
   The initial dependency build uses up to 8 parallel jobs by default; set
   `CMAKE_BUILD_PARALLEL_LEVEL` to choose another limit.
   CMake uses `ccache` for C and C++ compilation when available, unless a compiler
   launcher is explicitly set. Set both `CMAKE_C_COMPILER_LAUNCHER` and
   `CMAKE_CXX_COMPILER_LAUNCHER` to empty values to disable it.
   The build uses Abseil logging and the native AWS S3 implementation. After
   upgrading system libraries or headers, remove the cache and reconfigure each worktree.

   Projects that include `third_party.cmake` can add their own dependencies to the
   bootstrap by setting `HELIO_SHARED_DEPS_EXTRA_ROOT`, `HELIO_SHARED_DEPS_EXTRA_FILE`
   (relative to that root), `HELIO_SHARED_DEPS_EXTRA_PATHS` (files and directories to
   copy and hash), and `HELIO_SHARED_DEPS_EXTRA_VARS` (configuration variables to
   pass and hash) before the include. The extra file must be included in the paths.
   List regular files and directories without symbolic links. Put the cache outside any
   directory listed in `HELIO_SHARED_DEPS_EXTRA_PATHS`.
   Include the extra file in the consuming build after `third_party.cmake` as well:
   its dependency definitions need to run in both builds. Raw `ExternalProject_Add`
   calls must be suppressed in the consuming build.

   Then, from 2 tabs run:

   ```bash
     server> ./echo_server --logtostderr
     client> ./echo_server --connect=localhost --n 100000 --c=4
   ```


## HTTP

HTTP handler is implemented using [Boost.Beast](https://www.boost.org/doc/libs/1_71_0/libs/beast/doc/html/index.html) library. It's integrated with the io_uring-based ProactorPool.
Please see [http_main.cc](https://github.com/romange/async/blob/master/util/http/http_main.cc), for example. HTTP also provides support for backend monitoring (Varz status page) and for an extensible debugging interface. With monitoring C++ backend returns JSON object that is formatted inside status page in the browser. To check how it looks, please go to [localhost:8080](http://localhost:8080) while `echo_server` is running.


### Query-aware authorization

`HttpListenerBase::SetAuthFunctorWithQuery` accepts a callback with the signature
`bool(std::string_view path, const http::QueryArgs& args, std::string_view username,
std::string_view password)`. It runs before built-in and registered handlers. Return
`false` to reject a request with HTTP 401. The existing three-argument callback is
also supported via `SetAuthFunctor`. Passing an empty callback to either setter
disables authorization checks; `SetAuthFunctor(nullptr)` and `SetAuthFunctor({})`
remain supported.

Query arguments are parsed once and shared with the handler. They retain duplicate
parameters and are not URL-decoded; their string views must not outlive the callback.
For example, an application can deny `/flagz` requests containing a nonempty `flag`
parameter to prevent flag mutation while retaining flag listing. A `flag` parameter
without a `value` still attempts to write an empty value.

### Self-profiling
Every http-powered backend has integrated CPU profiling capabilities using [gperf-tools](https://github.com/gperftools/gperftools) and [pprof](https://github.com/google/pprof)
Profiling can be triggered in prod using magic-url commands. Enabled profiling usually has a very minimal impact on CPU performance of the running backend.

### Logging
Logging uses Abseil's logging library, with per-severity log files and runtime verbosity controls.
The `s3_demo` example uses Helio's native S3 implementation; the AWS SDK-backed implementation
has been removed.

## Tests
ASYNC uses a googletest+gmock unit-test environment.

## Linux system information

`io/proc_reader.h` provides `ReadCpuInfo()` for `/proc/cpuinfo`, `ReadDmiInfo()` for
whitespace-trimmed sysfs DMI attributes, and the existing process and memory
readers. CPU hypervisor status is explicitly unknown, absent, or present; an absent
flag does not prove that the machine is bare metal.

`ReadCpuInfo()` returns `io::Result<CpuInfo>`. `ReadDmiInfo()` retains each
attribute's `io::Result`, so callers can inspect missing or unreadable attributes
independently. Both readers accept an alternate path for mounted system trees.

`util/cloud/platform_info.h` provides `util::cloud::PlatformInfo::Create()` for
local cloud, hypervisor, and deployment classification, keeping these heuristics
out of the I/O layer. The result retains each source's `io::Result` alongside the
classification enums. Detection uses DMI, CPU flags, environment variables, and
runtime marker files, without contacting metadata services. A file-root prefix
can be passed to inspect a mounted system tree; environment markers still
describe the current process. Consumers map enums to application-specific labels.

## Conventions
Third_party packages have `TRDP::` prefix in `CMakeLists.txt`. absl libraries have prefix
`absl::...`.
