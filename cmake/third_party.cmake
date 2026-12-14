# Guard
if(HELIO_THIRD_PARTY_INCLUDED)
  return()
endif()
set(HELIO_THIRD_PARTY_INCLUDED TRUE)

set(HELIO_CMAKE_DIR "${CMAKE_CURRENT_LIST_DIR}" CACHE INTERNAL "helio cmake module dir")

# Avoid warning about DOWNLOAD_EXTRACT_TIMESTAMP in CMake 3.24:
if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.24.0")
 cmake_policy(SET CMP0135 NEW)
endif()

if(POLICY CMP0144)
  cmake_policy(SET CMP0144 NEW) # find_package() uses upper-case <PACKAGENAME>_ROOT variables
endif()

cmake_policy (SET CMP0079 NEW)
if (POLICY CMP0169)
  cmake_policy (SET CMP0169 OLD) # silence deprecation warning about FetchContent_Populate
endif()

set(THIRD_PARTY_DIR "${CMAKE_CURRENT_BINARY_DIR}/third_party")

SET_DIRECTORY_PROPERTIES(PROPERTIES EP_PREFIX ${THIRD_PARTY_DIR})

Include(ExternalProject)
Include(FetchContent)

option (WITH_UNWIND "Enable libunwind support" ON)
option (WITH_GPERF "Compile with gperf" ON)
option (WITH_GCP "Include GCP client for working with GCP" ON)
option (WITH_AWS_CLOUD "Enable AWS cloud support" ON)

find_package(Threads REQUIRED)
if(HELIO_SHARED_DEPS AND NOT HELIO_DEPS_BOOTSTRAP)
  include("${CMAKE_CURRENT_LIST_DIR}/shared_dependencies.cmake")
endif()

if(HELIO_DEPS_BOOTSTRAP)
  set(ABSL_ENABLE_INSTALL ON CACHE BOOL "" FORCE)
endif()


if(HELIO_SHARED_DEPS AND NOT HELIO_DEPS_BOOTSTRAP)
  set(THIRD_PARTY_LIB_DIR "${_helio_prefix}/third_party")
  set(THIRD_PARTY_DIR "${_helio_build}/third_party")
elseif(HELIO_DEPS_BOOTSTRAP)
  set(THIRD_PARTY_LIB_DIR "${CMAKE_INSTALL_PREFIX}/third_party")
else()
  set(THIRD_PARTY_LIB_DIR "${THIRD_PARTY_DIR}/libs")
endif()
if(NOT HELIO_SHARED_DEPS OR HELIO_DEPS_BOOTSTRAP)
  file(MAKE_DIRECTORY ${THIRD_PARTY_LIB_DIR})
endif()

set(THIRD_PARTY_CXX_FLAGS "-std=c++17 -O3 -DNDEBUG -fPIC -fno-stack-protector")

# Add platform-specific flags based on compiler
if (APPLE)
  # On macOS, always use clang-compatible flags regardless of symlinks/aliases
  # Check compiler ID first (most reliable), then fall back to real compiler check
  if (CMAKE_CXX_COMPILER_ID STREQUAL "Clang" OR CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
    message(STATUS "THIRD_PARTY: Using clang (ID=${CMAKE_CXX_COMPILER_ID}) - no GCC flags needed")
  else()
    # Double-check: even if ID is not Clang, see if it's actually clang under the hood
    execute_process(COMMAND ${CMAKE_CXX_COMPILER} --version OUTPUT_VARIABLE COMPILER_VERSION)
    if (COMPILER_VERSION MATCHES "clang")
      message(STATUS "THIRD_PARTY: Detected clang via --version check - no GCC flags needed")
    else()
      message(STATUS "THIRD_PARTY: Real GCC detected - adding GCC-specific flags")
      set(THIRD_PARTY_CXX_FLAGS "${THIRD_PARTY_CXX_FLAGS} -fno-stack-clash-protection -Wl,-ld_classic")
    endif()
  endif()
else()
  # Linux/other platforms - assume GCC support
  set(THIRD_PARTY_CXX_FLAGS "${THIRD_PARTY_CXX_FLAGS} -fno-stack-clash-protection")
endif()

function(add_third_party name)
  set(options SHARED)
  set(oneValueArgs CMAKE_PASS_FLAGS URL URL_HASH)
  set(multiValArgs BUILD_COMMAND INSTALL_COMMAND LIB)
  CMAKE_PARSE_ARGUMENTS(parsed "${options}" "${oneValueArgs}" "${multiValArgs}" ${ARGN})

  if (parsed_CMAKE_PASS_FLAGS)
    string(REPLACE " " ";" piped_CMAKE_ARGS ${parsed_CMAKE_PASS_FLAGS})
  endif()

  if (NOT parsed_INSTALL_COMMAND)
    set(parsed_INSTALL_COMMAND make install)
  endif()

  if (NOT parsed_BUILD_COMMAND)
    set(parsed_BUILD_COMMAND make -j4)
  endif()

  set(_DIR ${THIRD_PARTY_DIR}/${name})
  set(INSTALL_ROOT ${THIRD_PARTY_LIB_DIR}/${name})

  # For URL/tarball dependencies, route the download through the shared retry
  # policy (download_retry.cmake). ExternalProject's built-in URL download is
  # single-shot, so a transient network flake fails the build; the retry policy
  # retries with backoff instead. Git-based dependencies are left untouched.
  set(_download_args "")
  if (parsed_URL)
    set(_hash_arg "")
    if (parsed_URL_HASH)
      set(_hash_arg -DEXPECTED_HASH=${parsed_URL_HASH})
    endif()
    set(_download_args
      DOWNLOAD_COMMAND ${CMAKE_COMMAND}
        -DURL=${parsed_URL}
        -DDEST=${_DIR}-src-archive
        -DEXTRACT_DIR=${_DIR}
        ${_hash_arg}
        -P ${HELIO_CMAKE_DIR}/download_retry.cmake)
  endif()

  if (parsed_LIB)
    set(LIB_FILES "")

    foreach (_file ${parsed_LIB})
      LIST(APPEND LIB_FILES "${INSTALL_ROOT}/lib/${_file}")
      if (${_file} MATCHES ".*\.so$")
        set(LIB_TYPE SHARED)
      elseif (${_file} MATCHES ".*\.a$")
        set(LIB_TYPE STATIC)
      elseif("${_file}" STREQUAL "none")
        set(LIB_FILES "")
      else()
        MESSAGE(FATAL_ERROR "Unrecognized lib ${_file}")
      endif()
    endforeach(_file)
  else()
    set(LIB_PREFIX "${INSTALL_ROOT}/lib/lib${name}.")

    if(parsed_SHARED)
      set(LIB_TYPE SHARED)
      STRING(CONCAT LIB_FILES "${LIB_PREFIX}" "so")
    else()
      set(LIB_TYPE STATIC)
      STRING(CONCAT LIB_FILES "${LIB_PREFIX}" "a")
    endif(parsed_SHARED)
  endif()

  if(NOT HELIO_SHARED_DEPS OR HELIO_DEPS_BOOTSTRAP)
    set(_launcher_args "")
    foreach(_lang C CXX)
      if(DEFINED CMAKE_${_lang}_COMPILER_LAUNCHER)
        string(REPLACE ";" "__HELIO_LIST_SEPARATOR__" _launcher
               "${CMAKE_${_lang}_COMPILER_LAUNCHER}")
        list(APPEND _launcher_args "-DCMAKE_${_lang}_COMPILER_LAUNCHER:STRING=${_launcher}")
      endif()
    endforeach()
    ExternalProject_Add(${name}_project
    # DOWNLOAD_DIR must differ from SOURCE_DIR (=_DIR): the downloader removes
    # EXTRACT_DIR (=_DIR) while the step runs with DOWNLOAD_DIR as its CWD.
    DOWNLOAD_DIR ${THIRD_PARTY_DIR}
    SOURCE_DIR ${_DIR}
    INSTALL_DIR ${INSTALL_ROOT}
    UPDATE_COMMAND ""
    ${_download_args}

    BUILD_COMMAND ${parsed_BUILD_COMMAND}

    INSTALL_COMMAND ${parsed_INSTALL_COMMAND}

    # Wrap download, configure and build steps in a script to log output
    LOG_INSTALL ON
    LOG_DOWNLOAD ON
    LOG_CONFIGURE ON
    LOG_BUILD ON
    LOG_PATCH ON
    LOG_UPDATE ON

    CMAKE_GENERATOR "Unix Makefiles"
    BUILD_BYPRODUCTS ${LIB_FILES}
    LIST_SEPARATOR __HELIO_LIST_SEPARATOR__

    # we need those CMAKE_ARGS for cmake based 3rd party projects.
    # CMAKE_ARCHIVE_OUTPUT_DIRECTORY is for static libs
    # CMAKE_LIBRARY_OUTPUT_DIRECTORY is for shared libs
    CMAKE_ARGS -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY:PATH=${INSTALL_ROOT}/lib
        -DCMAKE_LIBRARY_OUTPUT_DIRECTORY:PATH=${INSTALL_ROOT}/lib
        -DCMAKE_BUILD_TYPE:STRING=Release
        -DCMAKE_CXX_COMPILER:STRING=${CMAKE_CXX_COMPILER}
        -DBUILD_TESTING=OFF
        "-DCMAKE_C_FLAGS:STRING=-O3" -DCMAKE_CXX_FLAGS=${THIRD_PARTY_CXX_FLAGS}
        -DCMAKE_INSTALL_PREFIX:PATH=${INSTALL_ROOT}
        ${_launcher_args}
        ${piped_CMAKE_ARGS}
    ${parsed_UNPARSED_ARGUMENTS}
    )

    if(parsed_URL)
      # Custom downloads need a stamp that changes when their URL or hash changes.
      set(_url_stamp "${THIRD_PARTY_DIR}/${name}-url.txt")
      file(WRITE "${_url_stamp}.tmp" "${parsed_URL}\n${parsed_URL_HASH}\n")
      configure_file("${_url_stamp}.tmp" "${_url_stamp}" COPYONLY)
      ExternalProject_Add_StepDependencies(${name}_project download "${_url_stamp}")
    endif()
  else()
    if(NOT IS_DIRECTORY "${INSTALL_ROOT}/include")
      message(FATAL_ERROR "Shared dependency ${name} is missing from ${INSTALL_ROOT}")
    endif()
    foreach(_file IN LISTS LIB_FILES)
      if(NOT EXISTS "${_file}")
        message(FATAL_ERROR "Shared dependency ${name} is missing ${_file}")
      endif()
    endforeach()
    add_custom_target(${name}_project)
  endif()

  string(TOUPPER ${name} uname)
  if(NOT HELIO_SHARED_DEPS OR HELIO_DEPS_BOOTSTRAP)
    file(MAKE_DIRECTORY ${INSTALL_ROOT}/include)
  endif()

  set("${uname}_INCLUDE_DIR" "${INSTALL_ROOT}/include" PARENT_SCOPE)
  if (LIB_TYPE)
    set("${uname}_LIB_DIR" "${INSTALL_ROOT}/lib" PARENT_SCOPE)
    list(LENGTH LIB_FILES LIB_LEN)
    if (${LIB_LEN} GREATER 1)
      foreach (_file ${LIB_FILES})
        get_filename_component(base_name ${_file} NAME_WE)
        STRING(REGEX REPLACE "^lib" "" tname ${base_name})

        add_library(TRDP::${tname} ${LIB_TYPE} IMPORTED)
        if(TARGET ${name}_project)
          add_dependencies(TRDP::${tname} ${name}_project)
        endif()
        set_target_properties(TRDP::${tname} PROPERTIES IMPORTED_LOCATION ${_file}
                              INTERFACE_INCLUDE_DIRECTORIES ${INSTALL_ROOT}/include)
      endforeach(_file)
    else()
        add_library(TRDP::${name} ${LIB_TYPE} IMPORTED)
        if(TARGET ${name}_project)
          add_dependencies(TRDP::${name} ${name}_project)
        endif()
        set_target_properties(TRDP::${name} PROPERTIES IMPORTED_LOCATION ${LIB_FILES}
                              INTERFACE_INCLUDE_DIRECTORIES ${INSTALL_ROOT}/include)
    endif()
  endif()
endfunction()

# Download a tarball via download_retry.cmake into a local file for FetchContent
# to consume, giving FetchContent deps the same retry/backoff as add_third_party.
# Optional 4th argument is a fallback URL.
function(fetch_tarball_with_retry name url dest)
  # Reuse a cached tarball only if it passes MIN_SIZE; otherwise treat it as
  # truncated/partial (e.g. interrupted run), remove it, and re-download.
  if(EXISTS "${dest}")
    file(SIZE "${dest}" _existing_size)
    if(NOT _existing_size LESS 102400)
      return()
    endif()
    file(REMOVE "${dest}")
  endif()
  set(_fallback_arg "")
  if(ARGC GREATER 3)
    set(_fallback_arg -DURL_FALLBACK=${ARGV3})
  endif()
  execute_process(
    COMMAND ${CMAKE_COMMAND}
      -DURL=${url}
      ${_fallback_arg}
      -DDEST=${dest}
      -DMIN_SIZE=102400
      -P ${HELIO_CMAKE_DIR}/download_retry.cmake
    RESULT_VARIABLE _rc)
  if(NOT _rc EQUAL 0)
    file(REMOVE "${dest}")
    message(FATAL_ERROR "fetch_tarball_with_retry: failed to download ${name} from ${url}")
  endif()
endfunction()

if(NOT HELIO_SHARED_DEPS OR HELIO_DEPS_BOOTSTRAP)
set(GTEST_VERSION 1.17.0)
set(GTEST_RELEASE_URL "https://github.com/google/googletest/releases/download/v${GTEST_VERSION}/googletest-${GTEST_VERSION}.tar.gz")
set(GTEST_ARCHIVE_URL "https://github.com/google/googletest/archive/v${GTEST_VERSION}.tar.gz")
set(GTEST_TARBALL "${CMAKE_BINARY_DIR}/googletest-${GTEST_VERSION}.tar.gz")

# Fetch googletest with retry policy (with archive URL fallback).
fetch_tarball_with_retry(googletest "${GTEST_RELEASE_URL}" "${GTEST_TARBALL}" "${GTEST_ARCHIVE_URL}")
FetchContent_Declare(
  gtest
  URL "${GTEST_TARBALL}"
)

FetchContent_GetProperties(gtest)
if (NOT gtest_POPULATED)
    FetchContent_Populate(gtest)
    add_subdirectory(${gtest_SOURCE_DIR} ${gtest_BINARY_DIR})
endif ()

# Fetch benchmark with retry policy
set(BENCHMARK_URL https://github.com/google/benchmark/archive/v1.9.5.tar.gz)
set(BENCHMARK_TARBALL "${CMAKE_BINARY_DIR}/benchmark-1.9.5.tar.gz")
fetch_tarball_with_retry(benchmark "${BENCHMARK_URL}" "${BENCHMARK_TARBALL}")

FetchContent_Declare(
  benchmark
  URL "${BENCHMARK_TARBALL}"
)

FetchContent_GetProperties(benchmark)
if (NOT benchmark_POPULATED)
    FetchContent_Populate(benchmark)
    set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "")
    set(BENCHMARK_ENABLE_EXCEPTIONS OFF CACHE BOOL "")
    if(HELIO_DEPS_BOOTSTRAP)
      set(BENCHMARK_ENABLE_INSTALL ON CACHE BOOL "" FORCE)
    else()
      set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "")
    endif()
    set(BENCHMARK_ENABLE_LIBPFM OFF CACHE BOOL "")
    set(BENCHMARK_INSTALL_DOCS OFF CACHE BOOL "")
    set(BENCHMARK_ENABLE_GTEST_TESTS OFF CACHE BOOL "")
    set(HAVE_STD_REGEX ON CACHE BOOL "")
    add_subdirectory(${benchmark_SOURCE_DIR} ${benchmark_BINARY_DIR})
endif ()

# Fetch abseil with retry policy
set(ABSEIL_URL https://github.com/abseil/abseil-cpp/releases/download/20260817.0/abseil-cpp-20260817.0.tar.gz)
set(ABSEIL_TARBALL "${CMAKE_BINARY_DIR}/abseil-cpp-20260817.0.tar.gz")
fetch_tarball_with_retry(abseil-cpp "${ABSEIL_URL}" "${ABSEIL_TARBALL}")

FetchContent_Declare(
  abseil_cpp
  URL "${ABSEIL_TARBALL}"
  PATCH_COMMAND patch -p1 < "${CMAKE_CURRENT_LIST_DIR}/../patches/abseil-20260817.0.patch"
  COMMAND patch -p1 < "${CMAKE_CURRENT_LIST_DIR}/../patches/abseil-gcc-undefined-sanitizer-compilation-fix.patch"
)

FetchContent_GetProperties(abseil_cpp)
if(NOT abseil_cpp_POPULATED)
  FetchContent_Populate(abseil_cpp)
  set(BUILD_TESTING OFF CACHE INTERNAL "")
  set(ABSL_PROPAGATE_CXX_STD ON CACHE INTERNAL "")

  # If we want to override a variable in a subproject, we can temporary change the var
  # and then restore it if we use it ourselves.
  set(CMAKE_CXX_FLAGS_RELEASE_OLD ${CMAKE_CXX_FLAGS_RELEASE})
  set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")
  # Treat Abseil source directory as a System Include Directory, to suppress warnings generated on strict builds when
  # abseil headers are included in our own code.
  include_directories(SYSTEM ${abseil_cpp_SOURCE_DIR})
  add_subdirectory(${abseil_cpp_SOURCE_DIR} ${abseil_cpp_BINARY_DIR})
  set(CMAKE_CXX_FLAGS_RELEASE ${CMAKE_CXX_FLAGS_RELEASE_OLD})
endif()

include("${CMAKE_CURRENT_LIST_DIR}/boost.cmake")
endif()

# Optionally include gperf
if (WITH_GPERF)
  add_definitions(-DWITH_GPERF)
  # gperftools cmake build is broken https://github.com/gperftools/gperftools/issues/1321
  # Until it's fixed, I use the old configure based build.

  if (WITH_UNWIND AND (${CMAKE_SYSTEM_PROCESSOR} STREQUAL "x86_64"))
    set(PERF_TOOLS_OPTS --enable-libunwind )
  else()
    set(PERF_TOOLS_OPTS --disable-libunwind)
  endif()

  if ("${CMAKE_SYSTEM_NAME}" STREQUAL "FreeBSD")
    set(PERF_TOOLS_MAKE "gmake")
  else()
    set(PERF_TOOLS_MAKE "make")
  endif()

  add_third_party(
    gperf
    URL https://github.com/gperftools/gperftools/archive/gperftools-2.18.1.tar.gz

    # GIT_SHALLOW TRUE
    # Remove building the unneeded programs (they fail on macos)
    PATCH_COMMAND echo sed -i "/^noinst_PROGRAMS +=/d;/binary_trees binary_trees_shared/d"
                  <SOURCE_DIR>/Makefile.am
    COMMAND autoreconf -i   # update runs every time for some reason
    # CMAKE_PASS_FLAGS "-DGPERFTOOLS_BUILD_HEAP_PROFILER=OFF -DGPERFTOOLS_BUILD_HEAP_CHECKER=OFF \
    #                  -DGPERFTOOLS_BUILD_DEBUGALLOC=OFF -DBUILD_TESTING=OFF  \
    #                  -Dgperftools_build_benchmark=OFF"
    CONFIGURE_COMMAND <SOURCE_DIR>/configure --enable-frame-pointers
                       "CXXFLAGS=${THIRD_PARTY_CXX_FLAGS}" CPPFLAGS=-I<SOURCE_DIR>
                       --disable-heap-checker --disable-debugalloc --disable-heap-profiler
                       --disable-deprecated-pprof --disable-dependency-tracking
                       --disable-shared --enable-static
                       --prefix=${THIRD_PARTY_LIB_DIR}/gperf ${PERF_TOOLS_OPTS}
                       MAKE=${PERF_TOOLS_MAKE} CXX=${CMAKE_CXX_COMPILER}
    BUILD_COMMAND echo ${PERF_TOOLS_MAKE} -j4

    # install-data required by fedora
    INSTALL_COMMAND ${PERF_TOOLS_MAKE} install-exec install-data
    LIB libprofiler.a
  )
else()
  add_library(TRDP::gperf INTERFACE IMPORTED)
endif()


add_third_party(
  xxhash
  URL https://github.com/Cyan4973/xxHash/archive/v0.8.4.tar.gz

  # A bug in xxhash 0.8.1 that searches for a file that doesn't exist
  PATCH_COMMAND touch <SOURCE_DIR>/xxhsum.1
  SOURCE_SUBDIR "build/cmake"
  # xxhash 0.8.4 moved its CMake project from cmake_unofficial/ to build/cmake/. Use a fresh
  # build dir so that existing build trees do not reuse a CMake cache bound to the old path.
  BINARY_DIR "${THIRD_PARTY_DIR}/src/xxhash_project-build-cmake"
  CMAKE_PASS_FLAGS "-DCMAKE_POSITION_INDEPENDENT_CODE=ON -DBUILD_SHARED_LIBS=OFF"
)


if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_third_party(
    uring
    URL https://github.com/axboe/liburing/archive/refs/tags/liburing-2.15.tar.gz

    CONFIGURE_COMMAND <SOURCE_DIR>/configure --prefix=${THIRD_PARTY_LIB_DIR}/uring
    BUILD_COMMAND make -C src
    BUILD_IN_SOURCE 1
  )
endif()

add_third_party(
  pugixml
  URL https://github.com/zeux/pugixml/archive/refs/tags/v1.16.tar.gz
)

add_third_party(
  rapidjson
  GIT_REPOSITORY https://github.com/Tencent/rapidjson.git
  GIT_TAG ab1842a
  CMAKE_PASS_FLAGS "-DRAPIDJSON_BUILD_TESTS=OFF -DRAPIDJSON_BUILD_EXAMPLES=OFF \
                    -DRAPIDJSON_BUILD_DOC=OFF -DCMAKE_POLICY_VERSION_MINIMUM=3.5"
  LIB "none"
)

add_third_party(
  cares
  URL https://codeload.github.com/c-ares/c-ares/tar.gz/refs/tags/v1.34.5
  CMAKE_PASS_FLAGS "-DCARES_SHARED:BOOL=OFF -DCARES_STATIC:BOOL=ON -DCARES_STATIC_PIC:BOOL=ON \
                    -DCMAKE_INSTALL_LIBDIR=lib"
)

add_third_party(
  zstd
  URL https://github.com/facebook/zstd/releases/download/v1.5.7/zstd-1.5.7.tar.zst
  SOURCE_SUBDIR "build/cmake"

  # for debug pass : "CFLAGS=-fPIC -O0 -ggdb"
  CMAKE_PASS_FLAGS "-DZSTD_BUILD_SHARED=OFF -DZSTD_BUILD_PROGRAMS=OFF -DZSTD_BUILD_TESTS=OFF"
)

add_third_party(
  expected
  GIT_REPOSITORY https://github.com/martinmoene/expected-lite.git
  GIT_TAG f17940fabae07063cabb67abf2c8d164d3146044 # Important fixes for monadic functions
  CMAKE_PASS_FLAGS "-DEXPECTED_LITE_OPT_BUILD_TESTS=0"
  LIB "none"
)

add_library(TRDP::rapidjson INTERFACE IMPORTED)
if(TARGET rapidjson_project)
  add_dependencies(TRDP::rapidjson rapidjson_project)
endif()
set_target_properties(TRDP::rapidjson PROPERTIES
                      INTERFACE_INCLUDE_DIRECTORIES "${RAPIDJSON_INCLUDE_DIR}")

if (WITH_GPERF AND WITH_UNWIND AND (${CMAKE_SYSTEM_PROCESSOR} STREQUAL "x86_64"))
  set_target_properties(TRDP::gperf PROPERTIES IMPORTED_LINK_INTERFACE_LIBRARIES unwind)
endif()

target_compile_definitions(TRDP::pugixml INTERFACE PUGIXML_NO_EXCEPTIONS=1 PUGIXML_NO_XPATH=1)

if (APPLE)
  set_target_properties(TRDP::cares PROPERTIES IMPORTED_LINK_INTERFACE_LIBRARIES resolv)
endif()

add_library(TRDP::expected INTERFACE IMPORTED)
if(TARGET expected_project)
  add_dependencies(TRDP::expected expected_project)
endif()
set_target_properties(
  TRDP::expected PROPERTIES
  INTERFACE_INCLUDE_DIRECTORIES "${CMAKE_CURRENT_LIST_DIR}/expected;${EXPECTED_INCLUDE_DIR}")
target_compile_definitions(TRDP::expected INTERFACE nsel_CONFIG_NO_NODISCARD=OFF)
