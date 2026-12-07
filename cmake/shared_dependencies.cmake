# Build the dependency graph in a stable location, then import its installed targets.
if(NOT HELIO_IS_TOP_LEVEL)
  option(HELIO_USE_SANITIZER "Use ASan and USan sanitizers" OFF)
  option(HELIO_INSTRUMENT_STACK "Enable stack usage instrumentation" OFF)
  option(HELIO_HARDENED_BUILD "Enable stack protection and fortify source" OFF)
  option(HELIO_PERFORMANCE_OPTIMIZATIONS "Enable performance optimizations" OFF)
  if(NOT DEFINED CACHE{USE_MOLD})
    find_program(MOLD_EXECUTABLE mold QUIET)
    if(MOLD_EXECUTABLE)
      set(USE_MOLD ON CACHE BOOL "whether to use mold linker")
    else()
      set(USE_MOLD OFF CACHE BOOL "whether to use mold linker")
    endif()
  endif()
endif()
if(CMAKE_CONFIGURATION_TYPES OR WITH_PGO_GENERATE OR WITH_PGO_USE
   OR CMAKE_TOOLCHAIN_FILE OR CMAKE_CROSSCOMPILING)
  message(FATAL_ERROR "HELIO_SHARED_DEPS does not support multi-config, PGO, or custom toolchains")
endif()

set(_helio_flag_vars "")
set(_helio_native_vars MARCH_OPT)
foreach(_kind C CXX EXE_LINKER SHARED_LINKER MODULE_LINKER)
  list(APPEND _helio_flag_vars CMAKE_${_kind}_FLAGS)
  if(_kind STREQUAL "C" OR _kind STREQUAL "CXX")
    list(APPEND _helio_native_vars CMAKE_${_kind}_FLAGS)
  endif()
  foreach(_config DEBUG RELEASE RELWITHDEBINFO MINSIZEREL)
    list(APPEND _helio_flag_vars CMAKE_${_kind}_FLAGS_${_config})
    if(_kind STREQUAL "C" OR _kind STREQUAL "CXX")
      list(APPEND _helio_native_vars CMAKE_${_kind}_FLAGS_${_config})
    endif()
  endforeach()
endforeach()
foreach(_native_var IN LISTS _helio_native_vars)
  if(DEFINED ${_native_var} AND "${${_native_var}}" MATCHES "(^|[ =])-march=native([ =]|$)")
    message(FATAL_ERROR "HELIO_SHARED_DEPS rejects -march=native; use an explicit CPU baseline")
  endif()
endforeach()

find_package(OpenSSL QUIET)

if(DEFINED ENV{XDG_CACHE_HOME} AND NOT "$ENV{XDG_CACHE_HOME}" STREQUAL "")
  set(_helio_cache_default "$ENV{XDG_CACHE_HOME}/helio/deps")
else()
  set(_helio_cache_default "$ENV{HOME}/.cache/helio/deps")
endif()
set(HELIO_SHARED_DEPS_DIR "${_helio_cache_default}" CACHE PATH "Shared Helio dependency cache")
get_filename_component(_helio_cache_root "${HELIO_SHARED_DEPS_DIR}" ABSOLUTE)

# Only variables that affect dependency configuration are passed to the bootstrap.
set(_helio_dep_vars
  CMAKE_BUILD_TYPE CMAKE_C_COMPILER CMAKE_CXX_COMPILER CMAKE_C_COMPILER_LAUNCHER
  CMAKE_CXX_COMPILER_LAUNCHER CMAKE_C_COMPILER_ARG1 CMAKE_CXX_COMPILER_ARG1
  CMAKE_C_COMPILER_TARGET CMAKE_CXX_COMPILER_TARGET
  CMAKE_C_COMPILER_EXTERNAL_TOOLCHAIN CMAKE_CXX_COMPILER_EXTERNAL_TOOLCHAIN
  ${_helio_flag_vars}
  CMAKE_AR CMAKE_RANLIB CMAKE_LINKER CMAKE_MAKE_PROGRAM
  CMAKE_POSITION_INDEPENDENT_CODE CMAKE_INTERPROCEDURAL_OPTIMIZATION
  CMAKE_PREFIX_PATH CMAKE_PROGRAM_PATH CMAKE_LIBRARY_PATH CMAKE_INCLUDE_PATH
  CMAKE_FRAMEWORK_PATH CMAKE_FIND_ROOT_PATH CMAKE_FIND_PACKAGE_PREFER_CONFIG
  CMAKE_SYSROOT CMAKE_SYSROOT_COMPILE CMAKE_SYSROOT_LINK CMAKE_OSX_ARCHITECTURES
  CMAKE_OSX_DEPLOYMENT_TARGET CMAKE_OSX_SYSROOT
  BUILD_SHARED_LIBS CMAKE_CXX_STANDARD HELIO_USE_SANITIZER HELIO_INSTRUMENT_STACK
  HELIO_HARDENED_BUILD HELIO_PERFORMANCE_OPTIMIZATIONS HELIO_RELEASE_FLAGS
  WITH_UNWIND WITH_GPERF WITH_GCP WITH_AWS_CLOUD MARCH_OPT
  OPENSSL_ROOT_DIR OPENSSL_CRYPTO_LIBRARY OPENSSL_SSL_LIBRARY OPENSSL_INCLUDE_DIR
  Boost_DIR Boost_ROOT Boost_NO_SYSTEM_PATHS
  PKG_CONFIG_EXECUTABLE USE_MOLD ${HELIO_SHARED_DEPS_EXTRA_VARS})
get_cmake_property(_helio_cache_vars CACHE_VARIABLES)
foreach(_var IN LISTS _helio_cache_vars)
  if(_var MATCHES "^(ABSL_|BENCHMARK_|gtest_|gmock_|WITH_SYMBOLIZE$|WITH_CUSTOM_PREFIX$|WITH_GFLAGS$|WITH_TLS$|WITH_THREADS$|WITH_PKGCONFIG$)")
    list(APPEND _helio_dep_vars "${_var}")
  endif()
endforeach()
list(REMOVE_DUPLICATES _helio_dep_vars)
list(SORT _helio_dep_vars)
set(_helio_key "helio-deps-v2;${CMAKE_VERSION};${CMAKE_GENERATOR};${CMAKE_SYSTEM_NAME};${CMAKE_SYSTEM_VERSION};${CMAKE_SYSTEM_PROCESSOR};${CMAKE_C_COMPILER_VERSION};${CMAKE_CXX_COMPILER_VERSION};${OPENSSL_VERSION};${Boost_VERSION}")
set(_helio_args "")
list(APPEND _helio_args "-DHELIO_BOOTSTRAP_CXX_STANDARD=${CMAKE_CXX_STANDARD}")
foreach(_var IN LISTS _helio_dep_vars)
  if(DEFINED ${_var})
    string(APPEND _helio_key "\n${_var}=${${_var}}")
    string(REPLACE ";" "\\;" _value "${${_var}}")
    list(APPEND _helio_args "-D${_var}=${_value}")
  endif()
endforeach()
foreach(_var CFLAGS CXXFLAGS CPPFLAGS LDFLAGS CPATH C_INCLUDE_PATH CPLUS_INCLUDE_PATH
    LIBRARY_PATH LD_LIBRARY_PATH DYLD_LIBRARY_PATH PKG_CONFIG_PATH PKG_CONFIG_LIBDIR
    PKG_CONFIG_SYSROOT_DIR CMAKE_PREFIX_PATH SDKROOT PATH)
  string(APPEND _helio_key "\nENV:${_var}=$ENV{${_var}}")
endforeach()
foreach(_compiler "${CMAKE_C_COMPILER}" "${CMAKE_CXX_COMPILER}")
  if(EXISTS "${_compiler}")
    file(SHA256 "${_compiler}" _compiler_hash)
    string(APPEND _helio_key "\ncompiler=${_compiler_hash}")
  endif()
endforeach()

get_filename_component(_helio_source "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
file(GLOB_RECURSE _helio_key_files RELATIVE "${_helio_source}" CONFIGURE_DEPENDS
     "${_helio_source}/cmake/*.cmake" "${_helio_source}/patches/*.patch")
list(APPEND _helio_key_files CMakeLists.txt)
list(SORT _helio_key_files)
foreach(_file IN LISTS _helio_key_files)
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_helio_source}/${_file}")
  file(SHA256 "${_helio_source}/${_file}" _file_hash)
  string(APPEND _helio_key "\n${_file}=${_file_hash}")
endforeach()
if(HELIO_SHARED_DEPS_EXTRA_FILE)
  if(NOT HELIO_SHARED_DEPS_EXTRA_ROOT OR NOT HELIO_SHARED_DEPS_EXTRA_PATHS)
    message(FATAL_ERROR "Shared consumer dependencies require EXTRA_ROOT and EXTRA_PATHS")
  endif()
  set(_extra_file_found FALSE)
  string(APPEND _helio_key "\nconsumer=${HELIO_SHARED_DEPS_EXTRA_FILE}")
  foreach(_path IN LISTS HELIO_SHARED_DEPS_EXTRA_PATHS)
    if(IS_ABSOLUTE "${_path}" OR _path MATCHES "(^|/)\\.\\.(/|$)")
      message(FATAL_ERROR "Shared consumer dependency paths must be relative to EXTRA_ROOT")
    endif()
    if(IS_DIRECTORY "${HELIO_SHARED_DEPS_EXTRA_ROOT}/${_path}")
      file(GLOB_RECURSE _extra_files RELATIVE "${HELIO_SHARED_DEPS_EXTRA_ROOT}"
           CONFIGURE_DEPENDS "${HELIO_SHARED_DEPS_EXTRA_ROOT}/${_path}/*")
    else()
      set(_extra_files "${_path}")
    endif()
    list(SORT _extra_files)
    foreach(_file IN LISTS _extra_files)
      if(_file STREQUAL HELIO_SHARED_DEPS_EXTRA_FILE)
        set(_extra_file_found TRUE)
      endif()
      set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
                   "${HELIO_SHARED_DEPS_EXTRA_ROOT}/${_file}")
      file(SHA256 "${HELIO_SHARED_DEPS_EXTRA_ROOT}/${_file}" _file_hash)
      string(APPEND _helio_key "\nconsumer:${_file}=${_file_hash}")
    endforeach()
  endforeach()
  if(NOT _extra_file_found)
    message(FATAL_ERROR "EXTRA_PATHS must include the shared consumer dependency file")
  endif()
endif()
string(SHA256 _helio_hash "${_helio_key}")
set(_helio_entry "${_helio_cache_root}/${_helio_hash}")
set(_helio_prefix "${_helio_entry}/install")
set(_helio_build "${_helio_entry}/build")

file(MAKE_DIRECTORY "${_helio_cache_root}")
file(LOCK "${_helio_cache_root}/${_helio_hash}.lock" GUARD PROCESS TIMEOUT 3600
     RESULT_VARIABLE _helio_lock_result)
if(NOT _helio_lock_result STREQUAL "0")
  message(FATAL_ERROR "Could not lock Helio dependency cache: ${_helio_lock_result}")
endif()

if(NOT EXISTS "${_helio_entry}/complete")
  if(DEFINED ENV{CMAKE_BUILD_PARALLEL_LEVEL} AND NOT "$ENV{CMAKE_BUILD_PARALLEL_LEVEL}" STREQUAL "")
    set(_helio_jobs "$ENV{CMAKE_BUILD_PARALLEL_LEVEL}")
  else()
    include(ProcessorCount)
    ProcessorCount(_helio_jobs)
    if(_helio_jobs LESS 1)
      set(_helio_jobs 4)
    elseif(_helio_jobs GREATER 8)
      set(_helio_jobs 8)
    endif()
  endif()
  message(STATUS "Building shared Helio dependencies in ${_helio_entry} (parallel jobs: ${_helio_jobs})")
  file(MAKE_DIRECTORY "${_helio_entry}/source")
  file(COPY "${_helio_source}/CMakeLists.txt" "${_helio_source}/cmake"
       "${_helio_source}/patches" DESTINATION "${_helio_entry}/source")
  if(HELIO_SHARED_DEPS_EXTRA_FILE)
    foreach(_path IN LISTS HELIO_SHARED_DEPS_EXTRA_PATHS)
      get_filename_component(_parent "${_path}" DIRECTORY)
      file(MAKE_DIRECTORY "${_helio_entry}/consumer/${_parent}")
      file(COPY "${HELIO_SHARED_DEPS_EXTRA_ROOT}/${_path}"
           DESTINATION "${_helio_entry}/consumer/${_parent}")
    endforeach()
    list(APPEND _helio_args
         "-DHELIO_BOOTSTRAP_EXTRA_FILE=${_helio_entry}/consumer/${HELIO_SHARED_DEPS_EXTRA_FILE}")
  endif()
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -S "${_helio_entry}/source" -B "${_helio_build}"
      -G "${CMAKE_GENERATOR}" "-DCMAKE_INSTALL_PREFIX=${_helio_prefix}"
      -DHELIO_DEPS_BOOTSTRAP=ON -DHELIO_SHARED_DEPS=OFF ${_helio_args}
    RESULT_VARIABLE _result)
  if(NOT _result STREQUAL "0")
    message(FATAL_ERROR "Shared dependency configuration failed: ${_result}")
  endif()
  execute_process(COMMAND "${CMAKE_COMMAND}" --build "${_helio_build}" --parallel "${_helio_jobs}"
                  RESULT_VARIABLE _result)
  if(NOT _result STREQUAL "0")
    message(FATAL_ERROR "Shared dependency build failed: ${_result}")
  endif()
  execute_process(COMMAND "${CMAKE_COMMAND}" --install "${_helio_build}"
                  OUTPUT_VARIABLE _install_output
                  RESULT_VARIABLE _result)
  if(NOT _result STREQUAL "0")
    message(FATAL_ERROR "Shared dependency installation failed: ${_result}\n${_install_output}")
  endif()
  file(WRITE "${_helio_entry}/complete.tmp" "${_helio_hash}\n")
  file(RENAME "${_helio_entry}/complete.tmp" "${_helio_entry}/complete")
endif()
message(STATUS "Using shared Helio dependencies: ${_helio_entry}")

foreach(_package absl GTest benchmark)
  unset(${_package}_DIR CACHE)
  unset(${_package}_DIR)
endforeach()
find_package(absl CONFIG REQUIRED PATHS "${_helio_prefix}" NO_DEFAULT_PATH)
find_package(GTest CONFIG REQUIRED PATHS "${_helio_prefix}" NO_DEFAULT_PATH)
find_package(benchmark CONFIG REQUIRED PATHS "${_helio_prefix}" NO_DEFAULT_PATH)
add_library(gmock INTERFACE)
target_link_libraries(gmock INTERFACE GTest::gmock)
add_library(benchmark INTERFACE)
target_link_libraries(benchmark INTERFACE benchmark::benchmark)
