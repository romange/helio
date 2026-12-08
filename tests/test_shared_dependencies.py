import fcntl
import shutil
import subprocess
import time
from pathlib import Path

import pytest


@pytest.mark.skipif(
    not shutil.which("cmake") or not shutil.which("ninja"), reason="cmake and ninja are required"
)
def test_consumer_dependencies_are_shared_and_invalidated(tmp_path):
    helio = tmp_path / "helio"
    (helio / "cmake").mkdir(parents=True)
    (helio / "patches").mkdir()
    source = Path(__file__).resolve().parents[1]
    shared = (source / "cmake/shared_dependencies.cmake").read_text()
    shared = shared.replace(
        'file(LOCK "${_helio_cache_root}/${_helio_hash}.lock"',
        'file(WRITE "${_helio_cache_root}/lock-ready" "ready")\n'
        'file(LOCK "${_helio_cache_root}/${_helio_hash}.lock"',
    )
    (helio / "cmake/shared_dependencies.cmake").write_text(shared)
    (helio / "CMakeLists.txt").write_text(
        """
cmake_minimum_required(VERSION 3.16)
project(bootstrap C CXX)
include("${HELIO_BOOTSTRAP_EXTRA_FILE}")
file(WRITE "${CMAKE_INSTALL_PREFIX}/bootstrap-args"
     "${HELIO_BOOTSTRAP_CXX_STANDARD}|${CMAKE_CXX_FLAGS_COVERAGE}|${MOLD_PATH}")
foreach(package absl GTest benchmark)
  if(package STREQUAL "GTest")
    set(target GTest::gmock)
  elseif(package STREQUAL "benchmark")
    set(target benchmark::benchmark)
  else()
    set(target absl::base)
  endif()
  file(WRITE "${CMAKE_BINARY_DIR}/${package}Config.cmake"
       "add_library(${target} INTERFACE IMPORTED)\\n")
  install(FILES "${CMAKE_BINARY_DIR}/${package}Config.cmake"
          DESTINATION "lib/cmake/${package}")
endforeach()
"""
    )
    consumer = tmp_path / "consumer"
    (consumer / "deps").mkdir(parents=True)
    (consumer / "deps/extra.cmake").write_text(
        'file(WRITE "${CMAKE_INSTALL_PREFIX}/consumer-marker" "${TEST_VARIANT}")\n'
    )
    patch = consumer / "deps/extra.patch"
    patch.write_text("first\n")
    (consumer / "CMakeLists.txt").write_text(
        f"""
cmake_minimum_required(VERSION 3.16)
project(consumer C CXX)
if(TEST_STANDARD)
  set(CMAKE_CXX_STANDARD "${{TEST_STANDARD}}")
endif()
set(HELIO_SHARED_DEPS_EXTRA_ROOT "${{CMAKE_SOURCE_DIR}}")
if(NOT DEFINED HELIO_SHARED_DEPS_EXTRA_FILE)
  set(HELIO_SHARED_DEPS_EXTRA_FILE "deps/extra.cmake")
endif()
if(NOT DEFINED HELIO_SHARED_DEPS_EXTRA_PATHS)
  set(HELIO_SHARED_DEPS_EXTRA_PATHS "deps")
endif()
set(HELIO_SHARED_DEPS_EXTRA_VARS TEST_VARIANT)
include("{helio}/cmake/shared_dependencies.cmake")
file(WRITE "${{CMAKE_BINARY_DIR}}/entry" "${{_helio_entry}}")
"""
    )

    def command(build_name, variant, source_dir=consumer, extra_args=(), cache="cache"):
        build = tmp_path / build_name
        return (
            build,
            [
                "cmake",
                "-S",
                str(source_dir),
                "-B",
                str(build),
                "-G",
                "Ninja",
                f"-DHELIO_SHARED_DEPS_DIR={tmp_path / cache}",
                f"-DTEST_VARIANT={variant}",
                *extra_args,
            ],
        )

    def configure(build_name, variant, source_dir=consumer, extra_args=()):
        build, args = command(build_name, variant, source_dir, extra_args)
        result = subprocess.run(args, capture_output=True, text=True)
        assert result.returncode == 0, result.stdout + result.stderr
        return Path((build / "entry").read_text())

    first = configure("first", "one")
    assert (first / "install/consumer-marker").read_text() == "one"
    assert (first / "install/bootstrap-args").read_text() == "||"
    assert configure("first", "one") == first
    assert configure("second", "one") == first
    other_consumer = tmp_path / "other-consumer"
    shutil.copytree(consumer, other_consumer)
    assert configure("other-worktree", "one", other_consumer) == first
    assert (
        configure(
            "relative-path", "one", extra_args=["-DHELIO_SHARED_DEPS_EXTRA_FILE=./deps/extra.cmake"]
        )
        == first
    )
    root = configure("root", "one", extra_args=["-DHELIO_SHARED_DEPS_EXTRA_PATHS=."])
    assert (root / "consumer/deps/extra.cmake").is_file()
    assert (root / "consumer/CMakeLists.txt").is_file()
    assert configure("root-again", "one", extra_args=["-DHELIO_SHARED_DEPS_EXTRA_PATHS=./"]) == root
    custom = configure(
        "custom",
        "one",
        extra_args=[
            "-DTEST_STANDARD=20",
            "-DCMAKE_BUILD_TYPE=Coverage",
            "-DCMAKE_CXX_FLAGS_COVERAGE=-DCOVERAGE",
            "-DMOLD_PATH=/custom/mold",
        ],
    )
    assert (custom / "install/bootstrap-args").read_text() == "20|-DCOVERAGE|/custom/mold"
    assert (
        configure(
            "custom-flags",
            "one",
            extra_args=[
                "-DTEST_STANDARD=20",
                "-DCMAKE_BUILD_TYPE=Coverage",
                "-DCMAKE_CXX_FLAGS_COVERAGE=-DOTHER",
                "-DMOLD_PATH=/custom/mold",
            ],
        )
        != custom
    )
    assert (
        configure(
            "custom-mold",
            "one",
            extra_args=[
                "-DTEST_STANDARD=20",
                "-DCMAKE_BUILD_TYPE=Coverage",
                "-DCMAKE_CXX_FLAGS_COVERAGE=-DCOVERAGE",
                "-DMOLD_PATH=/other/mold",
            ],
        )
        != custom
    )
    for path in ("../deps/extra.cmake", "/deps/extra.cmake"):
        _, args = command("invalid-path", "one", extra_args=[f"-DHELIO_SHARED_DEPS_EXTRA_FILE={path}"])
        result = subprocess.run(args, capture_output=True, text=True)
        assert result.returncode != 0
        assert "must be relative" in result.stdout + result.stderr
    _, args = command(
        "native", "one", extra_args=["-DCMAKE_BUILD_TYPE=Coverage", "-DCMAKE_C_FLAGS_COVERAGE=-march=native"]
    )
    result = subprocess.run(args, capture_output=True, text=True)
    assert result.returncode != 0
    assert "rejects -march=native" in result.stdout + result.stderr
    second = configure("third", "two")
    assert second != first
    assert (second / "install/consumer-marker").read_text() == "two"
    patch.write_text("second\n")
    assert configure("fourth", "two") != second

    race_cache = tmp_path / "race-cache"
    race_cache.mkdir()
    with (race_cache / f"{first.name}.lock").open("w") as lock:
        fcntl.lockf(lock, fcntl.LOCK_EX)
        _, args = command("race", "one", source_dir=other_consumer, cache="race-cache")
        process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            deadline = time.monotonic() + 30
            while not (race_cache / "lock-ready").exists() and time.monotonic() < deadline:
                assert process.poll() is None
                time.sleep(0.05)
            assert (race_cache / "lock-ready").exists()
            (other_consumer / "deps/added.patch").write_text("new\n")
        finally:
            fcntl.lockf(lock, fcntl.LOCK_UN)
        stdout, stderr = process.communicate(timeout=30)
    assert process.returncode != 0
    assert "files changed while copying" in stdout + stderr
    assert not (race_cache / first.name / "complete").exists()
