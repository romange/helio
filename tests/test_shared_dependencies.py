import shutil
import subprocess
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
    shutil.copy(source / "cmake/shared_dependencies.cmake", helio / "cmake")
    (helio / "CMakeLists.txt").write_text(
        """
cmake_minimum_required(VERSION 3.16)
project(bootstrap C CXX)
include("${HELIO_BOOTSTRAP_EXTRA_FILE}")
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
set(CMAKE_CXX_STANDARD 20)
set(HELIO_SHARED_DEPS_EXTRA_ROOT "${{CMAKE_SOURCE_DIR}}")
set(HELIO_SHARED_DEPS_EXTRA_FILE "deps/extra.cmake")
set(HELIO_SHARED_DEPS_EXTRA_PATHS "deps")
set(HELIO_SHARED_DEPS_EXTRA_VARS TEST_VARIANT)
include("{helio}/cmake/shared_dependencies.cmake")
file(WRITE "${{CMAKE_BINARY_DIR}}/entry" "${{_helio_entry}}")
"""
    )

    def configure(build_name, variant, source_dir=consumer):
        build = tmp_path / build_name
        result = subprocess.run(
            [
                "cmake",
                "-S",
                str(source_dir),
                "-B",
                str(build),
                "-G",
                "Ninja",
                f"-DHELIO_SHARED_DEPS_DIR={tmp_path / 'cache'}",
                f"-DTEST_VARIANT={variant}",
            ],
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return Path((build / "entry").read_text())

    first = configure("first", "one")
    assert (first / "install/consumer-marker").read_text() == "one"
    assert configure("first", "one") == first
    assert configure("second", "one") == first
    other_consumer = tmp_path / "other-consumer"
    shutil.copytree(consumer, other_consumer)
    assert configure("other-worktree", "one", other_consumer) == first
    second = configure("third", "two")
    assert second != first
    assert (second / "install/consumer-marker").read_text() == "two"
    patch.write_text("second\n")
    assert configure("fourth", "two") != second
