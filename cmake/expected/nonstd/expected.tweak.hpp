// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

// Picked up by expected-lite through its <nonstd/expected.tweak.hpp> hook.
#define helio_EXPECTED_TWEAK_HEADER 1

// Select the backend from what the standard library advertises, not from __cplusplus:
// - GCC 13 with -std=c++23 defines __cplusplus == 202100L (< 202300L), so expected-lite's own
//   check misses libstdc++'s <expected>.
// - Clang < 19 with libstdc++ 13, or a library without the monadic operations (P2505R5), has
//   __cplusplus >= 202300L and an <expected> header, yet no usable std::expected with
//   transform/and_then, which expected-lite's own check would select anyway.
// An explicit nsel_CONFIG_SELECT_EXPECTED wins.
#if !defined(nsel_CONFIG_SELECT_EXPECTED)
#define helio_EXPECTED_AUTO_SELECT 1
#if defined(__has_include)
#if __has_include(<version>)
#include <version>
#endif
#endif
#if defined(__cpp_lib_expected) && __cpp_lib_expected >= 202211L
#define nsel_CONFIG_SELECT_EXPECTED nsel_EXPECTED_STD
#else
#define nsel_CONFIG_SELECT_EXPECTED nsel_EXPECTED_NONSTD
#endif
#endif
