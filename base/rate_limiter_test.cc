// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "base/rate_limiter.h"

#include <algorithm>
#include <array>
#include <thread>

#include "base/gtest.h"

namespace base {
namespace {

using namespace std::chrono_literals;

class RateLimiterTest : public testing::Test {
 protected:
  RateLimiter::Nanos now{0};
  RateLimiter limiter{[this] { return now; }};
};

TEST_F(RateLimiterTest, ReservationsShareOneBurstAndKeepTheirOrder) {
  limiter.SetRate(1000);
  const auto first = limiter.Reserve(100);
  const auto second = limiter.Reserve(200);
  const auto third = limiter.Reserve(300);
  EXPECT_EQ(limiter.Remaining(first), 0ns);
  EXPECT_EQ(limiter.Remaining(second), 200ms);
  EXPECT_EQ(limiter.Remaining(third), 500ms);
  now += 250ms;
  EXPECT_EQ(limiter.Remaining(second), 0ns);
  EXPECT_EQ(limiter.Remaining(third), 250ms);
  now += 1h;
  EXPECT_EQ(limiter.Remaining(limiter.Reserve(101)), 1ms);
}

TEST_F(RateLimiterTest, RateChangesSettleAtThePreviousRate) {
  limiter.SetRate(1000);
  const auto ticket = limiter.Reserve(1100);
  now += 500ms;
  limiter.SetRate(100);
  now += 1s;
  limiter.SetRate(2000);
  EXPECT_EQ(limiter.Remaining(ticket), 200ms);

  now += 1s;
  limiter.SetRate(100);
  EXPECT_EQ(limiter.Remaining(limiter.Reserve(11)), 10ms);
}

TEST_F(RateLimiterTest, UnlimitedClearsOutstandingTickets) {
  EXPECT_EQ(limiter.Reserve(1000), 0u);
  limiter.SetRate(100);
  const auto ticket = limiter.Reserve(1000);
  limiter.SetRate(0);
  EXPECT_EQ(limiter.Remaining(ticket), 0ns);
  limiter.SetRate(10);
  EXPECT_EQ(limiter.Remaining(ticket), 0ns);
  EXPECT_EQ(limiter.Remaining(limiter.Reserve(2)), 100ms);
}

TEST_F(RateLimiterTest, FrequentPollsPreserveFractionalProgress) {
  limiter.SetRate(3);
  const auto ticket = limiter.Reserve(1);
  EXPECT_EQ(limiter.Remaining(ticket), 333333334ns);
  for (int i = 0; i < 3; ++i) {
    now += 100ms;
    EXPECT_EQ(limiter.Remaining(ticket), 333333334ns - now);
  }
  now = 333333334ns;
  EXPECT_EQ(limiter.Remaining(ticket), 0ns);
}

TEST_F(RateLimiterTest, LargeReservationsAndRatesDoNotWrap) {
  limiter.SetRate(1);
  const auto ticket = limiter.Reserve(UINT64_MAX);
  EXPECT_EQ(limiter.Remaining(ticket), RateLimiter::Nanos::max());
  limiter.SetRate(UINT64_MAX);
  EXPECT_EQ(limiter.Remaining(ticket), 1s);
  now += 2s;
  EXPECT_EQ(limiter.Remaining(ticket), 0ns);
}

TEST_F(RateLimiterTest, ConcurrentReservationsShareTheQueue) {
  limiter.SetRate(10);
  std::array<RateLimiter::Nanos, 4> delays;
  std::array<std::thread, 4> threads;
  for (size_t i = 0; i < threads.size(); ++i) {
    threads[i] = std::thread([&, i] { delays[i] = limiter.Remaining(limiter.Reserve(1)); });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::sort(delays.begin(), delays.end());
  for (size_t i = 0; i < delays.size(); ++i) {
    EXPECT_EQ(delays[i], i * 100ms);
  }
}

}  // namespace
}  // namespace base
