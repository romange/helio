// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "base/rate_limiter.h"

#include <algorithm>
#include <mutex>
#include <utility>

#include "base/logging.h"

namespace base {
namespace {

constexpr unsigned __int128 kPerSecond = 1'000'000'000;

}  // namespace

RateLimiter::RateLimiter()
    : RateLimiter([] {
        return std::chrono::duration_cast<Nanos>(
            std::chrono::steady_clock::now().time_since_epoch());
      }) {
}

RateLimiter::RateLimiter(Clock clock) : clock_(std::move(clock)) {
}

unsigned __int128 RateLimiter::CreditLimit() const {
  return reserved_ * kPerSecond + (rate_ / 10) * kPerSecond;
}

void RateLimiter::Settle(Nanos now) {
  if (now > last_) {
    const auto elapsed = static_cast<unsigned __int128>((now - last_).count());
    paid_ = std::min(CreditLimit(), paid_ + elapsed * rate_);
    last_ = now;
  }
}

void RateLimiter::SetRate(uint64_t units_per_second) {
  std::lock_guard lk(lock_);
  Settle(clock_());
  const bool was_unlimited = rate_ == 0;
  rate_ = units_per_second;
  if (was_unlimited || !rate_) {
    paid_ = CreditLimit();
  } else {
    paid_ = std::min(paid_, CreditLimit());
  }
}

uint64_t RateLimiter::Reserve(uint64_t units) {
  std::lock_guard lk(lock_);
  if (!rate_) {
    return 0;
  }
  Settle(clock_());
  CHECK_LE(units, UINT64_MAX - reserved_);
  reserved_ += units;
  return reserved_;
}

RateLimiter::Nanos RateLimiter::Remaining(uint64_t ticket) {
  std::lock_guard lk(lock_);
  if (!rate_ || !ticket) {
    return Nanos::zero();
  }
  Settle(clock_());
  const auto end = ticket * kPerSecond;
  if (end <= paid_) {
    return Nanos::zero();
  }
  const auto ns = (end - paid_ + rate_ - 1) / rate_;
  constexpr auto kMaxDelay = static_cast<uint64_t>(Nanos::max().count());
  return ns > kMaxDelay ? Nanos::max() : Nanos{static_cast<int64_t>(ns)};
}

}  // namespace base
