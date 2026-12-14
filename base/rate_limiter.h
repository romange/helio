// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>

#include "base/spinlock.h"

namespace base {

// Thread-safe rate limiter for work measured in units such as bytes or requests. Credit
// accumulates at the configured rate. An idle limiter can save up to 100 ms of credit,
// rounded down to whole units.
//
// Reserve() records a reservation behind earlier ones and returns a ticket. Remaining(ticket)
// reports how long until the credit covers all units reserved through that ticket. The caller
// handles waiting and dispatch. Recheck Remaining() after waking because a rate change can
// change the delay for outstanding reservations.
//
// A reservation can exceed the saved credit. At 1,000 units/s, an idle limiter has 100 units
// of credit. Reserving 250 units followed by 50 more at the same instant yields waits of 150 ms
// and 200 ms, respectively.
//
// RFC 3290, Appendix A.2, describes the token-bucket rate and burst model.
// https://datatracker.ietf.org/doc/html/rfc3290#appendix-A.2
// Go's rate.Limiter.ReserveN is a related API that returns a reservation delay.
// https://pkg.go.dev/golang.org/x/time/rate#Limiter.ReserveN
class RateLimiter {
 public:
  using Nanos = std::chrono::nanoseconds;
  using Clock = std::function<Nanos()>;

  RateLimiter();

  // The clock must return nonnegative, monotonic timestamps and must not block or suspend.
  explicit RateLimiter(Clock clock);

  // Initially unlimited. Zero clears the backlog. Enabling a limit starts with 100 ms of
  // credit rounded down to whole units, also the maximum burst after an idle period.
  void SetRate(uint64_t units_per_second);

  // Returns the end position of this reservation, or zero when unlimited. Total reservations
  // made while limited must fit in uint64_t over the lifetime of the limiter.
  [[nodiscard]] uint64_t Reserve(uint64_t units);

  // Returns zero when the ticket is ready. Rounds up to nanoseconds and saturates at Nanos::max().
  [[nodiscard]] Nanos Remaining(uint64_t ticket);

 private:
  void Settle(Nanos now);
  unsigned __int128 CreditLimit() const;

  Clock clock_;
  TTASSpinLock lock_;
  Nanos last_{0};
  uint64_t rate_ = 0;
  uint64_t reserved_ = 0;

  // Paid position in billionths of a unit, so polling cannot discard fractional progress.
  unsigned __int128 paid_ = 0;
};

}  // namespace base
