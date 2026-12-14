// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#pragma once

#include <cassert>
#include <cstddef>
#include <memory>

namespace util {
namespace detail {

size_t ProactorLocalIndex() noexcept;

}  // namespace detail

// Owns one value-initialized T per slot. Use the proactor pool's size as the slot count.
// Construction and destruction of all slots run on the caller's thread.
template <typename T> class ProactorLocal {
 public:
  explicit ProactorLocal(size_t slot_count) : size_(slot_count), slots_(new Slot[size_]) {
  }

  ProactorLocal(const ProactorLocal&) = delete;
  ProactorLocal& operator=(const ProactorLocal&) = delete;

  // Call from a proactor in the pool these slots belong to. Reacquire the reference after any
  // possible migration.
  [[nodiscard]] T& Local() noexcept {
    return (*this)[detail::ProactorLocalIndex()];
  }

  [[nodiscard]] const T& Local() const noexcept {
    return (*this)[detail::ProactorLocalIndex()];
  }

  // Indexed access does not synchronize with the owner. Use the owning proactor, atomic
  // fields, or external synchronization when inspecting another proactor's slot.
  [[nodiscard]] T& operator[](size_t index) noexcept {
    assert(index < size());
    return slots_[index].value;
  }

  [[nodiscard]] const T& operator[](size_t index) const noexcept {
    assert(index < size());
    return slots_[index].value;
  }

  [[nodiscard]] size_t size() const noexcept {
    return size_;
  }

 private:
  struct alignas(alignof(T) > 64 ? alignof(T) : 64) Slot {
    T value{};
  };

  const size_t size_;
  std::unique_ptr<Slot[]> slots_;
};

}  // namespace util
