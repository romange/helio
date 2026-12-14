// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "io/buffered_reader.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

namespace io {

using nonstd::make_unexpected;
using std::errc;
using std::make_error_code;

std::error_code BufferedReader::Fill(size_t minimum) {
  if (minimum > std::numeric_limits<ptrdiff_t>::max()) {
    return make_error_code(errc::message_size);
  }
  buf_.ConsumeInput(std::exchange(offset_, 0));
  buf_.Compact();

  // Grow only as input arrives. A large advertised length alone need not allocate a buffer.
  while (buf_.InputLen() < minimum) {
    buf_.EnsureCapacity(1);
    auto dest = buf_.AppendBuffer();

    // Some socket backends narrow the transfer length to 32 bits.
    constexpr size_t kMaxRead = std::numeric_limits<int>::max();
    auto n = source_->ReadSome(dest.first(std::min(dest.size(), kMaxRead)));
    if (!n) {
      return n.error();
    }
    if (*n == 0) {
      return make_error_code(errc::no_message_available);
    }
    buf_.CommitWrite(*n);
  }
  return {};
}

Result<Bytes> BufferedReader::ReadExact(size_t size) {
  if (size > buffered()) {
    if (auto ec = Fill(size)) {
      return make_unexpected(ec);
    }
  }
  Bytes result = buf_.InputBuffer().subspan(offset_, size);
  offset_ += size;
  return result;
}

Result<std::string> BufferedReader::ReadLine(size_t limit) {
  size_t scanned = 0;
  while (scanned < limit) {
    if (scanned == buffered()) {
      if (auto ec = Fill(scanned + 1)) {
        return make_unexpected(ec);
      }
    }
    const auto input = View(buf_.InputBuffer()).substr(offset_, limit);
    const auto* end =
        static_cast<const char*>(std::memchr(input.data() + scanned, '\n', input.size() - scanned));
    if (end) {
      const size_t length = end - input.data() + 1;
      std::string line(input.substr(0, length));
      offset_ += length;
      return line;
    }
    scanned = input.size();
  }
  return make_unexpected(make_error_code(errc::message_size));
}

void BufferedReader::PutBack(Bytes prefix) {
  if (prefix.empty()) {
    return;
  }
  if (prefix.size() <= offset_) {
    offset_ -= prefix.size();
    std::memmove(buf_.InputBuffer().data() + offset_, prefix.data(), prefix.size());
    return;
  }

  // A prefix larger than all consumed bytes cannot be a view of the last read.
  const size_t extra = prefix.size() - offset_;
  buf_.EnsureCapacity(extra);
  auto* data = buf_.InputBuffer().data();
  std::memmove(data + prefix.size(), data + offset_, buffered());
  std::memcpy(data, prefix.data(), prefix.size());
  buf_.CommitWrite(extra);
  offset_ = 0;
}

}  // namespace io
