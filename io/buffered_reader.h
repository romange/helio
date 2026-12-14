// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#pragma once

#include <absl/base/attributes.h>

#include <cstddef>
#include <string>
#include <system_error>

#include "io/io.h"

namespace io {

// Reads binary fields and lines from the same borrowed Source. A refill can read past the
// requested field. Keep using this reader when switching parsers so those bytes are not lost.
// Reads report premature EOF as errc::no_message_available and propagate source errors.
// Failed reads leave the partial input buffered.
class BufferedReader {
 public:
  explicit BufferedReader(Source* source) : BufferedReader(source, 64 * 1024) {
  }

  // The initial buffer size must be positive. Larger reads grow the buffer as needed.
  BufferedReader(Source* source, size_t buffer_size) : source_(source), buf_(buffer_size) {
  }

  BufferedReader(const BufferedReader&) = delete;
  BufferedReader& operator=(const BufferedReader&) = delete;

  // The returned view is valid until the next read or PutBack().
  ABSL_MUST_USE_RESULT Result<Bytes> ReadExact(size_t size);

  // Returns a line including its trailing LF, so callers can distinguish LF from CRLF.
  // Reports errc::message_size if no LF occurs within `limit` bytes (64 KiB by default).
  ABSL_MUST_USE_RESULT Result<std::string> ReadLine(size_t limit);

  ABSL_MUST_USE_RESULT Result<std::string> ReadLine() {
    return ReadLine(64 * 1024);
  }

  // Copies `prefix` ahead of any unread bytes. It may refer to the last ReadExact() result.
  void PutBack(Bytes prefix);

  size_t buffered() const {
    return buf_.InputLen() - offset_;
  }

 private:
  // Reads ahead until at least `minimum` unread bytes are buffered. Keeps any bytes read if an
  // error or premature EOF interrupts the refill.
  ABSL_MUST_USE_RESULT std::error_code Fill(size_t minimum);

  Source* source_;
  IoBuf buf_;
  size_t offset_ = 0;  // Defer compaction until the next refill to keep returned views valid.
};

}  // namespace io
