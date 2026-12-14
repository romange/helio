// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "io/buffered_reader.h"

#include <zstd.h>

#include <initializer_list>
#include <limits>
#include <string_view>

#include "base/gtest.h"
#include "io/zstd_sinksource.h"

namespace io {
namespace {

using namespace std::string_view_literals;

void AppendZstdFrame(std::string_view input, std::string* compressed) {
  const size_t offset = compressed->size();
  const size_t bound = ZSTD_compressBound(input.size());
  compressed->resize(offset + bound);
  const size_t size =
      ZSTD_compress(compressed->data() + offset, bound, input.data(), input.size(), 1);
  ASSERT_FALSE(ZSTD_isError(size)) << ZSTD_getErrorName(size);
  compressed->resize(offset + size);
}

TEST(BufferedReaderTest, ReadsConcatenatedZstdFrames) {
  std::string compressed;
  ASSERT_NO_FATAL_FAILURE(AppendZstdFrame("head\n", &compressed));
  ASSERT_NO_FATAL_FAILURE(AppendZstdFrame("", &compressed));
  ASSERT_NO_FATAL_FAILURE(AppendZstdFrame("A\0B"sv, &compressed));
  ZStdSource source(new BytesSource(compressed));
  BufferedReader reader(&source);

  auto line = reader.ReadLine();
  ASSERT_TRUE(line);
  EXPECT_EQ(*line, "head\n");
  auto field = reader.ReadExact(3);
  ASSERT_TRUE(field);
  EXPECT_EQ(View(*field), "A\0B"sv);
  auto eof = reader.ReadExact(1);
  ASSERT_FALSE(eof);
  EXPECT_EQ(eof.error(), std::errc::no_message_available);
}

TEST(BufferedReaderTest, ReturnsZstdOutputBeforeReadingUpstreamAgain) {
  struct FailingSource : Source {
    Result<size_t> ReadSome(const iovec*, uint32_t) override {
      return nonstd::make_unexpected(std::make_error_code(std::errc::connection_reset));
    }
  } failure;
  std::string compressed;
  ASSERT_NO_FATAL_FAILURE(AppendZstdFrame("abc", &compressed));
  ZStdSource source(new PrefixSource(Buffer(compressed), &failure));
  BufferedReader reader(&source);

  auto field = reader.ReadExact(3);
  ASSERT_TRUE(field);
  EXPECT_EQ(View(*field), "abc");
  auto next = reader.ReadExact(1);
  ASSERT_FALSE(next);
  EXPECT_EQ(next.error(), std::errc::connection_reset);
}

TEST(BufferedReaderTest, InterleavesLinesAndBinaryAcrossShortReads) {
  BytesSource tail("\nA\0B\nlast\n"sv);
  PrefixSource source(Buffer("head\r"), &tail);
  BufferedReader reader(&source, 4);
  EXPECT_EQ(reader.ReadLine().value(), "head\r\n");
  EXPECT_EQ(View(reader.ReadExact(3).value()), "A\0B"sv);
  EXPECT_EQ(reader.ReadLine().value(), "\n");
  EXPECT_EQ(reader.ReadLine().value(), "last\n");
}

TEST(BufferedReaderTest, PreservesReadAheadWhenGrowing) {
  BytesSource source("abcdefghijkl");
  BufferedReader reader(&source, 4);
  EXPECT_TRUE(reader.ReadExact(0).value().empty());
  EXPECT_EQ(reader.buffered(), 0u);
  EXPECT_EQ(View(reader.ReadExact(3).value()), "abc");
  EXPECT_EQ(reader.buffered(), 1u);
  EXPECT_EQ(View(reader.ReadExact(7).value()), "defghij");
  EXPECT_EQ(View(reader.ReadExact(2).value()), "kl");
}

TEST(BufferedReaderTest, PutBackPrecedesUnreadInput) {
  BytesSource source("abcdefgh");
  BufferedReader reader(&source, 8);
  auto field = reader.ReadExact(5);
  ASSERT_TRUE(field);
  reader.PutBack(field->first(3));
  EXPECT_EQ(View(reader.ReadExact(4).value()), "abcf");
  reader.PutBack(Buffer("prefix\n"));
  EXPECT_EQ(reader.ReadLine().value(), "prefix\n");
  EXPECT_EQ(View(reader.ReadExact(2).value()), "gh");
}

TEST(BufferedReaderTest, PutBackReusesAppendSpace) {
  BytesSource source("abc");
  BufferedReader reader(&source, 8);
  EXPECT_EQ(View(reader.ReadExact(1).value()), "a");
  reader.PutBack(Buffer("xyz"));
  EXPECT_EQ(View(reader.ReadExact(5).value()), "xyzbc");
}

TEST(BufferedReaderTest, LineLimitIncludesDelimiterAndLeavesInputIntact) {
  BytesSource source("abc\nxyz");
  BufferedReader reader(&source, 2);
  auto line = reader.ReadLine(3);
  ASSERT_FALSE(line);
  EXPECT_EQ(line.error(), std::errc::message_size);
  EXPECT_EQ(reader.ReadLine(4).value(), "abc\n");
  auto partial = reader.ReadLine();
  ASSERT_FALSE(partial);
  EXPECT_EQ(partial.error(), std::errc::no_message_available);
  EXPECT_EQ(View(reader.ReadExact(3).value()), "xyz");
}

TEST(BufferedReaderTest, PartialReadSurvivesEofAndSourceErrors) {
  struct FailingSource : Source {
    Result<size_t> ReadSome(const iovec* v, uint32_t) override {
      EXPECT_LE(v->iov_len, 8u);
      return nonstd::make_unexpected(std::make_error_code(std::errc::connection_reset));
    }
  } failure;
  BytesSource eof("");
  for (Source* tail : std::initializer_list<Source*>{&eof, &failure}) {
    PrefixSource source(Buffer("ab"), tail);
    BufferedReader reader(&source, 8);
    auto result = reader.ReadExact(1024 * 1024);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(),
              tail == &eof ? std::errc::no_message_available : std::errc::connection_reset);
    EXPECT_EQ(View(reader.ReadExact(2).value()), "ab");
  }
}

TEST(BufferedReaderTest, RejectsUnrepresentableLength) {
  BytesSource source("abc");
  BufferedReader reader(&source);
  auto result = reader.ReadExact(std::numeric_limits<size_t>::max());
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error(), std::errc::message_size);
  EXPECT_EQ(View(reader.ReadExact(3).value()), "abc");
}

}  // namespace
}  // namespace io
