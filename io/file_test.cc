// Copyright 2021, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//

#include "io/file.h"

#include <absl/strings/numbers.h>
#include <gmock/gmock.h>
#include <zstd.h>

#include "base/gtest.h"
#include "base/logging.h"
#include "io/file_util.h"
#include "io/line_reader.h"
#include "io/zstd_sinksource.h"

namespace io {

using namespace std;
using testing::EndsWith;
using testing::SizeIs;
class FileTest : public ::testing::Test {
 protected:
};

TEST_F(FileTest, Util) {
  string path1 = base::GetTestTempPath("foo1.txt");
  WriteStringToFileOrDie("foo", path1);
  string path2 = base::GetTestTempPath("foo2.txt");
  WriteStringToFileOrDie("foo", path2);

  string glob = base::GetTestTempPath("foo?.txt");
  Result<StatShortVec> res = StatFiles(glob);
  ASSERT_TRUE(res);
  ASSERT_THAT(res.value(), SizeIs(2));
  EXPECT_THAT(res.value()[0].name, EndsWith("/foo1.txt"));
  EXPECT_THAT(res.value()[1].name, EndsWith("/foo2.txt"));

  auto res2 = ReadFileToString(path2);
  ASSERT_TRUE(res2);
  EXPECT_EQ(res2.value(), "foo");
}

TEST_F(FileTest, ReadPastEndReturnsEof) {
  string path = base::GetTestTempPath("read-past-end.txt");
  WriteStringToFileOrDie("foo", path);

  auto res = OpenRead(path, ReadonlyFile::Options{});
  ASSERT_TRUE(res);
  unique_ptr<ReadonlyFile> file(*res);

  char buf;
  auto read_res = file->Read(4, ReadonlyFile::MutableBytes{reinterpret_cast<uint8_t*>(&buf), 1});
  ASSERT_TRUE(read_res);
  EXPECT_EQ(*read_res, 0);
}

#ifdef __linux__
TEST_F(FileTest, ReadProcFileAtNonzeroOffset) {
  auto res = OpenRead("/proc/self/status", ReadonlyFile::Options{});
  ASSERT_TRUE(res);
  unique_ptr<ReadonlyFile> file(*res);
  ASSERT_EQ(file->Size(), 0);

  char buf;
  auto read_res = file->Read(1, ReadonlyFile::MutableBytes{reinterpret_cast<uint8_t*>(&buf), 1});
  ASSERT_TRUE(read_res);
  EXPECT_EQ(*read_res, 1);
}
#endif

TEST_F(FileTest, LineReader) {
  string path = base::ProgramRunfile("testdata/ids.txt.zst");
  Result<Source*> src = OpenUncompressed(path);
  ASSERT_TRUE(src);

  LineReader lr(*src, TAKE_OWNERSHIP);
  string_view line;
  uint64_t val;
  while (lr.Next(&line)) {
    ASSERT_TRUE(absl::SimpleHexAtoi(line, &val)) << lr.line_num();
  }
  EXPECT_EQ(48, lr.line_num());
}

TEST_F(FileTest, ZstdLineReaderAcrossShortReads) {
  unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> compressor(ZSTD_createCCtx(), &ZSTD_freeCCtx);
  ASSERT_TRUE(compressor);
  char compressed[256];
  ZSTD_outBuffer output{compressed, sizeof(compressed), 0};
  ZSTD_inBuffer first{"hello\r", 6, 0};
  ASSERT_EQ(ZSTD_compressStream2(compressor.get(), &output, &first, ZSTD_e_flush), 0u);
  const size_t split = output.pos;
  ZSTD_inBuffer last{"\nlast", 5, 0};
  ASSERT_EQ(ZSTD_compressStream2(compressor.get(), &output, &last, ZSTD_e_end), 0u);

  string_view frame(compressed, output.pos);
  BytesSource tail(frame.substr(split));
  ZStdSource source(new PrefixSource(Buffer(frame.substr(0, split)), &tail));
  LineReader reader(&source, DO_NOT_TAKE_OWNERSHIP);

  string_view line;
  ASSERT_TRUE(reader.Next(&line));
  EXPECT_EQ(line, "hello");
  ASSERT_TRUE(reader.Next(&line));
  EXPECT_EQ(line, "last");
  EXPECT_FALSE(reader.Next(&line));
  EXPECT_FALSE(reader.status());
}

TEST_F(FileTest, Direct) {
  string path = base::GetTestTempPath("write.bin");
  WriteFile::Options opts;
  opts.direct = true;
  auto res = OpenWrite(path, opts);
  ASSERT_TRUE(res);
  unique_ptr<WriteFile> file(*res);
  char* src = nullptr;
  constexpr unsigned kLen = 4096;
  CHECK_EQ(0, posix_memalign((void**)&src, 4096, kLen));
  memset(src, 'a', 4096);
  auto ec = file->Write(string_view(src, kLen));
  free(src);
  ASSERT_FALSE(ec) << ec;

  ec = file->Close();
  ASSERT_FALSE(ec);
}

}  // namespace io
