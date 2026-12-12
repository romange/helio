// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "util/cloud/aws/s3_storage.h"

#include "base/gtest.h"

namespace util {
namespace cloud::aws {

using namespace std;

TEST(S3StorageTest, CompleteMultipartUploadOk) {
  constexpr string_view kXml = R"(<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Location>https://bucket.s3.amazonaws.com/key</Location>
  <Bucket>bucket</Bucket>
  <Key>key</Key>
  <ETag>"3858f62230ac3c915f300c664312c11f-9"</ETag>
</CompleteMultipartUploadResult>)";
  EXPECT_FALSE(ValidateCompleteMultipartUpload(kXml));
}

TEST(S3StorageTest, CompleteMultipartUploadEmbeddedError) {
  // S3 sends 200 OK headers and whitespace keepalives before reporting a late failure.
  constexpr string_view kXml = R"(

<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>InternalError</Code>
  <Message>We encountered an internal error. Please try again.</Message>
  <RequestId>656c76696e6727732072657175657374</RequestId>
</Error>)";
  error_code ec = ValidateCompleteMultipartUpload(kXml);
  EXPECT_EQ(ec, make_error_code(errc::io_error));
}

TEST(S3StorageTest, CompleteMultipartUploadMalformed) {
  EXPECT_EQ(ValidateCompleteMultipartUpload(""), make_error_code(errc::bad_message));
  EXPECT_EQ(ValidateCompleteMultipartUpload("<Foo></Foo>"), make_error_code(errc::bad_message));
  EXPECT_EQ(ValidateCompleteMultipartUpload("<CompleteMultipartUploadResult"),
            make_error_code(errc::bad_message));

  // Exactly one top-level element is accepted.
  EXPECT_EQ(ValidateCompleteMultipartUpload("<CompleteMultipartUploadResult/><Foo/>"),
            make_error_code(errc::bad_message));
  EXPECT_EQ(ValidateCompleteMultipartUpload("<Error/><CompleteMultipartUploadResult/>"),
            make_error_code(errc::bad_message));

  // Content outside of the root element is rejected.
  EXPECT_EQ(ValidateCompleteMultipartUpload("<CompleteMultipartUploadResult/>garbage"),
            make_error_code(errc::bad_message));
  EXPECT_EQ(ValidateCompleteMultipartUpload("garbage<CompleteMultipartUploadResult/>"),
            make_error_code(errc::bad_message));
  EXPECT_EQ(ValidateCompleteMultipartUpload("   "), make_error_code(errc::bad_message));
  constexpr string_view kNul("<CompleteMultipartUploadResult/>\0<Error/>", 41);
  EXPECT_EQ(ValidateCompleteMultipartUpload(kNul), make_error_code(errc::bad_message));

  // Whitespace keepalives around a valid result are accepted.
  EXPECT_FALSE(ValidateCompleteMultipartUpload("\n  <CompleteMultipartUploadResult/>\n  "));
}

}  // namespace cloud::aws
}  // namespace util
