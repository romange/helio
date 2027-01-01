// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#pragma once

#include <absl/base/call_once.h>

#include <atomic>
#include <utility>
#include <vector>

#include "base/spinlock.h"
#include "util/cloud/utils.h"

typedef struct ssl_ctx_st SSL_CTX;

namespace util {
namespace cloud::aws {

struct AwsCredentials {
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;  // empty for static credentials
  time_t expiry = 0;          // 0 = no expiry; refreshed 30s early

  bool empty() const {
    return access_key_id.empty() || secret_access_key.empty();
  }

  bool IsExpiring() const {
    return expiry > 0 && time(nullptr) + 30 >= expiry;
  }
};

// Returns the DNS suffix for the AWS partition `region` belongs to:
// "amazonaws.com.cn" for China (cn-*) regions, "amazonaws.com" otherwise
// (standard, GovCloud and ISO partitions all use amazonaws.com).
std::string_view PartitionDnsSuffix(std::string_view region);

// Returns the STS endpoint host for `region`. China (cn-*) has no global STS
// endpoint, so it uses the regional "sts.{region}.amazonaws.com.cn"; every other
// partition uses the global "sts.amazonaws.com".
std::string StsEndpoint(std::string_view region);

// Builds the request headers for the ECS/EKS Pod Identity container-credentials
// endpoint. Empty when `auth_token` is empty; otherwise a single "Authorization"
// header whose value is the raw token, with no "Bearer " scheme prefix (unlike
// normal OAuth bearer auth) — see https://github.com/romange/helio/issues/627.
std::vector<std::pair<std::string, std::string>> ContainerCredsHeaders(std::string_view auth_token);

// Implements CredentialsProvider for AWS.
//
// Credential chain:
//   1. Environment vars:  AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN
//   2. Profile file:      ~/.aws/credentials  (AWS_SHARED_CREDENTIALS_FILE / AWS_PROFILE)
//   3. Web identity IRSA: AWS_ROLE_ARN + AWS_WEB_IDENTITY_TOKEN_FILE -> STS
//   4. Container creds:   AWS_CONTAINER_CREDENTIALS_RELATIVE_URI or _FULL_URI
//   5. EC2 IMDSv2:        http://169.254.169.254/
//
// Init() uses the first provider that succeeds. Container creds that are configured but rejected
// (unreadable token file, or a token that must not be sent over plain HTTP) fall through to IMDS
// like any other failure, so on EC2/EKS Init() may succeed with the node's instance role. Set
// AWS_EC2_METADATA_DISABLED=true to prevent that.
//
// Sign() computes AWS Signature Version 4 on every call.
// RefreshToken() re-fetches from whichever source originally succeeded.
// Thread-safe: SpinLock guards credential and refresh-source state.
class AwsCredsProvider : public CredentialsProvider {
  AwsCredsProvider(const AwsCredsProvider&) = delete;
  AwsCredsProvider& operator=(const AwsCredsProvider&) = delete;

 public:
  // `region` empty -> defaults to AWS_REGION / AWS_DEFAULT_REGION / "us-east-1".
  // `endpoint_override` empty -> falls back to AWS_S3_ENDPOINT, then
  //   "s3.{region}.{partition-suffix}" (amazonaws.com.cn for China cn-* regions,
  //   amazonaws.com otherwise). Accepts a bare "host[:port]" or a full URL
  //   (e.g. "https://s3.dualstack.us-west-2.amazonaws.com"); scheme and path
  //   are stripped.
  explicit AwsCredsProvider(std::string region = {}, std::string endpoint_override = {});
  ~AwsCredsProvider();

  unsigned connect_ms() const {
    return connect_ms_;
  }

  std::error_code Init(unsigned connect_ms) final;

  // Returns the resolved S3 endpoint host[:port]. Precedence: ctor override >
  // AWS_S3_ENDPOINT env var > "s3.{region}.{partition-suffix}" (amazonaws.com.cn
  // for China cn-* regions, amazonaws.com otherwise).
  std::string ServiceEndpoint() const final;

  // Computes AWS SigV4 and sets x-amz-date, x-amz-security-token, Authorization headers.
  void Sign(detail::HttpRequestBase* req) const final;

  io::Result<bool> RefreshIfExpiring() final;

  bool ShouldRefreshToken(
      const boost::beast::http::response<boost::beast::http::string_body>& response) const final;

  std::error_code RefreshToken() final;

  const std::string& region() const {
    return region_;
  }

 private:
  SSL_CTX* GetSslCtx();  // creates ssl_ctx_ once; null if creation failed

  std::error_code TryEnvironment();
  std::error_code TryProfileFile();
  std::error_code TryWebIdentity();
  std::error_code TryContainerCreds();
  std::error_code TryIMDS();
  std::error_code RefreshTokenImpl();

  std::string region_;
  std::string endpoint_override_;
  unsigned connect_ms_ = 2000;

  enum class CredSource { kNone, kEnv, kProfile, kWebIdentity, kContainer, kIMDS };
  CredSource source_ = CredSource::kNone;

  absl::once_flag ssl_ctx_once_;
  SSL_CTX* ssl_ctx_ = nullptr;
  mutable base::SpinLock lock_;
  AwsCredentials creds_;
  std::atomic_bool is_refreshing_ = false;
};

}  // namespace cloud::aws
}  // namespace util
