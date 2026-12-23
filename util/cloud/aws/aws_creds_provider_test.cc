// Copyright 2026, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "util/cloud/aws/aws_creds_provider.h"

#include <absl/strings/str_cat.h>

#include <cstdlib>
#include <memory>
#include <optional>

#include "base/gtest.h"
#include "util/accept_server.h"
#include "util/fibers/pool.h"
#include "util/http/http_handler.h"

namespace util {
namespace cloud::aws {

using namespace std;
namespace h2 = boost::beast::http;

// Unsets an environment variable and restores its original state on destruction.
class ScopedEnv {
 public:
  explicit ScopedEnv(const char* name) : name_(name) {
    if (const char* value = getenv(name); value) {
      original_ = value;
    }
    unsetenv(name);
  }

  ~ScopedEnv() {
    if (original_) {
      setenv(name_, original_->c_str(), 1);
    } else {
      unsetenv(name_);
    }
  }

 private:
  const char* name_;
  optional<string> original_;
};

class AwsCredsProviderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // ServiceEndpoint() consults AWS_S3_ENDPOINT first; clear it so the test is
    // hermetic and exercises the partition-suffix fallback.
    unsetenv("AWS_S3_ENDPOINT");
  }
};

TEST_F(AwsCredsProviderTest, PartitionDnsSuffix) {
  EXPECT_EQ(PartitionDnsSuffix("us-east-1"), "amazonaws.com");
  EXPECT_EQ(PartitionDnsSuffix("eu-west-3"), "amazonaws.com");
  EXPECT_EQ(PartitionDnsSuffix(""), "amazonaws.com");
  // GovCloud stays on the standard suffix.
  EXPECT_EQ(PartitionDnsSuffix("us-gov-west-1"), "amazonaws.com");

  EXPECT_EQ(PartitionDnsSuffix("cn-north-1"), "amazonaws.com.cn");
  EXPECT_EQ(PartitionDnsSuffix("cn-northwest-1"), "amazonaws.com.cn");
}

TEST_F(AwsCredsProviderTest, StsEndpoint) {
  // Standard partitions use the global endpoint.
  EXPECT_EQ(StsEndpoint("us-east-1"), "sts.amazonaws.com");
  EXPECT_EQ(StsEndpoint("ap-southeast-2"), "sts.amazonaws.com");
  EXPECT_EQ(StsEndpoint(""), "sts.amazonaws.com");

  // China has no global STS endpoint; it requires the regional host.
  EXPECT_EQ(StsEndpoint("cn-north-1"), "sts.cn-north-1.amazonaws.com.cn");
  EXPECT_EQ(StsEndpoint("cn-northwest-1"), "sts.cn-northwest-1.amazonaws.com.cn");
}

TEST_F(AwsCredsProviderTest, ServiceEndpointStandard) {
  AwsCredsProvider provider("us-east-1");
  EXPECT_EQ(provider.ServiceEndpoint(), "s3.us-east-1.amazonaws.com");
}

TEST_F(AwsCredsProviderTest, ServiceEndpointChina) {
  AwsCredsProvider provider("cn-north-1");
  EXPECT_EQ(provider.ServiceEndpoint(), "s3.cn-north-1.amazonaws.com.cn");
}

TEST_F(AwsCredsProviderTest, ServiceEndpointOverride) {
  AwsCredsProvider provider("cn-north-1", "https://my-minio.example:9000/");
  EXPECT_EQ(provider.ServiceEndpoint(), "my-minio.example:9000");
}

// Regression test for https://github.com/romange/helio/issues/627: the
// container-credentials auth token must be sent as-is, with no "Bearer "
// scheme prefix, or the EKS Pod Identity Agent (and ECS task metadata) reject
// the request with HTTP 400.
TEST_F(AwsCredsProviderTest, ContainerCredsHeadersNoBearerPrefix) {
  auto headers = ContainerCredsHeaders("eks-pod-identity-token");
  ASSERT_EQ(headers.size(), 1u);
  EXPECT_EQ(headers[0].first, "Authorization");
  EXPECT_EQ(headers[0].second, "eks-pod-identity-token");
}

TEST_F(AwsCredsProviderTest, ContainerCredsHeadersEmptyTokenOmitsHeader) {
  EXPECT_TRUE(ContainerCredsHeaders("").empty());
}

// Runs Init() against a local container-credentials endpoint, with the earlier providers in the
// chain and the IMDS fallback disabled.
class AwsContainerCredsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent", 1);
    setenv("AWS_EC2_METADATA_DISABLED", "true", 1);

    pool_.reset(fb2::Pool::Epoll(1));
    pool_->Run();
    server_ = make_unique<AcceptServer>(pool_.get());

    auto listener = make_unique<HttpListener<>>();
    listener->RegisterCb("/creds", [this](const http::QueryArgs&,
                                          HttpListenerBase::RequestType&& req, HttpContext* cntx) {
      auto it = req.find(h2::field::authorization);
      auth_header_ = it == req.end() ? string() : string(it->value().data(), it->value().size());

      h2::response<h2::string_body> resp(h2::status::ok, req.version());
      resp.body() = R"({"AccessKeyId":"id","SecretAccessKey":"secret"})";
      cntx->Invoke(std::move(resp));
    });
    port_ = server_->AddListener(0, listener.release());
    server_->Run();
  }

  void TearDown() override {
    server_->Stop(true);
    pool_->Stop();
  }

  error_code Init(string_view host) {
    string uri = absl::StrCat("http://", host, ":", port_, "/creds");
    setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", uri.c_str(), 1);
    AwsCredsProvider provider("us-east-1");
    return pool_->at(0)->Await([&] { return provider.Init(1000); });
  }

  ScopedEnv access_key_id_{"AWS_ACCESS_KEY_ID"};
  ScopedEnv secret_access_key_{"AWS_SECRET_ACCESS_KEY"};
  ScopedEnv role_arn_{"AWS_ROLE_ARN"};
  ScopedEnv shared_credentials_file_{"AWS_SHARED_CREDENTIALS_FILE"};
  ScopedEnv metadata_disabled_{"AWS_EC2_METADATA_DISABLED"};
  ScopedEnv relative_uri_{"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"};
  ScopedEnv full_uri_{"AWS_CONTAINER_CREDENTIALS_FULL_URI"};
  ScopedEnv token_{"AWS_CONTAINER_AUTHORIZATION_TOKEN"};
  ScopedEnv token_file_{"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"};

  unique_ptr<ProactorPool> pool_;
  unique_ptr<AcceptServer> server_;
  uint16_t port_ = 0;

  // Authorization header of the last request, or nullopt if no request arrived.
  optional<string> auth_header_;
};

TEST_F(AwsContainerCredsTest, TokenSentToLoopback) {
  setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", " token\n", 1);
  for (const char* host : {"127.0.0.1", "localhost", "LOCALHOST"}) {
    auth_header_.reset();
    EXPECT_FALSE(Init(host)) << host;
    EXPECT_EQ(auth_header_, "token") << host;
  }
}

// 0.0.0.0 reaches the local server but is not one of the hosts allowed to receive the token.
TEST_F(AwsContainerCredsTest, TokenNotSentToOtherHostOverHttp) {
  setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "token", 1);
  EXPECT_TRUE(Init("0.0.0.0"));
  EXPECT_EQ(auth_header_, nullopt);
}

TEST_F(AwsContainerCredsTest, NoTokenAllowsOtherHostOverHttp) {
  EXPECT_FALSE(Init("0.0.0.0"));
  EXPECT_EQ(auth_header_, "");
}

TEST_F(AwsContainerCredsTest, EmptyTokenFileVarIsIgnored) {
  setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "", 1);
  EXPECT_FALSE(Init("127.0.0.1"));
  EXPECT_EQ(auth_header_, "");
}

TEST_F(AwsContainerCredsTest, UnreadableTokenFileFails) {
  setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/nonexistent", 1);
  EXPECT_TRUE(Init("127.0.0.1"));
  EXPECT_EQ(auth_header_, nullopt);
}

}  // namespace cloud::aws
}  // namespace util
