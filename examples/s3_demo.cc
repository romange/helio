// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_split.h>

#include "base/flags.h"
#include "base/init.h"
#include "base/logging.h"
#include "util/cloud/aws/aws_creds_provider.h"
#include "util/cloud/aws/s3_storage.h"
#include "util/fibers/pool.h"
#include "util/http/http_client.h"

// Returns nullptr (plain HTTP) when the resolved endpoint is an http:// URL,
// otherwise a TLS context. Checks --endpoint flag first, then AWS_S3_ENDPOINT.
SSL_CTX* MakeS3SslCtx(const std::string& override_ep) {
  auto is_http = [](const char* s) { return s && strncmp(s, "http://", 7) == 0; };
  if (is_http(override_ep.c_str()))
    return nullptr;
  if (override_ep.empty() && is_http(getenv("AWS_S3_ENDPOINT")))
    return nullptr;
  return util::http::TlsClient::CreateSslContext();
}

ABSL_FLAG(std::string, cmd, "list-buckets", "Command to run");
ABSL_FLAG(std::string, bucket, "", "S3 bucket name");
ABSL_FLAG(std::string, key, "", "S3 file key");
ABSL_FLAG(std::string, prefix, "", "Object key prefix for list-objects");
ABSL_FLAG(std::string, endpoint, "", "S3 endpoint");
ABSL_FLAG(size_t, upload_size, 100 << 20, "Upload file size");
ABSL_FLAG(size_t, chunk_size, 1024, "File chunk size");
ABSL_FLAG(bool, epoll, false, "Whether to use epoll instead of io_uring");
ABSL_FLAG(unsigned, connect_ms, 2000, "AWS connection timeout in milliseconds");
ABSL_FLAG(unsigned, list_max_results, 1000, "Max keys per List page");
ABSL_FLAG(uint64_t, max_pacing_rate, 0, "Upload socket pacing rate in bytes/sec, 0 = unlimited");
ABSL_FLAG(std::string, tags, "",
          "Object tags for put-object, formatted as key1=value1,key2=value2");

bool InitAws(util::cloud::aws::AwsCredsProvider* creds, SSL_CTX** ssl_ctx) {
  std::error_code ec = creds->Init(absl::GetFlag(FLAGS_connect_ms));
  if (ec) {
    LOG(ERROR) << "failed to init credentials: " << ec.message();
    return false;
  }
  *ssl_ctx = MakeS3SslCtx(absl::GetFlag(FLAGS_endpoint));
  return true;
}

void ListBuckets() {
  util::cloud::aws::AwsCredsProvider creds_provider({}, absl::GetFlag(FLAGS_endpoint));
  SSL_CTX* ssl_ctx;
  if (!InitAws(&creds_provider, &ssl_ctx))
    return;
  absl::Cleanup free_ctx([ssl_ctx] {
    if (ssl_ctx)
      util::http::TlsClient::FreeContext(ssl_ctx);
  });

  util::cloud::aws::S3Storage storage(&creds_provider, ssl_ctx, util::fb2::ProactorBase::me());
  auto ec =
      storage.ListBuckets([](std::string_view name) { std::cout << "* " << name << std::endl; });
  if (ec) {
    LOG(ERROR) << "failed to list buckets: " << ec.message();
  }
}

void ListObjects(const std::string& bucket, const std::string& prefix) {
  if (bucket.empty()) {
    LOG(ERROR) << "missing bucket name";
    return;
  }

  util::cloud::aws::AwsCredsProvider creds_provider({}, absl::GetFlag(FLAGS_endpoint));
  SSL_CTX* ssl_ctx;
  if (!InitAws(&creds_provider, &ssl_ctx))
    return;
  absl::Cleanup free_ctx([ssl_ctx] {
    if (ssl_ctx)
      util::http::TlsClient::FreeContext(ssl_ctx);
  });

  bool recursive = prefix.empty();
  util::cloud::aws::S3Storage storage(&creds_provider, ssl_ctx, util::fb2::ProactorBase::me());
  auto print_item = [](const util::cloud::aws::S3Storage::ListItem& item) {
    std::cout << "* " << item.key << std::endl;
  };

  unsigned page_size = absl::GetFlag(FLAGS_list_max_results);
  std::string cursor;
  unsigned page_num = 0;
  do {
    auto ec = storage.List(bucket, prefix, recursive, page_size, print_item, &cursor);
    if (ec) {
      LOG(ERROR) << "failed to list objects: " << ec.message();
      return;
    }
    std::cout << "-- page " << page_num++ << " end --" << std::endl;
  } while (!cursor.empty());
}

void GetObject(const std::string& bucket, const std::string& key) {
  if (bucket.empty() || key.empty()) {
    LOG(ERROR) << "missing bucket or key";
    return;
  }

  util::cloud::aws::AwsCredsProvider creds_provider({}, absl::GetFlag(FLAGS_endpoint));
  SSL_CTX* ssl_ctx;
  if (!InitAws(&creds_provider, &ssl_ctx))
    return;
  absl::Cleanup free_ctx([ssl_ctx] {
    if (ssl_ctx)
      util::http::TlsClient::FreeContext(ssl_ctx);
  });

  util::cloud::aws::ReadFileOptions opts{&creds_provider, ssl_ctx};
  auto res = util::cloud::aws::OpenReadFile(bucket, key, opts);
  if (!res) {
    LOG(ERROR) << "failed to open s3 file: " << res.error().message();
    return;
  }

  std::unique_ptr<io::ReadonlyFile> file(*res);
  LOG(INFO) << "get-object: size=" << file->Size();

  std::vector<uint8_t> buf(1 << 16);
  size_t read_n = 0;
  while (read_n < file->Size()) {
    iovec iov{buf.data(), std::min(buf.size(), file->Size() - read_n)};
    io::Result<size_t> n = file->Read(read_n, &iov, 1);
    if (!n) {
      LOG(ERROR) << "get-object read error: " << n.error().message();
      break;
    }
    read_n += *n;
  }
  LOG(INFO) << "get-object done; bytes=" << read_n;
}

void PutObject(const std::string& bucket, const std::string& key) {
  if (bucket.empty() || key.empty()) {
    LOG(ERROR) << "missing bucket or key";
    return;
  }

  util::cloud::aws::AwsCredsProvider creds_provider({}, absl::GetFlag(FLAGS_endpoint));
  SSL_CTX* ssl_ctx;
  if (!InitAws(&creds_provider, &ssl_ctx))
    return;
  absl::Cleanup free_ctx([ssl_ctx] {
    if (ssl_ctx)
      util::http::TlsClient::FreeContext(ssl_ctx);
  });

  util::cloud::aws::WriteFileOptions opts;
  opts.creds_provider = &creds_provider;
  opts.ssl_cntx = ssl_ctx;
  opts.max_pacing_rate = absl::GetFlag(FLAGS_max_pacing_rate);
  const std::string tags = absl::GetFlag(FLAGS_tags);
  for (std::string_view tag : absl::StrSplit(tags, ',', absl::SkipEmpty())) {
    if (tag.find('=') == std::string_view::npos) {
      LOG(ERROR) << "malformed tag '" << tag << "', expected key=value";
      return;
    }
    opts.tags.push_back(absl::StrSplit(tag, absl::MaxSplits('=', 1)));
  }
  auto res = util::cloud::aws::OpenWriteFile(bucket, key, opts);
  if (!res) {
    LOG(ERROR) << "failed to open s3 write file: " << res.error().message();
    return;
  }

  std::unique_ptr<io::WriteFile> file(*res);
  size_t total = absl::GetFlag(FLAGS_upload_size);
  std::vector<uint8_t> buf(absl::GetFlag(FLAGS_chunk_size), 0xab);

  size_t written = 0;
  while (written < total) {
    size_t chunk = std::min(buf.size(), total - written);
    iovec iov{buf.data(), chunk};
    auto n = file->WriteSome(&iov, 1);
    if (!n) {
      LOG(ERROR) << "put-object write error: " << n.error().message();
      return;
    }
    written += *n;
  }
  if (auto ec = file->Close(); ec) {
    LOG(ERROR) << "put-object close error: " << ec.message();
    return;
  }
  LOG(INFO) << "put-object done; bytes=" << written;
}

int main(int argc, char* argv[]) {
  MainInitGuard guard(&argc, &argv);

  const std::string cmd = absl::GetFlag(FLAGS_cmd);
  if (cmd != "list-buckets" && cmd != "list-objects" && cmd != "get-object" &&
      cmd != "put-object") {
    LOG(ERROR) << "unknown command: " << cmd;
    if (cmd == "upload" || cmd == "download") {
      LOG(ERROR) << "upload/download were removed; use put-object/get-object. "
                    "For HTTP endpoints, include the http:// scheme";
    }
    return 1;
  }

  std::unique_ptr<util::ProactorPool> pp;

#ifdef __linux__
  if (absl::GetFlag(FLAGS_epoll)) {
    pp.reset(util::fb2::Pool::Epoll());
  } else {
    pp.reset(util::fb2::Pool::IOUring(256));
  }
#else
  pp.reset(util::fb2::Pool::Epoll());
#endif

  pp->Run();

  pp->GetNextProactor()->Await([&] {
    std::string cmd = absl::GetFlag(FLAGS_cmd);
    LOG(INFO) << "s3_demo; cmd=" << cmd;

    if (cmd == "list-buckets") {
      ListBuckets();
    } else if (cmd == "list-objects") {
      ListObjects(absl::GetFlag(FLAGS_bucket), absl::GetFlag(FLAGS_prefix));
    } else if (cmd == "get-object") {
      GetObject(absl::GetFlag(FLAGS_bucket), absl::GetFlag(FLAGS_key));
    } else if (cmd == "put-object") {
      PutObject(absl::GetFlag(FLAGS_bucket), absl::GetFlag(FLAGS_key));
    } else {
      LOG(ERROR) << "unknown command: " << cmd;
    }
  });

  pp->Stop();
  return 0;
}
