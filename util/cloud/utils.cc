// Copyright 2024, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.

#include "util/cloud/utils.h"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <boost/beast/http/string_body.hpp>

#include "base/logging.h"

namespace util::cloud {

using namespace std;
namespace h2 = boost::beast::http;

namespace {

constexpr auto kResumeIncomplete = h2::status::permanent_redirect;

bool IsUnauthorized(const h2::header<false, h2::fields>& resp) {
  if (resp.result() != h2::status::unauthorized && resp.result() != h2::status::forbidden) {
    return false;
  }
  auto it = resp.find("WWW-Authenticate");
  if (it == resp.end()) {
    return false;
  }

  if (resp.result() == h2::status::unauthorized) {
    return true;
  }

  string_view auth = detail::FromBoostSV(it->value());

  // Azure returns 403 for expired tokens, together with a WWW-Authenticate header
  // that contains "Bearer". We want to treat this as unauthorized to trigger refresh.
  return absl::StrContains(absl::AsciiStrToLower(auth), "bearer");
}

inline bool DoesServerPushback(h2::status st) {
  return st == h2::status::too_many_requests ||
         h2::to_status_class(st) == h2::status_class::server_error;
}

// Client-side timeouts are transient and should be retried like a server pushback: HTTP 408
// (e.g. returned by GCS), and HTTP 400 RequestTimeout, which S3 returns for an upload stall.
bool IsTransientClientError(const h2::response<h2::string_body>& resp) {
  if (resp.result() == h2::status::request_timeout) {
    return true;
  }
  return resp.result() == h2::status::bad_request &&
         absl::StrContains(resp.body(), "<Code>RequestTimeout</Code>");
}

bool IsResponseOK(h2::status st) {
  // Partial content can appear because of the previous reconnect.
  // For multipart uploads kResumeIncomplete can be returned.
  return st == h2::status::ok || st == h2::status::partial_content || st == kResumeIncomplete ||
         st == h2::status::created /* returned by azure blob upload */;
}

}  // namespace
namespace detail {

EmptyRequestImpl::EmptyRequestImpl(h2::verb req_verb, std::string_view url)
    : req_{req_verb, boost::beast::string_view{url.data(), url.size()}, 11} {
}

std::error_code EmptyRequestImpl::Send(http::Client* client) {
  return client->Send(req_);
}

std::error_code DynamicBodyRequestImpl::Send(http::Client* client) {
  return client->Send(req_);
}

constexpr unsigned kTcpKeepAliveInterval = 30;

error_code EnableKeepAlive(int fd) {
  int val = 1;
  if (setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &val, sizeof(val)) < 0) {
    return std::error_code(errno, std::system_category());
  }

  val = kTcpKeepAliveInterval;
  if (setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &val, sizeof(val)) < 0) {
    return std::error_code(errno, std::system_category());
  }

  val = kTcpKeepAliveInterval;
#ifdef __APPLE__
  if (setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &val, sizeof(val)) < 0) {
    return std::error_code(errno, std::system_category());
  }
#else
  if (setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &val, sizeof(val)) < 0) {
    return std::error_code(errno, std::system_category());
  }
#endif

  val = 3;
  if (setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &val, sizeof(val)) < 0) {
    return std::error_code(errno, std::system_category());
  }

  return std::error_code{};
}

io::Result<size_t> AbstractStorageFile::WriteSome(const iovec* v, uint32_t len) {
  // Reports a failed background part upload on the next write, not only at part boundaries.
  if (upload_ec_)
    return nonstd::make_unexpected(upload_ec_);

  size_t total = 0;
  for (uint32_t i = 0; i < len; ++i) {
    RETURN_UNEXPECTED(FillBuf(reinterpret_cast<const uint8_t*>(v[i].iov_base), v[i].iov_len));
    total += v[i].iov_len;
  }
  return total;
}

error_code AbstractStorageFile::WaitInflight() {
  inflight_.JoinIfNeeded();
  return upload_ec_;
}

void AbstractStorageFile::FinishInflight() {
  error_code ec = WaitInflight();
  LOG_IF(WARNING, ec) << "Uploading a part of " << create_file_name()
                      << " failed: " << ec.message();
}

error_code AbstractStorageFile::FillBuf(const uint8_t* buffer, size_t length) {
  while (length >= body_mb_.max_size() - body_mb_.size()) {
    size_t prepare_size = body_mb_.max_size() - body_mb_.size();
    auto mbs = body_mb_.prepare(prepare_size);
    size_t offs = 0;
    for (auto mb : mbs) {
      memcpy(mb.data(), buffer + offs, mb.size());
      offs += mb.size();
    }
    DCHECK_EQ(offs, prepare_size);
    body_mb_.commit(prepare_size);

    auto ec = Upload();
    if (ec)
      return ec;

    length -= prepare_size;
    buffer += prepare_size;
  }

  if (length) {
    auto mbs = body_mb_.prepare(length);
    for (auto mb : mbs) {
      memcpy(mb.data(), buffer, mb.size());
      buffer += mb.size();
    }
    body_mb_.commit(length);
  }
  return {};
}

}  // namespace detail

bool CredentialsProvider::ShouldRefreshToken(const h2::response<h2::string_body>& response) const {
  return IsUnauthorized(response);
}

RobustSender::SenderResult::~SenderResult() {
  if (client_handle && !reuse_connection) {
    client_handle->Shutdown();
  }
}

RobustSender::RobustSender(http::ClientPool* pool, CredentialsProvider* provider)
    : pool_(pool), provider_(provider) {
}

ParsedHttpUrl ParseHttpUrl(string_view uri) {
  bool is_https = absl::ConsumePrefix(&uri, "https://");
  if (!is_https) {
    absl::ConsumePrefix(&uri, "http://");
  }

  size_t slash = uri.find('/');
  string_view host_port = slash == string_view::npos ? uri : uri.substr(0, slash);
  string path = slash == string_view::npos ? "/" : string(uri.substr(slash));

  size_t colon = host_port.rfind(':');
  string host = string(colon == string_view::npos ? host_port : host_port.substr(0, colon));
  string port =
      colon == string_view::npos ? (is_https ? "443" : "80") : string(host_port.substr(colon + 1));

  return {std::move(host), std::move(port), std::move(path), is_https};
}

error_code RobustSender::Send(unsigned num_iterations, detail::HttpRequestBase* req,
                              SenderResult* result) {
  return Send(num_iterations, req, 0, result);  // 0 matches no HTTP status.
}

error_code RobustSender::Send(unsigned num_iterations, detail::HttpRequestBase* req,
                              unsigned accepted_status, SenderResult* result) {
  error_code ec;
  auto refreshed = provider_->RefreshIfExpiring();
  if (!refreshed) {
    return refreshed.error();
  }

  if (*refreshed) {
    VLOG(1) << "Refreshed expiring token before sending request";
    provider_->Sign(req);
  }

  for (unsigned i = 0; i < num_iterations; ++i) {  // Iterate for possible token refresh.
    auto res = pool_->GetHandle();

    if (!res) {
      VLOG(1) << "Retrying. Could not get a connection: " << res.error().message();
      ec = res.error();
      ThisFiber::SleepFor(100ms);
      continue;
    }

    // A connection from a previous attempt that must not be reused (e.g. the server replied with
    // "Connection: close") is shut down, so that the pool does not hand it out again.
    if (result->client_handle && !result->reuse_connection) {
      result->client_handle->Shutdown();
    }
    result->reuse_connection = true;
    result->client_handle = std::move(res.value());
    auto* client_handle = result->client_handle.get();
    VLOG(1) << "HttpReq " << client_handle->host() << ": " << req->GetHeaders() << ", ["
            << client_handle->native_handle() << "]";

    auto send_err = req->Send(client_handle);
    // Socket that were inactive for longer time can be closed from server side.
    // Writing can return `broken_pipe` so we need to retry.
    if (FiberSocketBase::IsConnClosed(send_err)) {
      VLOG(1) << "Retrying. Connection closed with error: " << send_err.message();
      ec = send_err;
      continue;
    }
    if (send_err) {
      result->reuse_connection = false;  // The request may have been sent partially.
      return send_err;
    }
    result->eb_parser.reset(new h2::response_parser<h2::empty_body>());

    // no limit. Prevent from this parser to throw an error due to large body.
    // result->eb_parser->body_limit(boost::optional<uint64_t>());
    auto header_err = client_handle->ReadHeader(result->eb_parser.get());
    // Reading from closed socket can result in `connection_aborted`.
    if (header_err == h2::error::end_of_stream || FiberSocketBase::IsConnClosed(header_err)) {
      VLOG(1) << "Retrying. Connection closed with error: " << header_err.message();
      ec = header_err;
      continue;
    }
    // Unfortunately earlier versions of boost (1.74-) have a bug that do not support the body_limit
    // directive above. Therefore, we fix it here.
    if (header_err == h2::error::body_limit) {
      header_err.clear();
    }
    if (header_err) {
      result->reuse_connection = false;  // Unread response bytes may remain on the connection.
      return header_err;
    }
    {
      const auto& msg = result->eb_parser->get();
      VLOG(1) << "RespHeader" << i << ": " << msg;

      if (!result->eb_parser->keep_alive()) {
        result->reuse_connection = false;
      }

      if (IsResponseOK(msg.result()) || msg.result_int() == accepted_status) {
        return {};
      }
    }

    // We have some kind of error, possibly with body that needs to be drained.
    h2::response_parser<h2::string_body> drainer(std::move(*result->eb_parser));
    if (auto drain_err = client_handle->Recv(&drainer); drain_err) {
      result->reuse_connection = false;  // Unread response bytes may remain on the connection.
      return drain_err;
    }
    const auto& msg = drainer.get();

    if (DoesServerPushback(msg.result()) || IsTransientClientError(msg)) {
      LOG(INFO) << "Retrying(" << client_handle->native_handle() << ") with " << msg;

      ec = make_error_code(errc::resource_unavailable_try_again);
      ThisFiber::SleepFor(100ms);
      continue;
    }

    if (provider_->ShouldRefreshToken(msg)) {
      VLOG(1) << "Refreshing token";
      RETURN_ERROR(provider_->RefreshToken());
      provider_->Sign(req);
      ec = make_error_code(errc::permission_denied);
      continue;
    }

    if (msg.result() == h2::status::forbidden) {
      return make_error_code(errc::operation_not_permitted);
    }

    if (msg.result() == h2::status::not_found) {
      return make_error_code(errc::no_such_file_or_directory);
    }

    if (h2::to_status_class(msg.result()) == h2::status_class::redirection) {
      LOG(WARNING) << "Redirect " << msg.result_int() << ": " << msg.body();
      return make_error_code(errc::connection_refused);
    }

    // Any other response (e.g. 400 Bad Request with a malformed authorization header,
    // invalid request parameters or KMS errors) is not retriable: report it to the caller.
    LOG(ERROR) << "Unexpected response " << msg << "\n" << msg.body() << "\n";
    return make_error_code(errc::bad_message);
  }

  return ec;
}

void ParseIniSection(string_view content, string_view section,
                     absl::FunctionRef<void(string_view, string_view)> cb) {
  bool in_section = section.empty();
  string section_header = section.empty() ? "" : absl::StrCat("[", section, "]");

  for (string_view line : absl::StrSplit(content, '\n')) {
    line = absl::StripAsciiWhitespace(line);
    if (line.empty() || line[0] == '#' || line[0] == ';')
      continue;
    if (line[0] == '[') {
      if (!section.empty())
        in_section = (line == section_header);
      continue;
    }
    if (!in_section)
      continue;
    pair<string_view, string_view> kv = absl::StrSplit(line, absl::MaxSplits('=', 1));
    cb(absl::StripAsciiWhitespace(kv.first), absl::StripAsciiWhitespace(kv.second));
  }
}

}  // namespace util::cloud
