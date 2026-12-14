// Copyright 2023, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/base/attributes.h>

#include <boost/asio/ip/address.hpp>
#include <cstdint>
#include <string>
#include <system_error>

#include "io/io.h"

namespace util {
namespace fb2 {

class ProactorBase;

// Resolve an IPv4 or IPv6 address on the calling proactor, using the given c-ares timeout.
ABSL_MUST_USE_RESULT io::Result<boost::asio::ip::address> DnsResolve(const std::string& host,
                                                                     uint32_t wait_ms,
                                                                     ProactorBase* proactor);

// The one-argument overload uses the shared resolver initialized by InitDnsResolver().
void InitDnsResolver(uint32_t timeout_ms);
ABSL_MUST_USE_RESULT io::Result<boost::asio::ip::address> DnsResolve(const std::string& host);

// Text overloads require INET6_ADDRSTRLEN bytes and leave dest_ip unchanged on lookup failure.
ABSL_MUST_USE_RESULT std::error_code DnsResolve(const std::string& host, uint32_t wait_ms,
                                                char dest_ip[], ProactorBase* proactor);
ABSL_MUST_USE_RESULT std::error_code DnsResolve(const std::string& host, char dest_ip[]);

}  // namespace fb2
}  // namespace util
