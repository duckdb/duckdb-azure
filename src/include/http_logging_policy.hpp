#pragma once

#include "azure_filesystem.hpp"
#include <azure/core/context.hpp>
#include <azure/core/http/http.hpp>
#include <azure/core/http/policies/policy.hpp>
#include <azure/core/http/raw_response.hpp>
#include <memory>
#include <string>
#include <unordered_set>

namespace duckdb_azure {

//! Records the requests the SDK makes, to be written to DuckDB's log (see AzureHttpLog)
class HttpLoggingPolicy : public Azure::Core::Http::Policies::HttpPolicy {
public:
	HttpLoggingPolicy(std::shared_ptr<AzureHttpLog> log, std::unordered_set<std::string> redact_query_params,
	                  std::unordered_set<std::string> redact_headers);

	std::unique_ptr<Azure::Core::Http::RawResponse> Send(Azure::Core::Http::Request &request,
	                                                     Azure::Core::Http::Policies::NextHttpPolicy next_policy,
	                                                     Azure::Core::Context const &context) const override;

	std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> Clone() const override;

private:
	void LogRequest(Azure::Core::Http::Request &request, int64_t start_micros, int64_t end_micros,
	                const Azure::Core::Http::RawResponse *response) const;

	std::shared_ptr<AzureHttpLog> log;
	std::unordered_set<std::string> redact_query_params;
	std::unordered_set<std::string> redact_headers;
};

} // namespace duckdb_azure
