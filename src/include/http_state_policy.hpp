#pragma once

#include "azure_filesystem.hpp"
#include <azure/core/context.hpp>
#include <azure/core/http/http.hpp>
#include <azure/core/http/policies/policy.hpp>
#include <azure/core/http/raw_response.hpp>
#include <memory>

namespace duckdb_azure {

class HttpStatePolicy : public Azure::Core::Http::Policies::HttpPolicy {
public:
	explicit HttpStatePolicy(std::shared_ptr<AzureHttpStats> http_state);

	std::unique_ptr<Azure::Core::Http::RawResponse> Send(Azure::Core::Http::Request &request,
	                                                     Azure::Core::Http::Policies::NextHttpPolicy next_policy,
	                                                     Azure::Core::Context const &context) const override;

	std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> Clone() const override;

private:
	std::shared_ptr<AzureHttpStats> http_state;
};

} // namespace duckdb_azure
