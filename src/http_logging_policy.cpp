#include "http_logging_policy.hpp"
#include <azure/core/http/http.hpp>
#include <chrono>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>

namespace duckdb_azure {

HttpLoggingPolicy::HttpLoggingPolicy(std::shared_ptr<AzureHttpLog> log_p,
                                     std::unordered_set<std::string> redact_query_params_p,
                                     std::unordered_set<std::string> redact_headers_p)
    : log(std::move(log_p)), redact_query_params(std::move(redact_query_params_p)),
      redact_headers(std::move(redact_headers_p)) {
}

static std::string LowerCase(std::string input) {
	for (auto &c : input) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	return input;
}

static std::vector<std::pair<std::string, std::string>>
CollectHeaders(const Azure::Core::CaseInsensitiveMap &headers, const std::unordered_set<std::string> &redact_keys) {
	std::vector<std::pair<std::string, std::string>> result;
	for (const auto &header : headers) {
		auto lower_key = LowerCase(header.first);
		if (redact_keys.count(lower_key) > 0) {
			result.emplace_back(lower_key, "REDACTED");
		} else {
			result.emplace_back(lower_key, header.second);
		}
	}
	return result;
}

//! Redact the values of the specified query parameters in the given URL string.
static std::string RedactUrlQueryParams(const std::string &url, const std::unordered_set<std::string> &redact_params) {
	if (redact_params.empty()) {
		return url;
	}
	auto query_start = url.find('?');
	if (query_start == std::string::npos) {
		return url;
	}

	std::string base = url.substr(0, query_start + 1);
	std::string query = url.substr(query_start + 1);

	// Parse and rebuild query string with redacted values
	std::string result = base;
	bool first = true;
	size_t pos = 0;
	while (pos <= query.size()) {
		auto amp = query.find('&', pos);
		std::string param = (amp == std::string::npos) ? query.substr(pos) : query.substr(pos, amp - pos);
		pos = (amp == std::string::npos) ? query.size() + 1 : amp + 1;

		if (param.empty()) {
			continue;
		}

		if (!first) {
			result += '&';
		}
		first = false;

		auto eq = param.find('=');
		if (eq == std::string::npos) {
			result += param;
		} else {
			std::string name = param.substr(0, eq);
			if (redact_params.count(name) > 0) {
				result += name + "=REDACTED";
			} else {
				result += param;
			}
		}
	}
	return result;
}

static int64_t NowMicros() {
	return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
	    .count();
}

void HttpLoggingPolicy::LogRequest(Azure::Core::Http::Request &request, int64_t start_micros, int64_t end_micros,
                                   const Azure::Core::Http::RawResponse *response) const {
	AzureHttpLogRecord record;
	record.method = request.GetMethod().ToString();
	record.url = RedactUrlQueryParams(request.GetUrl().GetAbsoluteUrl(), redact_query_params);
	record.start_micros = start_micros;
	record.duration_ms = (end_micros - start_micros) / 1000;
	record.request_headers = CollectHeaders(request.GetHeaders(), redact_headers);
	if (response) {
		record.has_response = true;
		record.status = static_cast<int>(response->GetStatusCode());
		record.reason = response->GetReasonPhrase();
		record.response_headers = CollectHeaders(response->GetHeaders(), redact_headers);
	}
	log->Add(std::move(record));
}

std::unique_ptr<Azure::Core::Http::RawResponse>
HttpLoggingPolicy::Send(Azure::Core::Http::Request &request, Azure::Core::Http::Policies::NextHttpPolicy next_policy,
                        Azure::Core::Context const &context) const {
	auto start = NowMicros();
	std::unique_ptr<Azure::Core::Http::RawResponse> result;
	try {
		result = next_policy.Send(request, context);
	} catch (...) {
		LogRequest(request, start, NowMicros(), nullptr);
		throw;
	}
	LogRequest(request, start, NowMicros(), result.get());
	return result;
}

std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> HttpLoggingPolicy::Clone() const {
	return std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy>(
	    new HttpLoggingPolicy(log, redact_query_params, redact_headers));
}

} // namespace duckdb_azure
