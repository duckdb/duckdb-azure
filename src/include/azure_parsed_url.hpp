#pragma once

#include <string>

namespace duckdb_azure {

static constexpr const char *DFS_PATH_PREFIX = "abfss://";
static constexpr const char *DFS_UNSECURE_PATH_PREFIX = "abfs://";
static constexpr const char *BLOB_PATH_PREFIX = "azure://";
static constexpr const char *BLOB_SHORT_PATH_PREFIX = "az://";

struct AzureParsedUrl {
	const bool is_fully_qualified;
	const std::string prefix;
	const std::string storage_account_name;
	const std::string endpoint;
	const std::string container;
	const std::string path;
};

AzureParsedUrl ParseUrl(const std::string &url);

} // namespace duckdb_azure
