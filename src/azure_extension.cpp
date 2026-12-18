#include "azure_blob_filesystem.hpp"
#include "azure_dfs_filesystem.hpp"
#include "azure_secret.hpp"
#include "duckdb_cpp_extension.hpp"

#include <cstdlib>
#include <memory>

namespace {

using namespace duckdb::cxx;
using duckdb_azure::AzureOptions;

//! Registers the options of the extension, with the values they have until they are set
class OptionRegistrar {
public:
	OptionRegistrar(Extension &extension, Factory &factory) : extension(extension), factory(factory) {
	}

	void Varchar(const char *name, const char *description, const char *default_value = nullptr) {
		auto type = factory.ParseType("VARCHAR");
		Add(name, description, type,
		    default_value ? Value::Create(factory, varchar_t(default_value)) : Value::CreateNull(factory, type));
	}
	void Boolean(const char *name, const char *description, bool default_value) {
		Add(name, description, factory.ParseType("BOOLEAN"), Value::Create(factory, default_value));
	}
	void Integer(const char *name, const char *description, int32_t default_value) {
		Add(name, description, factory.ParseType("INTEGER"), Value::Create(factory, default_value));
	}
	void BigInt(const char *name, const char *description, int64_t default_value) {
		Add(name, description, factory.ParseType("BIGINT"), Value::Create(factory, default_value));
	}
	void UBigInt(const char *name, const char *description, uint64_t default_value) {
		Add(name, description, factory.ParseType("UBIGINT"), Value::Create(factory, default_value));
	}
	void VarcharDefaultFromEnv(const char *name, const char *description, const char *env) {
		auto *value = std::getenv(env);
		Varchar(name, description, value);
	}

private:
	void Add(const char *name, const char *description, const LogicalType &type, const Value &default_value) {
		auto option = CustomOption::Create(factory);
		option.SetName(name).SetType(type).SetDefaultValue(default_value).SetDescription(description);
		extension.Register(option);
	}

	Extension &extension;
	Factory &factory;
};

void RegisterOptions(Extension &extension, Factory &factory) {
	OptionRegistrar options(extension, factory);

	options.Varchar("azure_storage_connection_string",
	                "Azure connection string, used for authenticating and configuring azure requests");
	options.Varchar("azure_account_name",
	                "Azure account name, when set, the extension will attempt to automatically detect credentials");
	options.Varchar("azure_credential_chain",
	                "Ordered list of Azure credential providers, in string format separated by ';'. E.g. "
	                "'cli;workload_identity;managed_identity;env'");
	options.Varchar("azure_endpoint", "Override the azure endpoint for when the Azure credential providers are used.",
	                "blob.core.windows.net");
	options.Boolean("azure_http_stats", "Include http info from the Azure Storage in the explain analyze statement.",
	                false);
	options.Boolean(
	    "azure_http_logging",
	    "Enable Azure HTTP request logging into the DuckDB HTTP log. When true (default), logging follows "
	    "DuckDB's HTTP log settings (see enable_logging('HTTP')). Set to false to disable Azure HTTP logging.",
	    true);
	options.Varchar("azure_http_logging_redact_query_params",
	                "Semicolon-separated list of URL query parameter names to redact in HTTP logs. Defaults to 'sig'.",
	                "sig");
	options.Varchar("azure_http_logging_redact_headers",
	                "Semicolon-separated list of header names to redact in HTTP logs (both request and "
	                "response). Defaults to 'Authorization'.",
	                "Authorization");
	options.Boolean("azure_context_caching",
	                "Enable/disable the caching of some context when performing queries. "
	                "This cache is by default enable, and will for a given connection keep a local context "
	                "when performing a query. "
	                "If you suspect that the caching is causing some side effect you can try to disable it "
	                "by setting this option to false.",
	                true);
	options.Varchar("azure_transport_option_type",
	                "Underlying adapter to use with the Azure SDK. Read more about the adapter at "
	                "https://github.com/Azure/azure-sdk-for-cpp/blob/main/doc/HttpTransportAdapter.md. Valid "
	                "values are: default, curl. On Linux both use curl and look up the system CA bundle.",
	                "default");

	AzureOptions default_options;
	options.Integer("azure_read_transfer_concurrency",
	                "Maximum number of threads the Azure client can use for a single parallel read. "
	                "If azure_read_transfer_chunk_size is less than azure_read_buffer_size then setting "
	                "this > 1 will allow the Azure client to do concurrent requests to fill the buffer.",
	                default_options.read_transfer_concurrency);

	options.BigInt("azure_read_transfer_chunk_size",
	               "Maximum size in bytes that the Azure client will read in a single request. "
	               "It is recommended that this is a factor of azure_read_buffer_size.",
	               default_options.read_transfer_chunk_size);

	options.UBigInt("azure_read_buffer_size",
	                "Size of the read buffer. It is recommended that this is evenly divisible by "
	                "azure_read_transfer_chunk_size.",
	                default_options.read_buffer_size);

	options.UBigInt("azure_write_block_size",
	                "Size in bytes of each block for Blob/DFS writes. "
	                "0 restores the default (8 MiB). Max 4000 MiB (Azure per-request limit). "
	                "Azure hard-limits a blob to 50,000 blocks; increase this to write files "
	                "larger than 50,000 × azure_write_block_size bytes.",
	                default_options.write_block_size);

	options.UBigInt("azure_write_staged_blocks_per_commit",
	                "Number of blocks staged before an intermediate CommitBlockList. "
	                "0 (default) disables intermediate commits; the full block list is committed on close. "
	                "Non-zero values make partial writes visible sooner at the cost of extra commit RPCs. "
	                "Does not affect the 50,000-block blob limit; increase azure_write_block_size for that.",
	                default_options.write_staged_blocks_per_commit);

	options.VarcharDefaultFromEnv("azure_http_proxy",
	                              "Proxy to use when login & performing request to azure. "
	                              "By default it will use the HTTP_PROXY environment variable if set.",
	                              "HTTP_PROXY");
	options.Varchar("azure_proxy_user_name", "Http proxy user name if needed.");
	options.Varchar("azure_proxy_password", "Http proxy password if needed.");
}

} // namespace

DUCKDB_CPP_EXTENSION_ENTRYPOINT(duckdb::cxx::Extension &extension, duckdb::cxx::Context &context) {
	auto &factory = context.GetFactory();

	RegisterOptions(extension, factory);
	duckdb_azure::InitializeEngineIdentity(context);

	// The callbacks of a file system keep it alive for as long as the database
	std::make_shared<duckdb_azure::AzureBlobStorageFileSystem>()->Register(extension);
	std::make_shared<duckdb_azure::AzureDfsStorageFileSystem>()->Register(extension);

	duckdb_azure::CreateAzureSecretFunctions::Register(extension, factory);
}
