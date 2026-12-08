#include "azure_secret.hpp"

#include "azure_filesystem.hpp"
#include "azure_parsed_url.hpp"
#include "azure_storage_account_client.hpp"

namespace duckdb_azure {

using namespace duckdb::cxx; // NOLINT

using CreateInput = SecretFunction::CreateInput;

constexpr auto COMMON_OPTIONS = {
    // Proxy option
    "http_proxy", "proxy_user_name", "proxy_password",
    // Storage account option
    "account_name", "endpoint"};

//! Audience of Azure Storage, which is also what OneLake's Iceberg REST catalog accepts
constexpr auto DEFAULT_TOKEN_SCOPE = "https://storage.azure.com/.default";

static void CopySecret(const std::string &key, CreateInput &input) {
	auto value = input.GetInput().GetValue(key);
	if (value) {
		input.GetOutput().SetValue(key, *value);
	}
}

static void CopyCommonKeys(CreateInput &input) {
	for (const auto *key : COMMON_OPTIONS) {
		CopySecret(key, input);
	}
	input.GetOutput().AddRedactedKey("proxy_password");
}

//! Without a scope the secret covers every path of the extension
static void SetDefaultScope(CreateInput &input) {
	if (!input.GetInput().GetScopes().empty()) {
		return;
	}
	auto &output = input.GetOutput();
	output.ClearScopes();
	for (auto *prefix : {BLOB_PATH_PREFIX, BLOB_SHORT_PATH_PREFIX, DFS_PATH_PREFIX, DFS_UNSECURE_PATH_PREFIX}) {
		output.AddScope(prefix);
	}
}

//! Whether the secret will live in one of DuckDB's in-memory storages. An extension cannot ask a named storage
//! whether it persists, so any storage other than these counts as persistent.
static bool IsInMemorySecret(const Secret &input) {
	if (input.GetPersistType() == "persistent") {
		return false;
	}
	auto storage = input.GetStorage();
	return storage.empty() || storage == "memory" || storage == "temporary" || storage == "transaction" ||
	       storage == "connection";
}

static void CreateAzureSecretFromConfig(CreateInput &input) {
	SetDefaultScope(input);
	CopyCommonKeys(input);
	CopySecret("connection_string", input);
	input.GetOutput().AddRedactedKey("connection_string");
}

static void CreateAzureSecretFromCredentialChain(CreateInput &input) {
	SetDefaultScope(input);
	CopyCommonKeys(input);
	CopySecret("chain", input);
	CopySecret("token_scope", input);

	// With EXPORT_TOKEN the secret carries a bearer token for consumers outside this extension (e.g. duckdb-iceberg
	// authenticating to a REST catalog); this extension never reads it and never refreshes the secret. A consumer
	// gets a new token by replaying 'refresh_info' as the options of a new CREATE SECRET, before
	// 'expiration_epoch_ms'. The field names are the ones duckdb-aws stores, so consumers can share that replay code.
	auto &statement = input.GetInput();
	auto export_entry = statement.GetValue("export_token");
	bool export_token = export_entry && !export_entry->IsNull() && export_entry->Get<bool>();
	if (!export_token) {
		if (statement.GetValue("token_scope")) {
			throw InvalidInputException("TOKEN_SCOPE requires EXPORT_TOKEN true");
		}
		return;
	}

	// A persisted token is stale after a restart, yet grants access until it expires
	if (!IsInMemorySecret(statement)) {
		throw InvalidInputException("EXPORT_TOKEN is not supported for persistent secrets: the bearer token would be "
		                            "written to disk");
	}
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	std::vector<std::pair<std::string, Value>> refresh_info;
	for (const auto &key : statement.GetKeys()) {
		std::string lower = key;
		for (auto &c : lower) {
			c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
		}
		refresh_info.emplace_back(lower, *statement.GetValue(key));
	}
	auto &output = input.GetOutput();
	output.SetValue("refresh_info", Value::CreateStruct(factory, refresh_info));

	std::string token_scope = DEFAULT_TOKEN_SCOPE;
	auto token_scope_value = output.GetValue("token_scope");
	if (token_scope_value && !token_scope_value->IsNull()) {
		token_scope = token_scope_value->ToText();
	}
	auto access_token = FetchAzureAccessToken(context, output, token_scope);
	output.SetValue("token", Value::Create(factory, varchar_t(access_token.token)));
	output.SetValue("expiration_epoch_ms", Value::Create(factory, access_token.expiration_epoch_ms));
	output.AddRedactedKey("token");
	// May contain proxy_password
	output.AddRedactedKey("refresh_info");
}

static void CreateAzureSecretFromManagedIdentity(CreateInput &input) {
	SetDefaultScope(input);
	CopyCommonKeys(input);
	CopySecret("client_id", input);
	CopySecret("object_id", input);
	CopySecret("resource_id", input);
}

static void CreateAzureSecretFromServicePrincipal(CreateInput &input) {
	SetDefaultScope(input);
	CopyCommonKeys(input);
	CopySecret("tenant_id", input);
	CopySecret("client_id", input);
	CopySecret("client_secret", input);
	CopySecret("client_certificate_path", input);
	input.GetOutput().AddRedactedKey("client_secret");
	input.GetOutput().AddRedactedKey("client_certificate_path");
}

static void CreateAzureSecretFromAccessToken(CreateInput &input) {
	SetDefaultScope(input);
	CopyCommonKeys(input);
	CopySecret("access_token", input);
	input.GetOutput().AddRedactedKey("access_token");
}

static void AddCommonParameters(SecretFunction &function, const LogicalType &varchar) {
	// Azure common parameters
	function.AddNamedParameter("account_name", varchar);
	function.AddNamedParameter("endpoint", varchar);

	// Proxy parameters
	function.AddNamedParameter("http_proxy", varchar);
	function.AddNamedParameter("proxy_user_name", varchar);
	function.AddNamedParameter("proxy_password", varchar);
}

void CreateAzureSecretFunctions::Register(Extension &extension, Factory &factory) {
	auto varchar = factory.ParseType("VARCHAR");
	auto boolean = factory.ParseType("BOOLEAN");
	const char *type = "azure";

	// The connection string secret provider, which is the default one
	auto connection_string_function = SecretFunction::Create(factory);
	connection_string_function.SetType(type).SetProvider("config").SetDefault().SetCreateCallback(
	    CreateAzureSecretFromConfig);
	connection_string_function.AddNamedParameter("connection_string", varchar);
	AddCommonParameters(connection_string_function, varchar);
	extension.Register(connection_string_function);

	// The credential_chain secret provider
	auto cred_chain_function = SecretFunction::Create(factory);
	cred_chain_function.SetType(type)
	    .SetProvider("credential_chain")
	    .SetCreateCallback(CreateAzureSecretFromCredentialChain);
	cred_chain_function.AddNamedParameter("chain", varchar);
	cred_chain_function.AddNamedParameter("export_token", boolean);
	cred_chain_function.AddNamedParameter("token_scope", varchar);
	AddCommonParameters(cred_chain_function, varchar);
	extension.Register(cred_chain_function);

	// The managed identity secret provider
	auto managed_identity_function = SecretFunction::Create(factory);
	managed_identity_function.SetType(type)
	    .SetProvider("managed_identity")
	    .SetCreateCallback(CreateAzureSecretFromManagedIdentity);
	managed_identity_function.AddNamedParameter("client_id", varchar);
	managed_identity_function.AddNamedParameter("object_id", varchar);
	managed_identity_function.AddNamedParameter("resource_id", varchar);
	AddCommonParameters(managed_identity_function, varchar);
	extension.Register(managed_identity_function);

	// The service_principal secret provider
	auto service_principal_function = SecretFunction::Create(factory);
	service_principal_function.SetType(type)
	    .SetProvider("service_principal")
	    .SetCreateCallback(CreateAzureSecretFromServicePrincipal);
	service_principal_function.AddNamedParameter("tenant_id", varchar);
	service_principal_function.AddNamedParameter("client_id", varchar);
	service_principal_function.AddNamedParameter("client_secret", varchar);
	service_principal_function.AddNamedParameter("client_certificate_path", varchar);
	AddCommonParameters(service_principal_function, varchar);
	extension.Register(service_principal_function);

	// The access_token secret provider
	auto access_token_function = SecretFunction::Create(factory);
	access_token_function.SetType(type).SetProvider("access_token").SetCreateCallback(CreateAzureSecretFromAccessToken);
	access_token_function.AddNamedParameter("access_token", varchar);
	AddCommonParameters(access_token_function, varchar);
	extension.Register(access_token_function);
}

} // namespace duckdb_azure
