#pragma once

#include <optional>
#include <string>

#include <azure/storage/blobs/blob_service_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>

#include "azure_filesystem.hpp"
#include "azure_parsed_url.hpp"

namespace duckdb_azure {

Azure::Storage::Blobs::BlobServiceClient ConnectToBlobStorageAccount(duckdb::cxx::Context &context,
                                                                     const std::string &path,
                                                                     const AzureParsedUrl &azure_parsed_url);

Azure::Storage::Files::DataLake::DataLakeServiceClient
ConnectToDfsStorageAccount(duckdb::cxx::Context &context, const std::string &path,
                           const AzureParsedUrl &azure_parsed_url);

// Scopes match by prefix, and the path is used as given: a directory operation passes its path with a trailing '/',
// so that a secret scoped to '<dir>/' covers the directory itself, while a file operation on '<dir>' looks up '<dir>'.
std::optional<duckdb::cxx::Secret> LookupSecret(duckdb::cxx::Context &context, const std::string &path);

struct AzureAccessToken {
	std::string token;
	int64_t expiration_epoch_ms = 0;
};

//! Mint a bearer token for `token_scope` from the credential chain configured in a credential_chain secret
AzureAccessToken FetchAzureAccessToken(duckdb::cxx::Context &context, const duckdb::cxx::Secret &secret,
                                       const std::string &token_scope);
} // namespace duckdb_azure
