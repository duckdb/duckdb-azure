#pragma once

#include "duckdb_cpp.hpp"

namespace duckdb_azure {

struct CreateAzureSecretFunctions {
public:
	//! Registers the secret type of the extension and its providers
	static void Register(duckdb::cxx::Extension &extension, duckdb::cxx::Factory &factory);
};

} // namespace duckdb_azure
