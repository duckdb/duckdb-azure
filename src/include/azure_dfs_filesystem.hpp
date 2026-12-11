#pragma once

#include "azure_filesystem.hpp"
#include "azure_parsed_url.hpp"

#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>
#include <string>

namespace duckdb_azure {

class AzureDfsContextState : public AzureStorageContext {
public:
	AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client, const AzureOptions &options);
	Azure::Storage::Files::DataLake::DataLakeFileSystemClient
	GetDfsFileSystemClient(const std::string &file_system_name) const;
	~AzureDfsContextState() override = default;

private:
	Azure::Storage::Files::DataLake::DataLakeServiceClient service_client;
};

class AzureDfsStorageFileSystem;

class AzureDfsStorageFile : public AzureFile {
public:
	AzureDfsStorageFile(AzureDfsStorageFileSystem &fs, std::string path, const std::vector<cxx::FileFlags> &flags,
	                    const AzureOptions &options, Azure::Storage::Files::DataLake::DataLakeFileClient client);

	void Sync() override {
		Sync(false);
	}
	void Close() override {
		Sync(true);
	}

protected:
	void ReadRange(idx_t file_offset, char *buffer_out, idx_t buffer_out_len) override;
	void StageWriteBuffer() override;

private:
	void Sync(bool close);

public:
	Azure::Storage::Files::DataLake::DataLakeFileClient file_client;
	size_t committed_block_count = 0;
	idx_t staged_offset = 0;
};

class AzureDfsStorageFileSystem : public AzureStorageFileSystem {
public:
	void Register(cxx::Extension &extension) override;

	std::unique_ptr<cxx::VirtualFile> Open(OpenInput &input) override;
	bool Stat(Info &info, std::string_view path, cxx::FileMetadata &metadata) override;
	void List(Info &info, std::string_view path, cxx::FileListing &listing) override;
	void Glob(Info &info, std::string_view pattern, cxx::FileListing &listing) override;
	void RemoveFile(Info &info, std::string_view path) override;
	void CreateDirectory(Info &info, std::string_view path) override;

	void LoadRemoteFileInfo(AzureFile &file) override;

public:
	static const std::string SCHEME;
	static const std::string UNSECURE_SCHEME;

	static const std::string PATH_PREFIX;
	static const std::string UNSECURE_PATH_PREFIX;

protected:
	//! What a path is. For a file only, the path is looked up as given and a directory is not looked for.
	bool StatPath(Info &info, std::string_view path, cxx::FileMetadata &metadata, bool files_only);
	const std::string &GetContextPrefix() const override {
		return PATH_PREFIX;
	}
	std::shared_ptr<AzureStorageContext> CreateStorageContext(cxx::Context &context, const std::string &path,
	                                                          const AzureParsedUrl &parsed_url) override;
};

} // namespace duckdb_azure
