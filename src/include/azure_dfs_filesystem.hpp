#pragma once

#include "azure_filesystem.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>
#include <string>
#include <vector>

namespace duckdb {

class AzureDfsContextState : public AzureContextState {
public:
	AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client, const AzureOptions &options);
	Azure::Storage::Files::DataLake::DataLakeFileSystemClient
	GetDfsFileSystemClient(const std::string &file_system_name) const;

private:
	Azure::Storage::Files::DataLake::DataLakeServiceClient service_client;
};

class AzureDfsStorageFileSystem;

class AzureDfsStorageFileHandle : public AzureFileHandle {
public:
	AzureDfsStorageFileHandle(AzureDfsStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
	                          const AzureOptions &options, AzureMetadataCacheHandle metadata_cache,
	                          Azure::Storage::Files::DataLake::DataLakeFileClient client);
	~AzureDfsStorageFileHandle() override = default;

	void StageWriteBuffer();
	void Sync(bool close = false);
	void Close() override;

public:
	Azure::Storage::Files::DataLake::DataLakeFileClient file_client;
	duckdb::unique_ptr<data_t[]> write_buffer;
	idx_t write_buffer_offset = 0;
	// Bytes sent to Append (staged on server, committed or not): always <= file_offset,
	// with file_offset - staged_offset == write_buffer_offset.
	idx_t staged_offset = 0;
	uint32_t staged_block_count = 0;
	uint32_t committed_block_count = 0;
};

class AzureDfsStorageFileSystem : public AzureStorageFileSystem {
public:
	explicit AzureDfsStorageFileSystem(shared_ptr<AzureMetadataCache> metadata_cache);

	vector<OpenFileInfo> Glob(const string &path, FileOpener *opener = nullptr) override;
	bool ListFilesExtended(const string &path_in, const std::function<void(OpenFileInfo &info)> &callback,
	                       optional_ptr<FileOpener> opener) override;
	bool SupportsListFilesExtended() const override {
		return true;
	}

	bool CanHandleFile(const string &fpath) override;
	void CreateDirectory(const string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	bool DirectoryExists(const string &filename, optional_ptr<FileOpener> opener) override;
	bool FileExists(const string &filename, optional_ptr<FileOpener> opener) override;
	string GetName() const override {
		return "AzureDfsStorageFileSystem";
	}

	// From AzureFilesystem
	bool LoadRemoteFileInfo(AzureFileHandle &handle) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void FileSync(FileHandle &handle) override;

	void RemoveFile(const string &filename, optional_ptr<FileOpener> opener) override;
	virtual bool TryRemoveFile(const string &filename, optional_ptr<FileOpener> opener) override;

public:
	static const string SCHEME;
	static const string PATH_PREFIX;
	static const string UNSECURE_SCHEME;
	static const string UNSECURE_PATH_PREFIX;

protected:
	// From AzureFilesystem
	const string &GetContextPrefix() const override {
		return PATH_PREFIX;
	}
	shared_ptr<AzureContextState> CreateStorageContext(optional_ptr<FileOpener> opener, const string &path,
	                                                   const AzureParsedUrl &parsed_url) override;
	unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
	                                         optional_ptr<FileOpener> opener) override;
	// As CreateHandle, with the secret looked up for secret_path instead of info.path
	unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
	                                         optional_ptr<FileOpener> opener, const string &secret_path);

	void ReadRange(AzureFileHandle &handle, idx_t file_offset, char *buffer_out, idx_t buffer_out_len) override;
};

} // namespace duckdb
