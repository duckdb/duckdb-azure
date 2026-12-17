#pragma once

#include "azure_filesystem.hpp"
#include "azure_parsed_url.hpp"
#include "duckdb.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <azure/storage/blobs/blob_client.hpp>
#include <azure/storage/blobs/blob_service_client.hpp>
#include <azure/storage/blobs/block_blob_client.hpp>
#include <string>

namespace duckdb {

class AzureBlobContextState : public AzureContextState {
public:
	AzureBlobContextState(Azure::Storage::Blobs::BlobServiceClient client, const AzureOptions &options);
	Azure::Storage::Blobs::BlobContainerClient GetBlobContainerClient(const std::string &blobContainerName) const;
	~AzureBlobContextState() override = default;

private:
	Azure::Storage::Blobs::BlobServiceClient service_client;
};

class AzureBlobStorageFileSystem;

class AzureBlobStorageFileHandle : public AzureFileHandle {
public:
	AzureBlobStorageFileHandle(AzureBlobStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
	                           const AzureOptions &options, Azure::Storage::Blobs::BlockBlobClient blob_client);
	~AzureBlobStorageFileHandle() override = default;

	void StageWriteBuffer();
	void Sync();
	void Close() override;

public:
	Azure::Storage::Blobs::BlockBlobClient blob_client;
	size_t committed_block_count = 0; // maintain position while open; only used if Sync() called before Close()
	uint32_t staged_block_count = 0;
	duckdb::unique_ptr<data_t[]> write_buffer;
	idx_t write_buffer_offset = 0;
};

class AzureBlobStorageFileSystem : public AzureStorageFileSystem {
public:
	vector<OpenFileInfo> Glob(Context &context, const string &path) override;
	bool ListFilesExtended(Context &context, const string &directory,
	                       const std::function<void(OpenFileInfo &info)> &callback) override;

	bool SupportsListFilesExtended() const override {
		return true;
	}

	// FS methods
	bool CanHandleFile(const string &fpath) override;
	void CreateDirectory(Context &context, const string &directory) override {
	}
	bool DirectoryExists(Context &context, const string &dirname) override;
	bool FileExists(Context &context, const string &filename) override;
	string GetName() const override {
		return "AzureBlobStorageFileSystem";
	}

	// From AzureFilesystem
	bool LoadRemoteFileInfo(AzureFileHandle &handle) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void FileSync(FileHandle &handle) override;

	void RemoveFile(Context &context, const string &filename) override;
	virtual bool TryRemoveFile(Context &context, const string &filename) override;

public:
	static const string SCHEME;
	static const string SHORT_SCHEME;

	static const string PATH_PREFIX;
	static const string SHORT_PATH_PREFIX;

protected:
	// From AzureFilesystem
	const string &GetContextPrefix() const override {
		return PATH_PREFIX;
	}
	shared_ptr<AzureContextState> CreateStorageContext(Context &context, const string &path,
	                                                   const AzureParsedUrl &parsed_url) override;
	unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags, Context &context) override;

	void ReadRange(AzureFileHandle &handle, idx_t file_offset, char *buffer_out, idx_t buffer_out_len) override;
};

} // namespace duckdb
