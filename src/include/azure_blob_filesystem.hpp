#pragma once

#include "azure_filesystem.hpp"
#include "azure_parsed_url.hpp"

#include <azure/storage/blobs/blob_client.hpp>
#include <azure/storage/blobs/blob_service_client.hpp>
#include <azure/storage/blobs/block_blob_client.hpp>
#include <string>

namespace duckdb_azure {

class AzureBlobContextState : public AzureStorageContext {
public:
	AzureBlobContextState(Azure::Storage::Blobs::BlobServiceClient client, const AzureOptions &options);
	Azure::Storage::Blobs::BlobContainerClient GetBlobContainerClient(const std::string &blobContainerName) const;
	~AzureBlobContextState() override = default;

private:
	Azure::Storage::Blobs::BlobServiceClient service_client;
};

class AzureBlobStorageFileSystem;

class AzureBlobStorageFile : public AzureFile {
public:
	AzureBlobStorageFile(AzureBlobStorageFileSystem &fs, std::string path, const std::vector<cxx::FileFlags> &flags,
	                     const AzureOptions &options, Azure::Storage::Blobs::BlockBlobClient blob_client);

	void Sync() override;
	void Close() override;

protected:
	void ReadRange(idx_t file_offset, char *buffer_out, idx_t buffer_out_len) override;
	void StageWriteBuffer() override;

public:
	Azure::Storage::Blobs::BlockBlobClient blob_client;
	size_t committed_block_count = 0; // maintain position while open; only used if Sync() called before Close()
};

class AzureBlobStorageFileSystem : public AzureStorageFileSystem {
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
	static const std::string SHORT_SCHEME;

	static const std::string PATH_PREFIX;
	static const std::string SHORT_PATH_PREFIX;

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
