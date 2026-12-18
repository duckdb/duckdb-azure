#pragma once

#include "azure_parsed_url.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <azure/core/datetime.hpp>
#include <azure/core/etag.hpp>
#include <azure/storage/common/storage_common.hpp>
#include <azure/storage/common/storage_exception.hpp>
#include <cstdint>
#include <ctime>

namespace duckdb {

struct AzureOptions {
	// 8 MiB - Base block size, copies rclone's default for concurrent transfers
	// 4000 MiB - Azure doc'd max per Append/StageBlock
	static const idx_t WRITE_BLOCK_SIZE_DEFAULT = (idx_t)8 * 1024 * 1024;
	static const idx_t WRITE_BLOCK_SIZE_MAX = (idx_t)4000 * 1024 * 1024;

	int32_t read_transfer_concurrency = 5;
	int64_t read_transfer_chunk_size = (int64_t)8 * 1024 * 1024;
	idx_t read_buffer_size = (idx_t)8 * 1024 * 1024;
	idx_t write_block_size = WRITE_BLOCK_SIZE_DEFAULT;
	idx_t write_staged_blocks_per_commit = 0;
	// Range reads must return the version (ETag) seen at open; off with httpfs's `unsafe_disable_etag_checks`
	bool validate_etag = true;
};

class AzureContextState : public ClientContextState {
public:
	const AzureOptions options;

public:
	virtual bool IsValid() const;
	using ClientContextState::QueryEnd;
	void QueryEnd() override;
	//! Also removes this state from the connection's cache: it cannot be used after its query
	void QueryEnd(ClientContext &context) override;

	template <class TARGET>
	TARGET &As() {
		D_ASSERT(dynamic_cast<TARGET *>(this));
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &As() const {
		D_ASSERT(dynamic_cast<const TARGET *>(this));
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	explicit AzureContextState(const AzureOptions &options);

protected:
	bool is_valid;

public:
	//! The key of this state in the connection's registered_state; empty when it is not cached
	string cache_key;
};

class AzureStorageFileSystem;

class AzureFileHandle : public FileHandle {
public:
	virtual bool PostConstruct();

	bool IsRemoteLoaded() {
		return is_remote_loaded;
	}

	FileType GetType() {
		return file_type;
	}

protected:
	AzureFileHandle(AzureStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags, FileType file_type,
	                const AzureOptions &options);

public:
	FileOpenFlags flags;

	// File info
	bool is_remote_loaded;
	FileType file_type;
	idx_t length;
	timestamp_t last_modified;
	string etag;

	// Read buffer
	duckdb::unique_ptr<data_t[]> read_buffer;
	// Read info
	idx_t buffer_available;
	idx_t buffer_idx;
	idx_t file_offset;
	idx_t buffer_start;
	idx_t buffer_end;

	const AzureOptions options;
};

class AzureStorageFileSystem : public FileSystem {
public:
	// FS methods
	duckdb::unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener = nullptr) override;

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	bool CanSeek() override {
		return true;
	}
	bool OnDiskFile(FileHandle &handle) override {
		return false;
	}
	bool IsPipe(const string &filename, optional_ptr<FileOpener> opener = nullptr) override {
		return false;
	}
	int64_t GetFileSize(FileHandle &handle) override;
	timestamp_t GetLastModifiedTime(FileHandle &handle) override;
	string GetVersionTag(FileHandle &handle) override;
	void Seek(FileHandle &handle, idx_t location) override;
	idx_t SeekPosition(FileHandle &handle) override;

	bool LoadFileInfo(AzureFileHandle &handle);

	string PathSeparator(const string &path) override {
		return "/";
	}

protected:
	unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &info, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener) override;

	bool SupportsOpenFileExtended() const override {
		return true;
	}

	virtual duckdb::unique_ptr<AzureFileHandle> CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
	                                                         optional_ptr<FileOpener> opener) = 0;
	virtual void ReadRange(AzureFileHandle &handle, idx_t file_offset, char *buffer_out, idx_t buffer_out_len) = 0;

	virtual const string &GetContextPrefix() const = 0;
	shared_ptr<AzureContextState> GetOrCreateStorageContext(optional_ptr<FileOpener> opener, const string &path,
	                                                        const AzureParsedUrl &parsed_url);
	virtual shared_ptr<AzureContextState> CreateStorageContext(optional_ptr<FileOpener> opener, const string &path,
	                                                           const AzureParsedUrl &parsed_url) = 0;

	// Loads the remote metadata, creating or truncating the file if the open flags ask for it. Returns false only
	// when EXCLUSIVE_CREATE | NULL_IF_EXISTS is set and the file already exists (OpenFile then returns nullptr).
	virtual bool LoadRemoteFileInfo(AzureFileHandle &handle) = 0;
	// Exclusive create (EXCLUSIVE_CREATE with FILE_CREATE or FILE_CREATE_NEW, for writing): one conditional create
	static bool WantsExclusiveCreate(const FileOpenFlags &flags);
	// Whether a conditional create (If-None-Match: *) failed because the path already exists
	static bool IsAlreadyExists(const Azure::Storage::StorageException &e);
	// An exclusive create stores a fresh token under this metadata key. If the SDK retries a create whose answer was
	// lost, the retry fails with "already exists"; the token tells our own earlier create apart from another
	// creator's.
	static const string EXCLUSIVE_CREATE_TOKEN_KEY;
	static string NewExclusiveCreateToken();
	static bool HasExclusiveCreateToken(const Azure::Storage::Metadata &metadata, const string &token);
	// A range read must return the version seen at open. DownloadTo takes no access conditions; it pins the chunks
	// after the first to the first one's ETag. So check the ETag it returns against the one seen at open (unless the
	// handle has none, or httpfs's unsafe_disable_etag_checks is set), and throw if they differ.
	static void ValidateReadVersion(const AzureFileHandle &handle, const Azure::ETag &response_etag);
	// Throws the same error if a read failed with 412: the file changed between the chunks of one DownloadTo
	static void ThrowIfReadConditionFailed(const AzureFileHandle &handle, const Azure::Storage::StorageException &e);
	static AzureOptions ParseAzureOptions(optional_ptr<FileOpener> opener);
	// The path with a trailing '/': the spelling of a directory, for listings and secret lookups (see LookupSecret)
	static string AsDirectoryPath(const string &path);

public:
	static timestamp_t ToTimestamp(const Azure::DateTime &dt);
	static string StripETagQuotes(string etag);
	static bool MatchGlob(vector<string>::const_iterator key, vector<string>::const_iterator key_end,
	                      vector<string>::const_iterator pattern, vector<string>::const_iterator pattern_end);
};

} // namespace duckdb
