#pragma once

#include "azure_parsed_url.hpp"
#include "duckdb_cpp.hpp"

#include <azure/core/datetime.hpp>
#include <azure/core/context.hpp>
#include <azure/storage/common/storage_common.hpp>
#include <azure/storage/common/storage_exception.hpp>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <ostream>
#include <string>
#include <unordered_map>
#include <vector>

namespace duckdb_azure {

namespace cxx = duckdb::cxx;
using cxx::idx_t;

//! printf-style formatting, for error messages
std::string Format(const char *format, ...);

//! Whether a string matches a glob pattern: `*`, `?`, `[...]`, with `\\` to escape
bool GlobMatch(const std::string &string, const std::string &pattern);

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
};

//! The value of a setting, or nothing when it is not a setting, NULL or not set
std::optional<cxx::Value> TryGetSetting(const cxx::Context &context, std::string_view name);
//! The text of a setting, empty when it is not set
std::string GetSettingText(const cxx::Context &context, std::string_view name);

//! Looks up the platform and source id of the engine for the user agent, from SQL; once, when the extension loads
void InitializeEngineIdentity(cxx::Context &context);
//! The user agent of DuckDB's own requests: version, platform, `duckdb_api`, `custom_user_agent` and source id
std::string DuckDBUserAgent(const cxx::Context &context);

//! The counters behind `azure_http_stats`
struct AzureHttpStats {
	std::atomic<idx_t> head_count {0};
	std::atomic<idx_t> get_count {0};
	std::atomic<idx_t> put_count {0};
	std::atomic<idx_t> post_count {0};
	std::atomic<idx_t> total_bytes_received {0};
	std::atomic<idx_t> total_bytes_sent {0};

	void Reset();
	bool IsEmpty() const;
	void WriteProfilingInformation(std::ostream &ss) const;
};

//! One HTTP request the SDK made, kept until the callback that made it writes it to DuckDB's log
struct AzureHttpLogRecord {
	std::string method;
	std::string url;
	int64_t start_micros = 0;
	int64_t duration_ms = 0;
	std::vector<std::pair<std::string, std::string>> request_headers;
	bool has_response = false;
	int status = 0;
	std::string reason;
	std::vector<std::pair<std::string, std::string>> response_headers;
};

//! The requests waiting to be logged. The SDK sends some of them from threads of its own, which have no DuckDB
//! context, so the callback that made the requests writes them to the log before it returns.
class AzureHttpLog {
public:
	void Add(AzureHttpLogRecord record);
	//! Writes everything recorded so far to the log of the context
	void Flush(cxx::Context &context);

private:
	static constexpr idx_t MAX_QUEUED = 100000;
	std::mutex lock;
	std::vector<AzureHttpLogRecord> records;
};

//! Writes the requests of a callback to the log when it returns, also when it throws
class AzureHttpLogScope {
public:
	AzureHttpLogScope(cxx::VirtualFileSystem::Info &info, std::shared_ptr<AzureHttpLog> log);
	~AzureHttpLogScope();

private:
	cxx::Context *context;
	std::shared_ptr<AzureHttpLog> log;
};

//! A client of a storage account, kept for the duration of a query
class AzureStorageContext {
public:
	virtual ~AzureStorageContext() = default;

	template <class TARGET>
	TARGET &As() {
		return static_cast<TARGET &>(*this);
	}

public:
	const AzureOptions options;

protected:
	explicit AzureStorageContext(const AzureOptions &options) : options(options) {
	}
};

//! What the extension keeps on a connection: the clients of the storage accounts that were used by the running
//! query, the HTTP statistics, and the HTTP requests waiting to be logged.
class AzureConnectionState : public cxx::ContextState {
public:
	static AzureConnectionState &Get(cxx::Context &context);

	//! The client under the key, or null if there is none
	std::shared_ptr<AzureStorageContext> FindStorageContext(const std::string &key);
	//! Returns how many clients are kept after adding this one
	idx_t AddStorageContext(const std::string &key, std::shared_ptr<AzureStorageContext> storage_context);
	//! The statistics, which are included in the profile from now on
	std::shared_ptr<AzureHttpStats> EnableHttpStats();
	std::shared_ptr<AzureHttpLog> GetHttpLog() const {
		return http_log;
	}

	void OnQueryEnd(cxx::Context &context, std::optional<std::string_view> error) override;
	void OnProfile(ProfileWriter &writer) override;

private:
	std::mutex lock;
	std::unordered_map<std::string, std::shared_ptr<AzureStorageContext>> storage_contexts;
	std::shared_ptr<AzureHttpStats> http_stats;
	std::shared_ptr<AzureHttpLog> http_log = std::make_shared<AzureHttpLog>();
};

class AzureStorageFileSystem;

//! An open file. What the file callbacks of the virtual file systems receive.
class AzureFile : public cxx::VirtualFile {
public:
	AzureFile(AzureStorageFileSystem &fs, std::string path, const std::vector<cxx::FileFlags> &flags,
	          const AzureOptions &options);

	//! Fetches the remote metadata, creating or truncating the file if the open flags ask for it
	void Load();
	virtual void Sync() = 0;
	//! Commits what was written
	virtual void Close() = 0;

	idx_t ReadAt(void *buffer, idx_t size, idx_t location);
	//! Buffers the data in blocks, staging each full block; writes must be sequential
	idx_t WriteAt(const void *buffer, idx_t size, idx_t location);

	bool IsRemoteLoaded() const {
		return is_remote_loaded;
	}
	bool OpenForReading() const {
		return read;
	}
	bool OpenForWriting() const {
		return write;
	}

protected:
	virtual void ReadRange(idx_t file_offset, char *buffer_out, idx_t buffer_out_len) = 0;
	//! Sends the write buffer to Azure as one block, which becomes visible on Sync
	virtual void StageWriteBuffer() = 0;

public:
	AzureStorageFileSystem &fs;
	std::string path;
	//! Where the requests of the file's client are recorded
	std::shared_ptr<AzureHttpLog> http_log;

	// Open flags
	bool read = false;
	bool write = false;
	bool create_if_not_exists = false;
	bool overwrite_existing = false;
	bool exclusive_create = false;
	bool parallel_access = false;
	//! The caller takes a missing file as no file
	bool null_if_not_exists = false;

	// File info
	bool is_remote_loaded = false;
	cxx::FileType file_type = cxx::FileType::INVALID;
	idx_t length = 0;
	int64_t last_modified = 0;
	std::string etag;

	// Write buffer
	std::unique_ptr<uint8_t[]> write_buffer;
	idx_t write_buffer_offset = 0;
	idx_t write_offset = 0;
	uint32_t staged_block_count = 0;

	// Read buffer
	std::unique_ptr<uint8_t[]> read_buffer;
	idx_t buffer_available = 0;
	idx_t buffer_idx = 0;
	idx_t file_offset = 0;
	idx_t buffer_start = 0;
	idx_t buffer_end = 0;

	const AzureOptions options;
};

//! One of the file systems of the extension, the way to a kind of storage: Blob or Data Lake.
class AzureStorageFileSystem : public std::enable_shared_from_this<AzureStorageFileSystem> {
public:
	using Info = cxx::VirtualFileSystem::Info;
	using OpenInput = cxx::VirtualFileSystem::OpenInput;

	virtual ~AzureStorageFileSystem() = default;

	//! Registers the file system with the paths it claims
	virtual void Register(cxx::Extension &extension) = 0;

	// File system callbacks
	virtual std::unique_ptr<cxx::VirtualFile> Open(OpenInput &input) = 0;
	virtual bool Stat(Info &info, std::string_view path, cxx::FileMetadata &metadata) = 0;
	virtual void List(Info &info, std::string_view path, cxx::FileListing &listing) = 0;
	virtual void Glob(Info &info, std::string_view pattern, cxx::FileListing &listing) = 0;
	virtual void RemoveFile(Info &info, std::string_view path) = 0;
	virtual void CreateDirectory(Info &info, std::string_view path) = 0;

	//! Loads the remote metadata of the file, creating or truncating it if the open flags ask for it
	virtual void LoadRemoteFileInfo(AzureFile &file) = 0;

protected:
	//! Gets the client for the storage account of a path, creating it if the connection has none yet
	std::shared_ptr<AzureStorageContext> GetOrCreateStorageContext(cxx::Context &context, const std::string &path,
	                                                               const AzureParsedUrl &parsed_url);
	virtual std::shared_ptr<AzureStorageContext> CreateStorageContext(cxx::Context &context, const std::string &path,
	                                                                  const AzureParsedUrl &parsed_url) = 0;
	virtual const std::string &GetContextPrefix() const = 0;
	//! The context of a callback, which is all a request needs
	static cxx::Context &RequireContext(Info &info, const char *operation);

	//! Exclusive create (EXCLUSIVE_CREATE with FILE_CREATE or FILE_CREATE_NEW, for writing): one conditional create
	static bool WantsExclusiveCreate(const AzureFile &file);
	//! Whether a conditional create (If-None-Match: *) failed because the path already exists
	static bool IsAlreadyExists(const Azure::Storage::StorageException &e);
	//! An exclusive create stores a fresh token under this metadata key. If the SDK retries a create whose answer was
	//! lost, the retry fails with "already exists"; the token tells our own earlier create apart from another
	//! creator's.
	static const std::string EXCLUSIVE_CREATE_TOKEN_KEY;
	static std::string NewExclusiveCreateToken();
	static bool HasExclusiveCreateToken(const Azure::Storage::Metadata &metadata, const std::string &token);
	static AzureOptions ParseAzureOptions(const cxx::Context &context);
	//! The path with a trailing '/': the spelling of a directory, for listings and secret lookups (see LookupSecret)
	static std::string AsDirectoryPath(const std::string &path);
	//! Parses the URL of something that may be a directory, which can be spelled without the final '/'
	static AzureParsedUrl ParseStatUrl(const std::string &path);

	//! The paths to look secrets up by when finding out what a path is: the directory spelling first when it has a
	//! secret of its own, because a path that is a directory is covered by the secret of '<dir>/'
	static std::vector<std::string> StatSecretPaths(cxx::Context &context, const std::string &path);

public:
	//! Fills in what a listing knows about a file
	static void AddListingEntry(cxx::FileListing &listing, const std::string &path, cxx::FileType type,
	                            std::optional<idx_t> size, int64_t last_modified, const std::string &etag);
	static void SetMetadata(cxx::FileMetadata &metadata, std::optional<idx_t> size, int64_t last_modified,
	                        const std::string &etag);

	//! What the service said was wrong: a response to a HEAD has no body, which leaves the message empty
	static std::string DescribeStorageError(const Azure::Storage::StorageException &e);
	static int64_t ToTimestamp(const Azure::DateTime &dt);
	static std::string StripETagQuotes(std::string etag);
	static bool MatchGlob(std::vector<std::string>::const_iterator key,
	                      std::vector<std::string>::const_iterator key_end,
	                      std::vector<std::string>::const_iterator pattern,
	                      std::vector<std::string>::const_iterator pattern_end);

	//! Registers the callbacks of the file system, which get it as their user data
	void RegisterCallbacks(cxx::VirtualFileSystem &vfs, cxx::Extension &extension);
};

//! The file system the callbacks of a virtual file system were registered for
struct AzureFileSystemRef {
	std::shared_ptr<AzureStorageFileSystem> fs;
};

} // namespace duckdb_azure
