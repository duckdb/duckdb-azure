#include "azure_filesystem.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"

#include <azure/storage/common/storage_exception.hpp>

#include "azure_storage_account_client.hpp"

namespace duckdb {

AzureContextState::AzureContextState(const AzureOptions &options) : options(options), is_valid(true) {
}

bool AzureContextState::IsValid() const {
	return is_valid;
}

void AzureContextState::QueryEnd() {
	is_valid = false;
}

void AzureContextState::QueryEnd(ClientContext &context) {
	QueryEnd();
	if (cache_key.empty()) {
		return;
	}
	// Remove only this entry, not a newer one under the same key
	auto &registered_state = *context.registered_state;
	if (registered_state.Get<AzureContextState>(cache_key).get() == this) {
		registered_state.Remove(cache_key);
	}
}

AzureFileHandle::AzureFileHandle(AzureStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
                                 FileType file_type, const AzureOptions &options)
    : FileHandle(fs, info.path, flags), flags(flags),
      // File info
      is_remote_loaded(false), file_type(file_type), length(0), last_modified(0),
      // Read info
      buffer_available(0), buffer_idx(0), file_offset(0), buffer_start(0), buffer_end(0),
      // Options
      options(options) {
	if (!flags.RequireParallelAccess() && !flags.DirectIO()) {
		read_buffer = duckdb::unique_ptr<data_t[]>(new data_t[options.read_buffer_size]);
	}

	// Set metadata of file when available, it avoids to invoke to the storage to get them.
	if (info.extended_info) {
		auto &opts = info.extended_info->options;
		auto entry1 = opts.find("file_size");
		if (entry1 != opts.end()) {
			length = entry1->second.GetValue<uint64_t>();
		}
		auto entry2 = opts.find("last_modified");
		if (entry2 != opts.end()) {
			last_modified = entry2->second.GetValue<timestamp_t>();
		}
		auto entry3 = opts.find("etag");
		if (entry3 != opts.end()) {
			etag = StringValue::Get(entry3->second);
		}
		// When glob supplied the full metadata triplet for a read, skip the HEAD (GetProperties) on open.
		// Exclude trailing-slash paths: those follow the S3/Azure "foo/" dir-marker convention and must
		// still be resolved to FILE_TYPE_DIR by LoadRemoteFileInfo rather than pre-typed as a regular file.
		const bool have_all = entry1 != opts.end() && entry2 != opts.end() && entry3 != opts.end();
		const bool looks_like_dir = !info.path.empty() && info.path.back() == '/';
		if (have_all && !looks_like_dir && flags.OpenForReading() && !flags.OpenForWriting()) {
			file_type = FileType::FILE_TYPE_REGULAR;
			is_remote_loaded = true;
		}
	}
}

bool AzureStorageFileSystem::WantsExclusiveCreate(const FileOpenFlags &flags) {
	return flags.ExclusiveCreate() && flags.OpenForWriting() &&
	       (flags.CreateFileIfNotExists() || flags.OverwriteExistingFile());
}

bool AzureStorageFileSystem::IsAlreadyExists(const Azure::Storage::StorageException &e) {
	// Azure answers a create with If-None-Match: * on an existing path with 409 BlobAlreadyExists (Blob) or
	// 409 PathAlreadyExists (DFS). The request carries no other precondition, so a 412 (ConditionNotMet, or
	// LeaseIdMissing on a leased blob) also means that the path exists.
	const auto status = int(e.StatusCode);
	return status == 412 ||
	       (status == 409 && (e.ErrorCode == "BlobAlreadyExists" || e.ErrorCode == "PathAlreadyExists"));
}

const string AzureStorageFileSystem::EXCLUSIVE_CREATE_TOKEN_KEY = "duckdb_exclusive_create";

string AzureStorageFileSystem::NewExclusiveCreateToken() {
	return UUID::ToString(UUID::GenerateRandomUUID());
}

bool AzureStorageFileSystem::HasExclusiveCreateToken(const Azure::Storage::Metadata &metadata, const string &token) {
	auto it = metadata.find(EXCLUSIVE_CREATE_TOKEN_KEY); // NOTE: Metadata is case-insensitive
	return it != metadata.end() && it->second == token;
}

bool AzureFileHandle::PostConstruct() {
	return static_cast<AzureStorageFileSystem &>(file_system).LoadFileInfo(*this);
}

bool AzureStorageFileSystem::LoadFileInfo(AzureFileHandle &handle) {
	try {
		if (!LoadRemoteFileInfo(handle)) {
			return false;
		}
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && handle.flags.ReturnNullIfNotExists()) {
			return false;
		}
		throw IOException(
		    "AzureStorageFileSystem open file '%s' failed with code '%s', Reason Phrase: '%s', Message: '%s'",
		    handle.path, e.ErrorCode, e.ReasonPhrase, e.Message);
	} catch (const IOException &e) {
		throw;
	} catch (const std::exception &e) {
		throw IOException("AzureStorageFileSystem could not open file: '%s', unknown error occurred, this could mean "
		                  "the credentials used were wrong. Original error message: '%s' ",
		                  handle.path, e.what());
	}
	return true;
}

unique_ptr<FileHandle> AzureStorageFileSystem::OpenFileExtended(const OpenFileInfo &info, FileOpenFlags flags,
                                                                optional_ptr<FileOpener> opener) {
	auto handle = CreateHandle(info, flags, opener);
	if (handle && opener) {
		handle->TryAddLogger(*opener);
		DUCKDB_LOG_FILE_SYSTEM_OPEN((*handle));
	}
	return std::move(handle);
}

unique_ptr<FileHandle> AzureStorageFileSystem::OpenFile(const string &path, FileOpenFlags flags,
                                                        optional_ptr<FileOpener> opener) {
	return OpenFileExtended(OpenFileInfo(path), flags, opener);
}

int64_t AzureStorageFileSystem::GetFileSize(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.length;
}

timestamp_t AzureStorageFileSystem::GetLastModifiedTime(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.last_modified;
}

string AzureStorageFileSystem::GetVersionTag(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.etag;
}

void AzureStorageFileSystem::Seek(FileHandle &handle, idx_t location) {
	auto &sfh = handle.Cast<AzureFileHandle>();
	sfh.file_offset = location;
}

idx_t AzureStorageFileSystem::SeekPosition(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.file_offset;
}

// TODO: this code is identical to HTTPFS, look into unifying it
void AzureStorageFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	auto &hfh = handle.Cast<AzureFileHandle>();

	idx_t to_read = nr_bytes;
	idx_t buffer_offset = 0;

	// Don't buffer when DirectIO is set.
	if (hfh.flags.DirectIO() || hfh.flags.RequireParallelAccess()) {
		if (to_read == 0) {
			DUCKDB_LOG_FILE_SYSTEM_READ(handle, nr_bytes, location);
			return;
		}
		ReadRange(hfh, location, (char *)buffer, to_read);
		hfh.buffer_available = 0;
		hfh.buffer_idx = 0;
		hfh.file_offset = location + nr_bytes;
		DUCKDB_LOG_FILE_SYSTEM_READ(handle, nr_bytes, location);
		return;
	}

	if (location >= hfh.buffer_start && location < hfh.buffer_end) {
		hfh.file_offset = location;
		hfh.buffer_idx = location - hfh.buffer_start;
		hfh.buffer_available = (hfh.buffer_end - hfh.buffer_start) - hfh.buffer_idx;
	} else {
		// reset buffer
		hfh.buffer_available = 0;
		hfh.buffer_idx = 0;
		hfh.file_offset = location;
	}
	while (to_read > 0) {
		auto buffer_read_len = MinValue<idx_t>(hfh.buffer_available, to_read);
		if (buffer_read_len > 0) {
			D_ASSERT(hfh.buffer_start + hfh.buffer_idx + buffer_read_len <= hfh.buffer_end);
			memcpy((char *)buffer + buffer_offset, hfh.read_buffer.get() + hfh.buffer_idx, buffer_read_len);

			buffer_offset += buffer_read_len;
			to_read -= buffer_read_len;

			hfh.buffer_idx += buffer_read_len;
			hfh.buffer_available -= buffer_read_len;
			hfh.file_offset += buffer_read_len;
		}

		if (to_read > 0 && hfh.buffer_available == 0) {
			auto new_buffer_available = MinValue<idx_t>(hfh.options.read_buffer_size, hfh.length - hfh.file_offset);

			// Bypass buffer if we read more than buffer size
			if (to_read > new_buffer_available) {
				ReadRange(hfh, location + buffer_offset, (char *)buffer + buffer_offset, to_read);
				hfh.buffer_available = 0;
				hfh.buffer_idx = 0;
				hfh.file_offset += to_read;
				break;
			} else {
				ReadRange(hfh, hfh.file_offset, (char *)hfh.read_buffer.get(), new_buffer_available);
				hfh.buffer_available = new_buffer_available;
				hfh.buffer_idx = 0;
				hfh.buffer_start = hfh.file_offset;
				hfh.buffer_end = hfh.buffer_start + new_buffer_available;
			}
		}
	}
	DUCKDB_LOG_FILE_SYSTEM_READ(handle, nr_bytes, location);
}

int64_t AzureStorageFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &hfh = handle.Cast<AzureFileHandle>();
	idx_t max_read = hfh.length - hfh.file_offset;
	nr_bytes = MinValue<idx_t>(max_read, nr_bytes);
	Read(handle, buffer, nr_bytes, hfh.file_offset);
	// LOG handled in Read()
	return nr_bytes;
}

static string GetContextKeyPath(SecretMatch &secret_match, const AzureParsedUrl &parsed) {
	// The account part of the context key: {storage_account}.{endpoint}, or whichever of the two is known.
	// Taken from the URL when it is fully qualified, else from the secret; "" when neither is known.
	string account;
	string endpoint;

	if (parsed.is_fully_qualified) {
		account = parsed.storage_account_name;
		endpoint = parsed.endpoint;
	} else {
		// no storage account? map it from the secret if possible
		if (secret_match.HasMatch()) {
			const auto &secret = dynamic_cast<const KeyValueSecret &>(secret_match.GetSecret());

			const auto account_from_secret = secret.TryGetValue("account_name", false);
			if (!account_from_secret.IsNull()) {
				account = account_from_secret.ToString();
			}
			const auto endpoint_from_secret = secret.TryGetValue("endpoint", false);
			if (!endpoint_from_secret.IsNull()) {
				endpoint = endpoint_from_secret.ToString();
			}
		}
	}

	// build key from account and/or endpoint, ow return ""
	const auto has_account = !account.empty();
	const auto has_endpoint = !endpoint.empty();
	if (!has_account && !has_endpoint) {
		return "";
	}
	if (has_account && has_endpoint) {
		return account + "." + endpoint;
	}
	return has_account ? account : endpoint;
}

static string GetContextCredentialKey(SecretMatch &secret_match) {
	if (!secret_match.HasMatch()) {
		// Settings-based access (no secret), which may still be authenticated
		return "no-secret";
	}
	auto &secret = secret_match.GetSecret();
	return secret_match.secret_entry->storage_mode + "." + secret.GetName() + "/" + secret.GetProvider();
}

static idx_t CountContextStates(RegisteredStateManager &registered_state) {
	idx_t count = 0;
	for (auto &state : registered_state.States()) {
		count += dynamic_cast<AzureContextState *>(state.get()) != nullptr;
	}
	return count;
}

shared_ptr<AzureContextState> AzureStorageFileSystem::GetOrCreateStorageContext(optional_ptr<FileOpener> opener,
                                                                                const string &path,
                                                                                const AzureParsedUrl &parsed_url) {
	Value value;
	bool azure_context_caching = true;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_context_caching", value)) {
		azure_context_caching = value.GetValue<bool>();
	}
	auto client_context = FileOpener::TryGetClientContext(opener);

	if (azure_context_caching && client_context) {
		auto secret_match = LookupSecret(opener, path);
		string key_path = GetContextKeyPath(secret_match, parsed_url);
		auto &registered_state = client_context->registered_state;

		// Ok, now use account in key, or otherwise skip the cache
		if (!key_path.empty()) {
			// A client built for another secret (or none) on the same account must not serve this path
			auto context_key = GetContextPrefix() + key_path + "#" + GetContextCredentialKey(secret_match);
			auto result = registered_state->Get<AzureContextState>(context_key);
			if (result && result->IsValid()) {
				return result;
			}
			result = CreateStorageContext(opener, path, parsed_url);
			result->cache_key = context_key;
			// Insert keeps an existing entry; an invalid one is normally removed at its query's end already
			registered_state->Remove(context_key);
			registered_state->Insert(context_key, result);
			DUCKDB_LOG_DEBUG(*client_context, StringUtil::Format("azure context cache: %llu entries after adding %s",
			                                                     CountContextStates(*registered_state), context_key));
			return result;
		}
	}

	return CreateStorageContext(opener, path, parsed_url);
}

string AzureStorageFileSystem::AsDirectoryPath(const string &path) {
	return StringUtil::EndsWith(path, "/") ? path : path + "/";
}

AzureOptions AzureStorageFileSystem::ParseAzureOptions(optional_ptr<FileOpener> opener) {
	AzureOptions options;

	Value concurrency_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_read_transfer_concurrency", concurrency_val)) {
		options.read_transfer_concurrency = concurrency_val.GetValue<int32_t>();
	}

	Value chunk_size_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_read_transfer_chunk_size", chunk_size_val)) {
		options.read_transfer_chunk_size = chunk_size_val.GetValue<int64_t>();
	}

	Value buffer_size_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_read_buffer_size", buffer_size_val)) {
		options.read_buffer_size = buffer_size_val.GetValue<idx_t>();
	}

	Value write_block_size_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_write_block_size", write_block_size_val)) {
		auto size = write_block_size_val.GetValue<idx_t>();
		if (size > AzureOptions::WRITE_BLOCK_SIZE_MAX) {
			throw InvalidInputException("azure_write_block_size must be at most 4000 MiB");
		}
		options.write_block_size = (size > 0) ? size : AzureOptions::WRITE_BLOCK_SIZE_DEFAULT;
	}

	Value write_staged_blocks_per_commit_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_write_staged_blocks_per_commit",
	                                     write_staged_blocks_per_commit_val)) {
		options.write_staged_blocks_per_commit = write_staged_blocks_per_commit_val.GetValue<idx_t>();
	}

	// Registered by httpfs; when it is not loaded the setting cannot have been set and the check stays on
	Value disable_etag_checks_val;
	if (FileOpener::TryGetCurrentSetting(opener, "unsafe_disable_etag_checks", disable_etag_checks_val)) {
		options.validate_etag = !disable_etag_checks_val.GetValue<bool>();
	}

	return options;
}

static void ThrowReadVersionChanged(const AzureFileHandle &handle, const string &detail) {
	throw IOException("ETag on reading file '%s' changed after it was opened: %s. For parquet or similar single table "
	                  "sources, consider retrying the query. You can disable checking etags via `SET "
	                  "unsafe_disable_etag_checks = true;`",
	                  handle.path, detail);
}

void AzureStorageFileSystem::ValidateReadVersion(const AzureFileHandle &handle, const Azure::ETag &response_etag) {
	if (!handle.options.validate_etag || handle.etag.empty() || !response_etag.HasValue()) {
		return;
	}
	// handle.etag is stored without quotes (StripETagQuotes)
	auto etag = StripETagQuotes(response_etag.ToString());
	if (etag != handle.etag) {
		ThrowReadVersionChanged(handle,
		                        StringUtil::Format("it was \"%s\" and the server returned \"%s\"", handle.etag, etag));
	}
}

void AzureStorageFileSystem::ThrowIfReadConditionFailed(const AzureFileHandle &handle,
                                                        const Azure::Storage::StorageException &e) {
	if (int(e.StatusCode) != 412 || !handle.options.validate_etag || handle.etag.empty()) {
		return;
	}
	ThrowReadVersionChanged(
	    handle, StringUtil::Format("it was \"%s\" and the server rejected a read (%s)", handle.etag, e.ErrorCode));
}

timestamp_t AzureStorageFileSystem::ToTimestamp(const Azure::DateTime &dt) {
	auto time_point = static_cast<std::chrono::system_clock::time_point>(dt);
	auto micros = std::chrono::duration_cast<std::chrono::microseconds>(time_point.time_since_epoch()).count();
	return timestamp_t(micros);
}

string AzureStorageFileSystem::StripETagQuotes(string etag) {
	if (etag.size() >= 2 && etag.front() == '"' && etag.back() == '"') {
		return etag.substr(1, etag.size() - 2);
	}
	return etag;
}

// taken from s3fs.cpp TODO: deduplicate!
bool AzureStorageFileSystem::MatchGlob(vector<string>::const_iterator key, vector<string>::const_iterator key_end,
                                       vector<string>::const_iterator pattern,
                                       vector<string>::const_iterator pattern_end) {
	while (key != key_end && pattern != pattern_end) {
		if (*pattern == "**") {
			if (std::next(pattern) == pattern_end) {
				return true;
			}
			while (key != key_end) {
				if (MatchGlob(key, key_end, std::next(pattern), pattern_end)) {
					return true;
				}
				key++;
			}
			return false;
		}
		if (!duckdb::Glob(key->data(), key->length(), pattern->data(), pattern->length())) {
			return false;
		}
		key++;
		pattern++;
	}
	return key == key_end && pattern == pattern_end;
}

} // namespace duckdb
