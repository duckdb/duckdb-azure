#include "azure_blob_filesystem.hpp"

#include "azure_storage_account_client.hpp"

#include <azure/core/base64.hpp>
#include <azure/core/io/body_stream.hpp>
#include <azure/storage/blobs.hpp>
#include <azure/storage/blobs/blob_options.hpp>

#include <cerrno>
#include <cstdlib>
#include <set>

namespace duckdb_azure {

using namespace duckdb::cxx; // NOLINT

// Encode uint32 as big-endian 4 bytes → base64 (always 8 chars, same length for all IDs)
static std::string MakeBlockId(uint32_t i) {
	uint8_t bytes[4] = {uint8_t(i >> 24), uint8_t(i >> 16), uint8_t(i >> 8), uint8_t(i)};
	return Azure::Core::Convert::Base64Encode({bytes, bytes + 4});
}

static std::vector<std::string> SplitPath(const std::string &path) {
	std::vector<std::string> result;
	std::string current;
	for (auto c : path) {
		if (c == '/') {
			if (!current.empty()) {
				result.push_back(current);
			}
			current.clear();
		} else {
			current += c;
		}
	}
	if (!current.empty()) {
		result.push_back(current);
	}
	return result;
}

static bool EndsWith(const std::string &text, const std::string &suffix) {
	return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

const std::string AzureBlobStorageFileSystem::SCHEME = "azure";
const std::string AzureBlobStorageFileSystem::SHORT_SCHEME = "az";

const std::string AzureBlobStorageFileSystem::PATH_PREFIX = BLOB_PATH_PREFIX;
const std::string AzureBlobStorageFileSystem::SHORT_PATH_PREFIX = BLOB_SHORT_PATH_PREFIX;

//////// AzureBlobContextState ////////
AzureBlobContextState::AzureBlobContextState(Azure::Storage::Blobs::BlobServiceClient client,
                                             const AzureOptions &options)
    : AzureStorageContext(options), service_client(std::move(client)) {
}

Azure::Storage::Blobs::BlobContainerClient
AzureBlobContextState::GetBlobContainerClient(const std::string &blobContainerName) const {
	return service_client.GetBlobContainerClient(blobContainerName);
}

//////// AzureBlobStorageFile ////////
AzureBlobStorageFile::AzureBlobStorageFile(AzureBlobStorageFileSystem &fs, std::string path,
                                           const std::vector<FileFlags> &flags, const AzureOptions &options,
                                           Azure::Storage::Blobs::BlockBlobClient blob_client)
    : AzureFile(fs, std::move(path), flags, options), blob_client(std::move(blob_client)) {
}

void AzureBlobStorageFile::StageWriteBuffer() {
	if (write_buffer_offset == 0) {
		return;
	}
	auto block_id = MakeBlockId(static_cast<uint32_t>(committed_block_count) + staged_block_count);
	auto body_stream = Azure::Core::IO::MemoryBodyStream(write_buffer.get(), write_buffer_offset);
	blob_client.StageBlock(block_id, body_stream); // throws on error
	staged_block_count++;
	write_buffer_offset = 0;
}

void AzureBlobStorageFile::Sync() {
	if (!write) {
		return;
	}
	try {
		StageWriteBuffer();
		if (staged_block_count == 0) {
			return;
		}
		std::vector<std::string> all_ids;
		const auto total = static_cast<uint32_t>(committed_block_count) + staged_block_count;
		all_ids.reserve(total);
		for (uint32_t i = 0; i < total; i++) {
			all_ids.push_back(MakeBlockId(i));
		}
		auto res = blob_client.CommitBlockList(all_ids);
		last_modified = AzureBlobStorageFileSystem::ToTimestamp(res.Value.LastModified);
		committed_block_count += staged_block_count;
		staged_block_count = 0;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException(Format("AzureBlobStorageFileSystem FileSync of '%s' failed with %s Reason Phrase: %s",
		                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
	}
}

void AzureBlobStorageFile::Close() {
	Sync();
}

void AzureBlobStorageFile::ReadRange(idx_t file_offset, char *buffer_out, idx_t buffer_out_len) {
	try {
		// Specify the range
		Azure::Core::Http::HttpRange range;
		range.Offset = (int64_t)file_offset;
		range.Length = buffer_out_len;
		Azure::Storage::Blobs::DownloadBlobToOptions download_options;
		download_options.Range = range;
		download_options.TransferOptions.Concurrency = options.read_transfer_concurrency;
		download_options.TransferOptions.InitialChunkSize = options.read_transfer_chunk_size;
		download_options.TransferOptions.ChunkSize = options.read_transfer_chunk_size;
		blob_client.DownloadTo((uint8_t *)buffer_out, buffer_out_len, download_options);
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException(Format("AzureBlobStorageFileSystem Read to '%s' failed with %s Reason Phrase: %s",
		                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
	}
}

//////// AzureBlobStorageFileSystem ////////
void AzureBlobStorageFileSystem::Register(Extension &extension) {
	VirtualFileSystem vfs;
	vfs.SetName("AzureBlobStorageFileSystem").AddPrefix(PATH_PREFIX).AddPrefix(SHORT_PATH_PREFIX);
	RegisterCallbacks(vfs, extension);
}

std::unique_ptr<VirtualFile> AzureBlobStorageFileSystem::Open(OpenInput &input) {
	auto &context = RequireContext(input, "open an Azure blob");
	if (input.HasFlag(FileFlags::READ) && input.HasFlag(FileFlags::WRITE)) {
		throw NotImplementedException("Unsupported: cannot open an Azure blob in read+write mode");
	}
	if (input.HasFlag(FileFlags::APPEND)) {
		throw NotImplementedException("Unsupported: cannot open an Azure blob in append mode");
	}

	std::string path(input.GetPath());
	auto parsed_url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, parsed_url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(parsed_url.container);
	auto blob_client = container.GetBlockBlobClient(parsed_url.path);

	auto file = std::make_unique<AzureBlobStorageFile>(*this, path, input.GetFlags(), storage_context->options,
	                                                   std::move(blob_client));
	// A listing already knows the size of what it found, which saves the request for it
	auto hint = input.GetMetadata();
	auto size = hint.GetSize();
	if (size && file->OpenForReading() && !file->OpenForWriting() && !EndsWith(path, "/")) {
		file->is_remote_loaded = true;
		file->file_type = FileType::REGULAR;
		file->length = *size;
		auto modified = hint.GetLastModified();
		file->last_modified = modified ? modified->micros : 0;
		auto etag = hint.GetVersionTag();
		file->etag = etag ? *etag : "";
	} else {
		file->Load();
	}
	return file;
}

bool AzureBlobStorageFileSystem::Stat(Info &info, std::string_view path_view, FileMetadata &metadata) {
	return StatPath(info, path_view, metadata, false);
}

bool AzureBlobStorageFileSystem::StatPath(Info &info, std::string_view path_view, FileMetadata &metadata,
                                          bool files_only) {
	auto &context = RequireContext(info, "stat an Azure path");
	std::string path(path_view);
	auto parsed_url = ParseStatUrl(path);

	// A directory has the secret of its own spelling, a file has the one of the path as given
	auto probe = [&](const std::string &secret_path, bool directory_secret) {
		auto storage_context = GetOrCreateStorageContext(context, secret_path, parsed_url);
		auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(parsed_url.container);
		try {
			if (!directory_secret && !EndsWith(path, "/") && !parsed_url.path.empty()) {
				try {
					auto properties = container.GetBlockBlobClient(parsed_url.path).GetProperties();
					// NOTE: honor the convention of ADLSv2 for a directory marker
					auto marker = properties.Value.Metadata.find("hdi_isFolder");
					auto is_dir = marker != properties.Value.Metadata.end() && marker->second == "true";
					metadata.SetType(is_dir ? FileType::DIRECTORY : FileType::REGULAR);
					SetMetadata(
					    metadata, is_dir ? std::optional<idx_t>() : std::optional<idx_t>(properties.Value.BlobSize),
					    ToTimestamp(properties.Value.LastModified), StripETagQuotes(properties.Value.ETag.ToString()));
					return true;
				} catch (const Azure::Storage::StorageException &e) {
					if (int(e.StatusCode) != 404 || e.ErrorCode == "ContainerNotFound") {
						throw;
					}
				}
			}
			if (files_only) {
				return false;
			}
			// A blob store has no directories: a path is one when blobs have it as a prefix
			Azure::Storage::Blobs::ListBlobsOptions options;
			options.Prefix = AsDirectoryPath(parsed_url.path);
			options.PageSizeHint = 1;
			auto page = container.ListBlobs(options);
			if (page.Blobs.empty()) {
				return false;
			}
			metadata.SetType(FileType::DIRECTORY);
			return true;
		} catch (const Azure::Storage::StorageException &e) {
			throw IOException(Format("AzureBlobStorageFileSystem Read to %s failed with %s Reason Phrase: %s, "
			                         "Message: %s",
			                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str(),
			                         DescribeStorageError(e).c_str()));
		}
	};

	auto secret_paths = files_only ? std::vector<std::string> {path} : StatSecretPaths(context, path);
	if (secret_paths.size() == 1) {
		return probe(secret_paths[0], false);
	}
	if (probe(secret_paths[0], true)) {
		return true;
	}
	try {
		return probe(secret_paths[1], false);
	} catch (const std::exception &) {
		// The path was not found as a directory; credentials that cannot be used do not make it a file
		return false;
	}
}

void AzureBlobStorageFileSystem::Glob(Info &info, std::string_view pattern, FileListing &listing) {
	auto &context = RequireContext(info, "glob Azure blobs");
	std::string path(pattern);
	auto azure_url = ParseUrl(path);

	// Azure matches on prefix, not glob pattern, so we take a substring until the first wildcard
	auto first_wildcard_pos = azure_url.path.find_first_of("*[\\");
	if (first_wildcard_pos == std::string::npos) {
		FileMetadata metadata = FileMetadata::Create();
		if (StatPath(info, path, metadata, true) && metadata.GetType() == FileType::REGULAR) {
			listing.AddEntry(path, FileType::REGULAR, metadata.AsView());
		}
		return;
	}

	auto storage_context = GetOrCreateStorageContext(context, path, azure_url);
	std::string shared_path = azure_url.path.substr(0, first_wildcard_pos);
	auto container_client = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(azure_url.container);

	const auto pattern_splits = SplitPath(azure_url.path);

	Azure::Storage::Blobs::ListBlobsOptions options;
	options.Prefix = shared_path;

	const auto path_result_prefix =
	    (azure_url.is_fully_qualified ? (azure_url.prefix + azure_url.storage_account_name + '.' + azure_url.endpoint +
	                                     '/' + azure_url.container)
	                                  : (azure_url.prefix + azure_url.container));
	while (true) {
		// Perform query
		Azure::Storage::Blobs::ListBlobsPagedResponse res;
		try {
			res = container_client.ListBlobs(options);
		} catch (Azure::Storage::StorageException &e) {
			throw IOException(Format("AzureBlobStorageFileSystem Read to %s failed with %s Reason Phrase: %s",
			                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
		}

		// Ensure that the retrieved element match the expected pattern
		for (const auto &key : res.Blobs) {
			auto key_splits = SplitPath(key.Name);
			bool is_match =
			    MatchGlob(key_splits.begin(), key_splits.end(), pattern_splits.begin(), pattern_splits.end());

			if (is_match) {
				AddListingEntry(listing, path_result_prefix + '/' + key.Name, FileType::REGULAR, idx_t(key.BlobSize),
				                ToTimestamp(key.Details.LastModified), StripETagQuotes(key.Details.ETag.ToString()));
			}
		}

		// Manage Azure pagination
		if (res.NextPageToken) {
			options.ContinuationToken = res.NextPageToken;
		} else {
			break;
		}
	}
}

// Caller beware -- this is always recursive, performance may be terrible.
void AzureBlobStorageFileSystem::List(Info &info, std::string_view path_in, FileListing &listing) {
	auto &context = RequireContext(info, "list Azure blobs");
	std::string path_text(path_in);
	if (path_text.find('*') != std::string::npos) {
		throw InvalidInputException("ListFiles does not support globs");
	}
	// Normalize: to end with '/' so it's a clear dir prefix
	auto path = AsDirectoryPath(path_text);
	auto url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);

	// NOTE: this code fakes dir listings by keeping a small cache of seen directories. Since blob store has no such
	// concept, it's up to us to track and release them in the result.
	std::set<std::string> seen_dirs;

	Azure::Storage::Blobs::ListBlobsOptions options;
	options.Prefix = url.path;
	for (auto page = container.ListBlobs(options); page.HasPage(); page.MoveToNextPage()) {
		for (auto &blob : page.Blobs) {
			// blob list returns _full paths_, so chop off the prefix first
			auto child = blob.Name.substr(url.path.size());
			// file case
			auto slash_pos = child.find('/');
			if (slash_pos == std::string::npos) {
				AddListingEntry(listing, child, FileType::REGULAR, idx_t(blob.BlobSize),
				                ToTimestamp(blob.Details.LastModified), StripETagQuotes(blob.Details.ETag.ToString()));
			} else {
				// chop off slash + tail, take the remainder and treat as directory, caching it in seen to avoid repeat.
				auto dir = child.substr(0, slash_pos);
				if (seen_dirs.find(dir) == seen_dirs.end()) {
					seen_dirs.insert(dir);
					AddListingEntry(listing, dir, FileType::DIRECTORY, std::nullopt,
					                ToTimestamp(blob.Details.LastModified), "");
				}
			}
		}
	}
}

void AzureBlobStorageFileSystem::LoadRemoteFileInfo(AzureFile &file) {
	auto &afh = static_cast<AzureBlobStorageFile &>(file);

	if (afh.IsRemoteLoaded()) {
		return;
	}

	// handling a couple situations here:
	// - exclusive create: create only if missing, atomically; if it exists, throw
	// - does exist, just get the data
	// - does exist, truncate (same API as create)
	// - doesn't exist, must be created (file; dir create doesn't happen here)
	// - doesn't exist, don't create

	auto set_props = [&](bool is_dir, idx_t length, int64_t last_mod, const std::string &etag) {
		afh.is_remote_loaded = true; // always set loaded
		afh.file_type = is_dir ? FileType::DIRECTORY : FileType::REGULAR;
		afh.length = is_dir ? 0 : length;
		afh.last_modified = last_mod;
		afh.etag = StripETagQuotes(etag);
		afh.file_offset = 0; // always reset offset state
	};

	auto create_file = [&]() {
		auto res_create = afh.blob_client.CommitBlockList({});
		set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
	};
	auto truncate_file = create_file;

	if (WantsExclusiveCreate(afh)) {
		// As O_CREAT | O_EXCL: one conditional create, so of two concurrent creators only one gets a handle
		Azure::Storage::Blobs::CommitBlockListOptions create_opts;
		create_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
		const auto token = NewExclusiveCreateToken();
		create_opts.Metadata[EXCLUSIVE_CREATE_TOKEN_KEY] = token;
		try {
			auto res_create = afh.blob_client.CommitBlockList({}, create_opts);
			set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
			return;
		} catch (const Azure::Storage::StorageException &e) {
			if (!IsAlreadyExists(e)) {
				throw;
			}
		}
		// The SDK retries a create whose answer was lost (a dropped connection, a 5xx). If the lost attempt went
		// through, the retry sees "already exists"; the path then carries our token, and the file is ours.
		auto res_props = afh.blob_client.GetProperties();
		if (HasExclusiveCreateToken(res_props.Value.Metadata, token)) {
			set_props(false, res_props.Value.BlobSize, ToTimestamp(res_props.Value.LastModified),
			          res_props.Value.ETag.ToString());
			return;
		}
		throw IOException(Format("AzureBlobStorageFileSystem will not open file: '%s', ExclusiveCreate specified "
		                         "while file already exists.",
		                         afh.path.c_str()));
	}

	try {
		auto res_props = afh.blob_client.GetProperties();
		if (afh.OpenForWriting() && afh.overwrite_existing) {
			truncate_file();
			return;
		}
		// NOTE: honor convention for S3/Azure "foo/" empty file -> "foo" dir marker
		auto is_dir = EndsWith(afh.path, "/");
		if (!is_dir) {
			// NOTE: IFF blob proto connection to ADLSv2, check header `X-Ms-Meta-Hdi_isfolder` in raw resp
			// for is_dir;
			auto ite = res_props.Value.Metadata.find("hdi_isFolder"); // NOTE: Metadata is case-insensitive
			is_dir |= (ite != res_props.Value.Metadata.end() && ite->second == "true");
		}
		set_props(is_dir, res_props.Value.BlobSize, ToTimestamp(res_props.Value.LastModified),
		          res_props.Value.ETag.ToString());
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && afh.OpenForWriting() && (afh.overwrite_existing || afh.create_if_not_exists)) {
			create_file();
			return;
		}
		throw;
	}
}

void AzureBlobStorageFileSystem::RemoveFile(Info &info, std::string_view path_view) {
	auto &context = RequireContext(info, "remove an Azure blob");
	std::string path(path_view);
	auto url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	auto blob_client = container.GetBlockBlobClient(url.path);
	try {
		blob_client.Delete();
	} catch (Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404) {
			throw FileNotFoundException(
			    Format("AzureBlobStorageFileSystem Delete of %s failed: no such file", path.c_str()));
		}
		throw IOException(Format("AzureBlobStorageFileSystem Delete of %s failed with %s Reason Phrase: %s",
		                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
	}
}

void AzureBlobStorageFileSystem::CreateDirectory(Info &, std::string_view) {
	// A blob store has no directories to create
}

std::shared_ptr<AzureStorageContext>
AzureBlobStorageFileSystem::CreateStorageContext(Context &context, const std::string &path,
                                                 const AzureParsedUrl &parsed_url) {
	auto azure_options = ParseAzureOptions(context);

	return std::make_shared<AzureBlobContextState>(ConnectToBlobStorageAccount(context, path, parsed_url),
	                                               azure_options);
}

} // namespace duckdb_azure
