#include "azure_dfs_filesystem.hpp"

#include "azure_storage_account_client.hpp"

#include <algorithm>
#include <azure/core/io/body_stream.hpp>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/storage/common/storage_exception.hpp>
#include <azure/storage/files/datalake.hpp>
#include <azure/storage/files/datalake/datalake_directory_client.hpp>
#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_options.hpp>
#include <azure/storage/files/datalake/datalake_responses.hpp>
#include <cerrno>
#include <cstddef>

namespace duckdb_azure {

using namespace duckdb::cxx; // NOLINT

const std::string AzureDfsStorageFileSystem::SCHEME = "abfss";
const std::string AzureDfsStorageFileSystem::PATH_PREFIX = DFS_PATH_PREFIX;
const std::string AzureDfsStorageFileSystem::UNSECURE_SCHEME = "abfs";
const std::string AzureDfsStorageFileSystem::UNSECURE_PATH_PREFIX = DFS_UNSECURE_PATH_PREFIX;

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

static void Walk(const Azure::Storage::Files::DataLake::DataLakeFileSystemClient &fs, const std::string &path,
                 const std::vector<std::string> &pattern_splits, idx_t pattern_index, const std::string &result_prefix,
                 FileListing &listing) {
	auto directory_client = fs.GetDirectoryClient(path);
	const auto &pattern = pattern_splits[pattern_index];
	const bool recursive = pattern == "**";

	Azure::Storage::Files::DataLake::ListPathsOptions options;
	while (true) {
		Azure::Storage::Files::DataLake::ListPathsPagedResponse res;
		try {
			res = directory_client.ListPaths(recursive, options);
		} catch (const Azure::Storage::StorageException &e) {
			if (e.ErrorCode == "PathNotFound") {
				return;
			}
			throw;
		}

		for (const auto &elt : res.Paths) {
			if (elt.IsDirectory) {
				if (!recursive && pattern_index + 1 < pattern_splits.size()) {
					const auto separator = elt.Name.rfind('/');
					const auto name_start = separator == std::string::npos ? 0 : separator + 1;
					if (GlobMatch(elt.Name.substr(name_start), pattern)) {
						Walk(fs, elt.Name, pattern_splits, pattern_index + 1, result_prefix, listing);
					}
				}
			} else {
				const auto key_splits = SplitPath(elt.Name);
				if (AzureStorageFileSystem::MatchGlob(key_splits.begin(), key_splits.end(), pattern_splits.begin(),
				                                      pattern_splits.end())) {
					// The SDK reports 0 when the listing omits contentLength, so a 0 is not known to be the real size;
					// without a size, opening the file fetches it with a HEAD.
					std::optional<idx_t> size;
					if (elt.FileSize > 0) {
						size = idx_t(elt.FileSize);
					}
					AzureStorageFileSystem::AddListingEntry(listing, result_prefix + elt.Name, FileType::REGULAR, size,
					                                        AzureStorageFileSystem::ToTimestamp(elt.LastModified),
					                                        AzureStorageFileSystem::StripETagQuotes(elt.ETag));
				}
			}
		}

		if (res.NextPageToken) {
			options.ContinuationToken = res.NextPageToken;
		} else {
			break;
		}
	}
}

//////// AzureDfsContextState ////////
AzureDfsContextState::AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client,
                                           const AzureOptions &options)
    : AzureStorageContext(options), service_client(std::move(client)) {
}

Azure::Storage::Files::DataLake::DataLakeFileSystemClient
AzureDfsContextState::GetDfsFileSystemClient(const std::string &file_system_name) const {
	return service_client.GetFileSystemClient(file_system_name);
}

//////// AzureDfsStorageFile ////////
AzureDfsStorageFile::AzureDfsStorageFile(AzureDfsStorageFileSystem &fs, std::string path,
                                         const std::vector<FileFlags> &flags, const AzureOptions &options,
                                         Azure::Storage::Files::DataLake::DataLakeFileClient client)
    : AzureFile(fs, std::move(path), flags, options), file_client(std::move(client)) {
}

void AzureDfsStorageFile::StageWriteBuffer() {
	if (write_buffer_offset == 0) {
		return;
	}
	auto body_stream = Azure::Core::IO::MemoryBodyStream(write_buffer.get(), write_buffer_offset);
	file_client.Append(body_stream, staged_offset);
	staged_offset += write_buffer_offset;
	staged_block_count++;
	write_buffer_offset = 0;
}

void AzureDfsStorageFile::Sync(bool close) {
	if (!write) {
		return;
	}
	try {
		StageWriteBuffer();
		if (staged_block_count == 0 && !close) {
			return;
		}
		Azure::Storage::Files::DataLake::FlushFileOptions flush_opts;
		flush_opts.Close = close;
		file_client.Flush(staged_offset, flush_opts);
		committed_block_count += staged_block_count;
		staged_block_count = 0;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException(Format("AzureDfsStorageFileSystem FileSync of '%s' failed with %s Reason Phrase: %s",
		                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
	}
}

void AzureDfsStorageFile::ReadRange(idx_t file_offset, char *buffer_out, idx_t buffer_out_len) {
	try {
		// Specify the range
		Azure::Core::Http::HttpRange range;
		range.Offset = (int64_t)file_offset;
		range.Length = buffer_out_len;
		Azure::Storage::Files::DataLake::DownloadFileToOptions download_options;
		download_options.Range = range;
		download_options.TransferOptions.Concurrency = options.read_transfer_concurrency;
		download_options.TransferOptions.InitialChunkSize = options.read_transfer_chunk_size;
		download_options.TransferOptions.ChunkSize = options.read_transfer_chunk_size;
		file_client.DownloadTo((uint8_t *)buffer_out, buffer_out_len, download_options);
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException(Format("AzureDfsStorageFileSystem Read to '%s' failed with %s Reason Phrase: %s",
		                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
	}
}

//////// AzureDfsStorageFileSystem ////////
void AzureDfsStorageFileSystem::Register(Extension &extension) {
	VirtualFileSystem vfs;
	vfs.SetName("AzureDfsStorageFileSystem").AddPrefix(PATH_PREFIX).AddPrefix(UNSECURE_PATH_PREFIX);
	RegisterCallbacks(vfs, extension);
}

//! A trailing '/' is only a directory hint, not part of the resource name. Some DFS endpoints (e.g. OneLake)
//! reject a GetProperties on a trailing-slash path with 403 AuthenticationFailed, so strip it for the client.
static std::string ResourcePath(const std::string &path) {
	if (path.size() > 1 && path.back() == '/') {
		return path.substr(0, path.size() - 1);
	}
	return path;
}

std::unique_ptr<VirtualFile> AzureDfsStorageFileSystem::Open(OpenInput &input) {
	auto &context = RequireContext(input, "open an Azure file");
	if (input.HasFlag(FileFlags::APPEND)) {
		throw NotImplementedException("Unsupported: cannot open an Azure file in append mode");
	}
	if (input.HasFlag(FileFlags::READ) && input.HasFlag(FileFlags::WRITE)) {
		throw NotImplementedException("Unsupported: cannot open an Azure file in read+write mode");
	}

	std::string path(input.GetPath());
	auto parsed_url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, parsed_url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(parsed_url.container);

	auto file = std::make_unique<AzureDfsStorageFile>(*this, path, input.GetFlags(), storage_context->options,
	                                                  file_system_client.GetFileClient(ResourcePath(parsed_url.path)));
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

bool AzureDfsStorageFileSystem::Stat(Info &info, std::string_view path_view, FileMetadata &metadata) {
	return StatPath(info, path_view, metadata, false);
}

bool AzureDfsStorageFileSystem::StatPath(Info &info, std::string_view path_view, FileMetadata &metadata,
                                         bool files_only) {
	auto &context = RequireContext(info, "stat an Azure path");
	std::string path(path_view);
	auto parsed_url = ParseStatUrl(path);

	auto probe = [&](const std::string &secret_path) {
		auto storage_context = GetOrCreateStorageContext(context, secret_path, parsed_url);
		auto file_system_client =
		    storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(parsed_url.container);
		try {
			if (parsed_url.path.empty()) {
				// the root of the file system
				file_system_client.GetProperties();
				metadata.SetType(FileType::DIRECTORY);
				return true;
			}
			auto file_client = file_system_client.GetFileClient(ResourcePath(parsed_url.path));
			auto properties = file_client.GetProperties();
			auto is_dir = properties.Value.IsDirectory;
			metadata.SetType(is_dir ? FileType::DIRECTORY : FileType::REGULAR);
			SetMetadata(metadata, is_dir ? std::optional<idx_t>() : std::optional<idx_t>(properties.Value.FileSize),
			            ToTimestamp(properties.Value.LastModified), StripETagQuotes(properties.Value.ETag.ToString()));
			return true;
		} catch (const Azure::Storage::StorageException &e) {
			if (int(e.StatusCode) == 404) {
				return false;
			}
			throw IOException(Format("AzureDfsStorageFileSystem Read to %s failed with %s Reason Phrase: %s, "
			                         "Message: %s",
			                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str(),
			                         DescribeStorageError(e).c_str()));
		}
	};

	auto secret_paths = files_only ? std::vector<std::string> {path} : StatSecretPaths(context, path);
	if (secret_paths.size() == 1) {
		return probe(secret_paths[0]);
	}
	if (probe(secret_paths[0])) {
		return true;
	}
	try {
		return probe(secret_paths[1]);
	} catch (const std::exception &) {
		// The path was not found as a directory; credentials that cannot be used do not make it a file
		return false;
	}
}

void AzureDfsStorageFileSystem::CreateDirectory(Info &info, std::string_view path_view) {
	auto &context = RequireContext(info, "create an Azure directory");
	std::string path(path_view);
	auto dir_url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, AsDirectoryPath(path), dir_url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(dir_url.container);
	file_system_client.GetDirectoryClient(dir_url.path).Create();
}

void AzureDfsStorageFileSystem::RemoveFile(Info &info, std::string_view path_view) {
	auto &context = RequireContext(info, "remove an Azure file");
	std::string path(path_view);
	auto url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(context, path, url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto file_client = file_system_client.GetFileClient(url.path);
	try {
		file_client.Delete();
	} catch (Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404) {
			throw FileNotFoundException(
			    Format("AzureDfsStorageFileSystem Delete of %s failed: no such file", path.c_str()));
		}
		throw IOException(Format("AzureDfsStorageFileSystem Delete of %s failed with %s Reason Phrase: %s",
		                         path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str()));
	}
}

void AzureDfsStorageFileSystem::Glob(Info &info, std::string_view pattern, FileListing &listing) {
	auto &context = RequireContext(info, "glob Azure files");
	std::string path(pattern);
	auto azure_url = ParseUrl(path);

	// If path does not contains any wildcard, we assume that an absolute path therefor nothing to do
	auto first_wildcard_pos = azure_url.path.find_first_of("*[\\");
	if (first_wildcard_pos == std::string::npos) {
		FileMetadata metadata = FileMetadata::Create();
		if (StatPath(info, path, metadata, true) && metadata.GetType() == FileType::REGULAR) {
			listing.AddEntry(path, FileType::REGULAR, metadata.AsView());
		}
		return;
	}

	// The path contains wildcard try to list file with the minimum calls
	auto dfs_storage_service = ConnectToDfsStorageAccount(context, path, azure_url);
	auto dfs_filesystem_client = dfs_storage_service.GetFileSystemClient(azure_url.container);

	const auto pattern_splits = SplitPath(azure_url.path);
	idx_t pattern_index = 0;
	std::string shared_path;
	for (const auto &part : pattern_splits) {
		if (part.find_first_of("*[\\") != std::string::npos) {
			break;
		}
		if (!shared_path.empty()) {
			shared_path += '/';
		}
		shared_path += part;
		pattern_index++;
	}
	// the results keep the form of the pattern, <container>@<account>.<endpoint>/ or
	// <account>.<endpoint>/<container>/, so a caller can compare them with paths built from the same prefix
	const auto path_result_prefix = path.substr(0, path.length() - azure_url.path.length());
	Walk(dfs_filesystem_client, shared_path, pattern_splits, pattern_index, path_result_prefix, listing);
}

void AzureDfsStorageFileSystem::List(Info &info, std::string_view path_view, FileListing &listing) {
	auto &context = RequireContext(info, "list Azure files");
	std::string path_in(path_view);
	if (path_in.find('*') != std::string::npos) {
		throw InvalidInputException("ListFiles does not support globs");
	}
	auto url = ParseUrl(path_in);
	auto storage_context = GetOrCreateStorageContext(context, AsDirectoryPath(path_in), url);
	auto fs = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto dir_client = fs.GetDirectoryClient(url.path);

	auto child_strip_len = url.path.size() + (EndsWith(url.path, "/") ? 0 : 1);
	try {
		for (auto page = dir_client.ListPaths(false); page.HasPage(); page.MoveToNextPage()) {
			for (auto &child : page.Paths) {
				// Strangely, the DataLake API returns whole path, where the Blob API (correctly?)
				// only returns the child name without prefix.
				AddListingEntry(listing, child.Name.substr(child_strip_len),
				                child.IsDirectory ? FileType::DIRECTORY : FileType::REGULAR, idx_t(child.FileSize),
				                ToTimestamp(child.LastModified), child.IsDirectory ? "" : StripETagQuotes(child.ETag));
			}
		}
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404) {
			throw FileNotFoundException(
			    Format("AzureDfsStorageFileSystem List of %s failed: no such directory", path_in.c_str()));
		}
		throw;
	}
}

void AzureDfsStorageFileSystem::LoadRemoteFileInfo(AzureFile &file) {
	auto &afh = static_cast<AzureDfsStorageFile &>(file);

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
		auto res_create = afh.file_client.Create();
		set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
	};
	auto truncate_file = create_file;

	if (WantsExclusiveCreate(afh)) {
		// As O_CREAT | O_EXCL: one conditional create, so of two concurrent creators only one gets a handle
		Azure::Storage::Files::DataLake::CreateFileOptions create_opts;
		create_opts.AccessConditions.IfNoneMatch = Azure::ETag::Any();
		const auto token = NewExclusiveCreateToken();
		create_opts.Metadata[EXCLUSIVE_CREATE_TOKEN_KEY] = token;
		try {
			auto res_create = afh.file_client.Create(create_opts);
			set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
			return;
		} catch (const Azure::Storage::StorageException &e) {
			if (!IsAlreadyExists(e)) {
				throw;
			}
		}
		// The SDK retries a create whose answer was lost (a dropped connection, a 5xx). If the lost attempt went
		// through, the retry sees "already exists"; the path then carries our token, and the file is ours.
		auto res_props = afh.file_client.GetProperties();
		if (HasExclusiveCreateToken(res_props.Value.Metadata, token)) {
			set_props(false, res_props.Value.FileSize, ToTimestamp(res_props.Value.LastModified),
			          res_props.Value.ETag.ToString());
			return;
		}
		throw IOException(Format("AzureDfsStorageFileSystem will not open file: '%s', ExclusiveCreate specified "
		                         "while file already exists.",
		                         afh.path.c_str()));
	}

	try {
		auto res_props = afh.file_client.GetProperties();
		if (afh.OpenForWriting() && afh.overwrite_existing) {
			truncate_file();
			return;
		}
		// NOTE: honor convention for S3/Azure "foo/" empty file -> "foo" dir marker
		auto is_dir = EndsWith(afh.path, "/") || res_props.Value.IsDirectory;
		set_props(is_dir, res_props.Value.FileSize, ToTimestamp(res_props.Value.LastModified),
		          res_props.Value.ETag.ToString());
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && afh.OpenForWriting() && (afh.overwrite_existing || afh.create_if_not_exists)) {
			create_file();
			return;
		}
		throw;
	}
}

std::shared_ptr<AzureStorageContext> AzureDfsStorageFileSystem::CreateStorageContext(Context &context,
                                                                                     const std::string &path,
                                                                                     const AzureParsedUrl &parsed_url) {
	auto azure_options = ParseAzureOptions(context);

	return std::make_shared<AzureDfsContextState>(ConnectToDfsStorageAccount(context, path, parsed_url), azure_options);
}

} // namespace duckdb_azure
