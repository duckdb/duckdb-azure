#include "azure_filesystem.hpp"

#include <sstream>

#include "azure_storage_account_client.hpp"

#include <algorithm>
#include <azure/storage/common/storage_exception.hpp>
#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <random>

namespace duckdb_azure {

using namespace duckdb::cxx; // NOLINT

//----------------------------------------------------------------------------------------------------------------------
// Helpers
//----------------------------------------------------------------------------------------------------------------------

std::string Format(const char *format, ...) {
	va_list args;
	va_start(args, format);
	va_list copy;
	va_copy(copy, args);
	auto length = std::vsnprintf(nullptr, 0, format, copy);
	va_end(copy);
	std::string result;
	if (length > 0) {
		result.resize(static_cast<size_t>(length) + 1);
		std::vsnprintf(&result[0], result.size(), format, args);
		result.resize(static_cast<size_t>(length));
	}
	va_end(args);
	return result;
}

std::optional<Value> TryGetSetting(const Context &context, std::string_view name) {
	auto option = context.GetConfig().TryGetOption(name);
	if (!option || option->value.IsNull()) {
		return std::nullopt;
	}
	return std::move(option->value);
}

std::string GetSettingText(const Context &context, std::string_view name) {
	auto value = TryGetSetting(context, name);
	return value ? value->ToText() : std::string();
}

struct EngineIdentity {
	std::mutex lock;
	std::string platform;
	std::string source_id;
};

static EngineIdentity &GetEngineIdentity() {
	// Never destroyed: a query on another thread may still build a client while the process exits
	static auto *identity = new EngineIdentity();
	return *identity;
}

static std::string QueryText(Connection &connection, const std::string &sql) {
	auto result = connection.Execute(sql);
	auto chunk = result.FetchChunk();
	if (!chunk || chunk.GetRowCount() == 0) {
		return std::string();
	}
	return chunk.GetVector(0).GetValue(0).ToText();
}

void InitializeEngineIdentity(Context &context) {
	std::string platform;
	std::string source_id;
	try {
		auto connection = context.ConnectInTransaction();
		platform = QueryText(connection, "SELECT platform FROM pragma_platform()");
		source_id = QueryText(connection, "SELECT source_id FROM pragma_version()");
	} catch (const std::exception &) { // NOLINT: the user agent then names the version only
		return;
	}
	auto &identity = GetEngineIdentity();
	std::lock_guard<std::mutex> guard(identity.lock);
	identity.platform = std::move(platform);
	identity.source_id = std::move(source_id);
}

std::string DuckDBUserAgent(const Context &context) {
	auto &identity = GetEngineIdentity();
	std::string platform;
	std::string source_id;
	{
		std::lock_guard<std::mutex> guard(identity.lock);
		platform = identity.platform;
		source_id = identity.source_id;
	}
	auto user_agent = "duckdb/" + LibraryVersion() + "(" + platform + ")";
	for (auto setting : {"duckdb_api", "custom_user_agent"}) {
		auto text = GetSettingText(context, setting);
		if (!text.empty()) {
			user_agent += " " + text;
		}
	}
	if (!source_id.empty()) {
		user_agent += " " + source_id;
	}
	return user_agent;
}

//----------------------------------------------------------------------------------------------------------------------
// HTTP statistics and log
//----------------------------------------------------------------------------------------------------------------------

void AzureHttpStats::Reset() {
	head_count = 0;
	get_count = 0;
	put_count = 0;
	post_count = 0;
	total_bytes_received = 0;
	total_bytes_sent = 0;
}

bool AzureHttpStats::IsEmpty() const {
	return head_count == 0 && get_count == 0 && put_count == 0 && post_count == 0 && total_bytes_received == 0 &&
	       total_bytes_sent == 0;
}

static std::string BytesToHumanReadableString(idx_t bytes) {
	static const char *const UNITS[] = {"bytes", "KiB", "MiB", "GiB", "TiB", "PiB"};
	constexpr idx_t MULTIPLIER = 1024;
	idx_t parts[6] = {};
	parts[0] = bytes;
	for (idx_t i = 1; i < 6; i++) {
		parts[i] = parts[i - 1] / MULTIPLIER;
		parts[i - 1] %= MULTIPLIER;
	}
	for (idx_t i = 5; i >= 1; i--) {
		if (parts[i]) {
			auto fractional_part = (parts[i - 1] * 10) / MULTIPLIER;
			return std::to_string(parts[i]) + "." + std::to_string(fractional_part) + " " + UNITS[i];
		}
	}
	return std::to_string(bytes) + " bytes";
}

static std::string DrawPadded(const std::string &str, idx_t width) {
	if (str.size() > width) {
		return str.substr(0, width);
	}
	width -= str.size();
	auto half_spaces = width / 2;
	auto extra_left_space = width % 2 != 0 ? 1 : 0;
	return std::string(half_spaces + extra_left_space, ' ') + str + std::string(half_spaces, ' ');
}

void AzureHttpStats::WriteProfilingInformation(std::ostream &ss) const {
	std::string read = "in: " + BytesToHumanReadableString(total_bytes_received);
	std::string written = "out: " + BytesToHumanReadableString(total_bytes_sent);
	std::string head = "#HEAD: " + std::to_string(head_count.load());
	std::string get = "#GET: " + std::to_string(get_count.load());
	std::string put = "#PUT: " + std::to_string(put_count.load());
	std::string post = "#POST: " + std::to_string(post_count.load());

	constexpr idx_t TOTAL_BOX_WIDTH = 39;
	ss << "┌─────────────────────────────────────┐\n";
	ss << "│┌───────────────────────────────────┐│\n";
	ss << "││" + DrawPadded("Azure HTTP Stats", TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "││                                   ││\n";
	ss << "││" + DrawPadded(read, TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "││" + DrawPadded(written, TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "││" + DrawPadded(head, TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "││" + DrawPadded(get, TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "││" + DrawPadded(put, TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "││" + DrawPadded(post, TOTAL_BOX_WIDTH - 4) + "││\n";
	ss << "│└───────────────────────────────────┘│\n";
	ss << "└─────────────────────────────────────┘\n";
}

void AzureHttpLog::Add(AzureHttpLogRecord record) {
	std::lock_guard<std::mutex> guard(lock);
	if (records.size() < MAX_QUEUED) {
		records.push_back(std::move(record));
	}
}

//! The name DuckDB gives an HTTP status code in its HTTP log, e.g. 'OK_200'
static std::string StatusName(int status) {
	struct StatusNameEntry {
		int code;
		const char *name;
	};
	static const StatusNameEntry NAMES[] = {{100, "Continue_100"},
	                                        {101, "SwitchingProtocol_101"},
	                                        {102, "Processing_102"},
	                                        {103, "EarlyHints_103"},
	                                        {200, "OK_200"},
	                                        {201, "Created_201"},
	                                        {202, "Accepted_202"},
	                                        {203, "NonAuthoritativeInformation_203"},
	                                        {204, "NoContent_204"},
	                                        {205, "ResetContent_205"},
	                                        {206, "PartialContent_206"},
	                                        {207, "MultiStatus_207"},
	                                        {208, "AlreadyReported_208"},
	                                        {226, "IMUsed_226"},
	                                        {300, "MultipleChoices_300"},
	                                        {301, "MovedPermanently_301"},
	                                        {302, "Found_302"},
	                                        {303, "SeeOther_303"},
	                                        {304, "NotModified_304"},
	                                        {305, "UseProxy_305"},
	                                        {306, "unused_306"},
	                                        {307, "TemporaryRedirect_307"},
	                                        {308, "PermanentRedirect_308"},
	                                        {400, "BadRequest_400"},
	                                        {401, "Unauthorized_401"},
	                                        {402, "PaymentRequired_402"},
	                                        {403, "Forbidden_403"},
	                                        {404, "NotFound_404"},
	                                        {405, "MethodNotAllowed_405"},
	                                        {406, "NotAcceptable_406"},
	                                        {407, "ProxyAuthenticationRequired_407"},
	                                        {408, "RequestTimeout_408"},
	                                        {409, "Conflict_409"},
	                                        {410, "Gone_410"},
	                                        {411, "LengthRequired_411"},
	                                        {412, "PreconditionFailed_412"},
	                                        {413, "PayloadTooLarge_413"},
	                                        {414, "UriTooLong_414"},
	                                        {415, "UnsupportedMediaType_415"},
	                                        {416, "RangeNotSatisfiable_416"},
	                                        {417, "ExpectationFailed_417"},
	                                        {418, "ImATeapot_418"},
	                                        {421, "MisdirectedRequest_421"},
	                                        {422, "UnprocessableContent_422"},
	                                        {423, "Locked_423"},
	                                        {424, "FailedDependency_424"},
	                                        {425, "TooEarly_425"},
	                                        {426, "UpgradeRequired_426"},
	                                        {428, "PreconditionRequired_428"},
	                                        {429, "TooManyRequests_429"},
	                                        {431, "RequestHeaderFieldsTooLarge_431"},
	                                        {451, "UnavailableForLegalReasons_451"},
	                                        {500, "InternalServerError_500"},
	                                        {501, "NotImplemented_501"},
	                                        {502, "BadGateway_502"},
	                                        {503, "ServiceUnavailable_503"},
	                                        {504, "GatewayTimeout_504"},
	                                        {505, "HttpVersionNotSupported_505"},
	                                        {506, "VariantAlsoNegotiates_506"},
	                                        {507, "InsufficientStorage_507"},
	                                        {508, "LoopDetected_508"},
	                                        {510, "NotExtended_510"},
	                                        {511, "NetworkAuthenticationRequired_511"}};
	for (auto &entry : NAMES) {
		if (entry.code == status) {
			return entry.name;
		}
	}
	return "INVALID";
}

static Value HeadersValue(Factory &factory, const LogicalType &varchar,
                          const std::vector<std::pair<std::string, std::string>> &headers) {
	if (headers.empty()) {
		return Value::CreateMap(factory, varchar, varchar);
	}
	std::vector<std::pair<Value, Value>> entries;
	for (auto &header : headers) {
		entries.emplace_back(Value::Create(factory, varchar_t(header.first)),
		                     Value::Create(factory, varchar_t(header.second)));
	}
	return Value::CreateMap(factory, entries);
}

void AzureHttpLog::Flush(Context &context) {
	std::vector<AzureHttpLogRecord> taken;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (records.empty()) {
			return;
		}
		taken.swap(records);
	}
	auto &factory = context.GetFactory();
	auto varchar_type = factory.ParseType("VARCHAR");
	auto null_type = factory.ParseType("NULL");
	for (auto &record : taken) {
		std::vector<std::pair<std::string, Value>> request_fields;
		request_fields.emplace_back("type", Value::Create(factory, varchar_t(record.method)));
		request_fields.emplace_back("url", Value::Create(factory, varchar_t(record.url)));
		request_fields.emplace_back("start_time", Value::Create(factory, timestamp_tz_t {record.start_micros}));
		request_fields.emplace_back("duration_ms", Value::Create(factory, record.duration_ms));
		request_fields.emplace_back("headers", HeadersValue(factory, varchar_type, record.request_headers));

		std::vector<std::pair<std::string, Value>> top_fields;
		top_fields.emplace_back("request", Value::CreateStruct(factory, request_fields));
		if (record.has_response) {
			std::vector<std::pair<std::string, Value>> response_fields;
			response_fields.emplace_back("status", Value::Create(factory, varchar_t(StatusName(record.status))));
			response_fields.emplace_back("reason", Value::Create(factory, varchar_t(record.reason)));
			response_fields.emplace_back("headers", HeadersValue(factory, varchar_type, record.response_headers));
			top_fields.emplace_back("response", Value::CreateStruct(factory, response_fields));
		} else {
			top_fields.emplace_back("response", Value::CreateNull(factory, null_type));
		}
		context.Log(LogLevel::LOG_DEBUG, Value::CreateStruct(factory, top_fields).ToText(), "HTTP");
	}
}

AzureHttpLogScope::AzureHttpLogScope(VirtualFileSystem::Info &info, std::shared_ptr<AzureHttpLog> log_p)
    : context(info.TryGetContext()), log(std::move(log_p)) {
}

AzureHttpLogScope::~AzureHttpLogScope() {
	if (!context || !log) {
		return;
	}
	try {
		log->Flush(*context);
	} catch (...) { // NOLINT: a request that cannot be logged does not fail the operation
	}
}

//----------------------------------------------------------------------------------------------------------------------
// Connection state
//----------------------------------------------------------------------------------------------------------------------

static const char *const CONNECTION_STATE_KEY = "azure_connection_state";

AzureConnectionState &AzureConnectionState::Get(Context &context) {
	return context.GetOrCreateState<AzureConnectionState>(CONNECTION_STATE_KEY,
	                                                      [](Context &) { return new AzureConnectionState(); });
}

std::shared_ptr<AzureStorageContext> AzureConnectionState::FindStorageContext(const std::string &key) {
	std::lock_guard<std::mutex> guard(lock);
	auto entry = storage_contexts.find(key);
	return entry == storage_contexts.end() ? nullptr : entry->second;
}

idx_t AzureConnectionState::AddStorageContext(const std::string &key,
                                              std::shared_ptr<AzureStorageContext> storage_context) {
	std::lock_guard<std::mutex> guard(lock);
	storage_contexts[key] = std::move(storage_context);
	return storage_contexts.size();
}

std::shared_ptr<AzureHttpStats> AzureConnectionState::EnableHttpStats() {
	std::lock_guard<std::mutex> guard(lock);
	if (!http_stats) {
		http_stats = std::make_shared<AzureHttpStats>();
	}
	return http_stats;
}

void AzureConnectionState::OnQueryEnd(Context &, std::optional<std::string_view>) {
	// The clients are made again for the next query: its secrets and settings may be others
	std::unordered_map<std::string, std::shared_ptr<AzureStorageContext>> ended;
	std::shared_ptr<AzureHttpStats> stats;
	{
		std::lock_guard<std::mutex> guard(lock);
		ended.swap(storage_contexts);
		stats = http_stats;
	}
	if (stats) {
		stats->Reset();
	}
}

void AzureConnectionState::OnProfile(ProfileWriter &writer) {
	std::shared_ptr<AzureHttpStats> stats;
	{
		std::lock_guard<std::mutex> guard(lock);
		stats = http_stats;
	}
	if (!stats) {
		return;
	}
	std::ostringstream text;
	stats->WriteProfilingInformation(text);
	writer.Write(text.str());
}

//----------------------------------------------------------------------------------------------------------------------
// Files
//----------------------------------------------------------------------------------------------------------------------

AzureFile::AzureFile(AzureStorageFileSystem &fs, std::string path_p, const std::vector<FileFlags> &flags,
                     const AzureOptions &options)
    : fs(fs), path(std::move(path_p)), options(options) {
	for (auto flag : flags) {
		switch (flag) {
		case FileFlags::READ:
			read = true;
			break;
		case FileFlags::WRITE:
			write = true;
			break;
		case FileFlags::FILE_CREATE:
			create_if_not_exists = true;
			break;
		case FileFlags::FILE_CREATE_NEW:
			overwrite_existing = true;
			break;
		case FileFlags::EXCLUSIVE_CREATE:
			exclusive_create = true;
			break;
		case FileFlags::PARALLEL_ACCESS:
			parallel_access = true;
			break;
		case FileFlags::NULL_IF_NOT_EXISTS:
			null_if_not_exists = true;
			break;
		default:
			break;
		}
	}
}

void AzureFile::Load() {
	try {
		fs.LoadRemoteFileInfo(*this);
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && null_if_not_exists) {
			throw FileNotFoundException(Format(
			    "AzureStorageFileSystem open file '%s' failed with code '%s', Reason Phrase: '%s', Message: '%s'",
			    path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str(),
			    AzureStorageFileSystem::DescribeStorageError(e).c_str()));
		}
		throw IOException(
		    Format("AzureStorageFileSystem open file '%s' failed with code '%s', Reason Phrase: '%s', Message: '%s'",
		           path.c_str(), e.ErrorCode.c_str(), e.ReasonPhrase.c_str(),
		           AzureStorageFileSystem::DescribeStorageError(e).c_str()));
	} catch (const Exception &) {
		throw;
	} catch (const std::exception &e) {
		throw IOException(Format("AzureStorageFileSystem could not open file: '%s', unknown error occurred, this could "
		                         "mean the credentials used were wrong. Original error message: '%s' ",
		                         path.c_str(), e.what()));
	}
}

idx_t AzureFile::ReadAt(void *buffer, idx_t nr_bytes, idx_t location) {
	if (location >= length) {
		return 0;
	}
	nr_bytes = std::min<idx_t>(nr_bytes, length - location);
	if (nr_bytes == 0) {
		return 0;
	}

	// Don't buffer when the file is read in parallel
	if (parallel_access) {
		ReadRange(location, static_cast<char *>(buffer), nr_bytes);
		return nr_bytes;
	}
	if (!read_buffer) {
		read_buffer = std::unique_ptr<uint8_t[]>(new uint8_t[options.read_buffer_size]);
	}

	idx_t to_read = nr_bytes;
	idx_t buffer_offset = 0;
	if (location >= buffer_start && location < buffer_end) {
		file_offset = location;
		buffer_idx = location - buffer_start;
		buffer_available = (buffer_end - buffer_start) - buffer_idx;
	} else {
		// reset buffer
		buffer_available = 0;
		buffer_idx = 0;
		file_offset = location;
	}
	while (to_read > 0) {
		auto buffer_read_len = std::min<idx_t>(buffer_available, to_read);
		if (buffer_read_len > 0) {
			memcpy(static_cast<char *>(buffer) + buffer_offset, read_buffer.get() + buffer_idx, buffer_read_len);

			buffer_offset += buffer_read_len;
			to_read -= buffer_read_len;

			buffer_idx += buffer_read_len;
			buffer_available -= buffer_read_len;
			file_offset += buffer_read_len;
		}

		if (to_read > 0 && buffer_available == 0) {
			auto new_buffer_available = std::min<idx_t>(options.read_buffer_size, length - file_offset);

			// Bypass buffer if we read more than buffer size
			if (to_read > new_buffer_available) {
				ReadRange(location + buffer_offset, static_cast<char *>(buffer) + buffer_offset, to_read);
				buffer_available = 0;
				buffer_idx = 0;
				file_offset += to_read;
				break;
			}
			ReadRange(file_offset, reinterpret_cast<char *>(read_buffer.get()), new_buffer_available);
			buffer_available = new_buffer_available;
			buffer_idx = 0;
			buffer_start = file_offset;
			buffer_end = buffer_start + new_buffer_available;
		}
	}
	return nr_bytes;
}

idx_t AzureFile::WriteAt(const void *buffer, idx_t size, idx_t location) {
	if (!write) {
		throw InternalException("Write called on file opened in read mode");
	}
	if (location != write_offset) {
		throw InternalException("Write supported only sequentially");
	}
	const idx_t block_size = options.write_block_size;
	auto *src = static_cast<const uint8_t *>(buffer);
	idx_t remaining = size;
	while (remaining > 0) {
		if (!write_buffer) {
			write_buffer = std::unique_ptr<uint8_t[]>(new uint8_t[block_size]);
		}
		idx_t to_copy = std::min<idx_t>(block_size - write_buffer_offset, remaining);
		memcpy(write_buffer.get() + write_buffer_offset, src, to_copy);
		write_buffer_offset += to_copy;
		src += to_copy;
		remaining -= to_copy;

		if (write_buffer_offset == block_size) {
			StageWriteBuffer();
			if (options.write_staged_blocks_per_commit > 0 &&
			    staged_block_count >= options.write_staged_blocks_per_commit) {
				Sync();
			}
		}
	}
	write_offset += size;
	length += size;
	return size;
}

//----------------------------------------------------------------------------------------------------------------------
// File system
//----------------------------------------------------------------------------------------------------------------------

bool AzureStorageFileSystem::WantsExclusiveCreate(const AzureFile &file) {
	return file.exclusive_create && file.write && (file.create_if_not_exists || file.overwrite_existing);
}

std::string AzureStorageFileSystem::DescribeStorageError(const Azure::Storage::StorageException &e) {
	if (!e.Message.empty()) {
		return e.Message;
	}
	if (e.ErrorCode == "ContainerNotFound") {
		return "The specified container does not exist.";
	}
	if (e.ErrorCode == "BlobNotFound") {
		return "The specified blob does not exist.";
	}
	if (e.ErrorCode == "PathNotFound") {
		return "The specified path does not exist.";
	}
	return e.ReasonPhrase;
}

bool AzureStorageFileSystem::IsAlreadyExists(const Azure::Storage::StorageException &e) {
	// Azure answers a create with If-None-Match: * on an existing path with 409 BlobAlreadyExists (Blob) or
	// 409 PathAlreadyExists (DFS). The request carries no other precondition, so a 412 (ConditionNotMet, or
	// LeaseIdMissing on a leased blob) also means that the path exists.
	const auto status = int(e.StatusCode);
	return status == 412 ||
	       (status == 409 && (e.ErrorCode == "BlobAlreadyExists" || e.ErrorCode == "PathAlreadyExists"));
}

const std::string AzureStorageFileSystem::EXCLUSIVE_CREATE_TOKEN_KEY = "duckdb_exclusive_create";

std::string AzureStorageFileSystem::NewExclusiveCreateToken() {
	static std::mutex token_lock;
	static std::mt19937_64 generator {std::random_device {}()};
	uint64_t high;
	uint64_t low;
	{
		std::lock_guard<std::mutex> guard(token_lock);
		high = generator();
		low = generator();
	}
	return Format("%016llx%016llx", static_cast<unsigned long long>(high), static_cast<unsigned long long>(low));
}

bool AzureStorageFileSystem::HasExclusiveCreateToken(const Azure::Storage::Metadata &metadata,
                                                     const std::string &token) {
	auto it = metadata.find(EXCLUSIVE_CREATE_TOKEN_KEY); // NOTE: Metadata is case-insensitive
	return it != metadata.end() && it->second == token;
}

Context &AzureStorageFileSystem::RequireContext(Info &info, const char *operation) {
	auto context = info.TryGetContext();
	if (!context) {
		throw InternalException(Format("Unsupported(INTERNAL): cannot %s without a query context", operation));
	}
	return *context;
}

static std::string GetContextKeyPath(const std::optional<Secret> &secret, const AzureParsedUrl &parsed) {
	// The account part of the context key: {storage_account}.{endpoint}, or whichever of the two is known.
	// Taken from the URL when it is fully qualified, else from the secret; "" when neither is known.
	std::string account;
	std::string endpoint;

	if (parsed.is_fully_qualified) {
		account = parsed.storage_account_name;
		endpoint = parsed.endpoint;
	} else if (secret) {
		// no storage account? map it from the secret if possible
		auto account_from_secret = secret->GetValue("account_name");
		if (account_from_secret && !account_from_secret->IsNull()) {
			account = account_from_secret->ToText();
		}
		auto endpoint_from_secret = secret->GetValue("endpoint");
		if (endpoint_from_secret && !endpoint_from_secret->IsNull()) {
			endpoint = endpoint_from_secret->ToText();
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

static std::string GetContextCredentialKey(const std::optional<Secret> &secret) {
	if (!secret) {
		// Settings-based access (no secret), which may still be authenticated
		return "no-secret";
	}
	return secret->GetStorage() + "." + secret->GetName() + "/" + secret->GetProvider();
}

std::shared_ptr<AzureStorageContext>
AzureStorageFileSystem::GetOrCreateStorageContext(Context &context, const std::string &path,
                                                  const AzureParsedUrl &parsed_url) {
	auto &state = AzureConnectionState::Get(context);

	bool azure_context_caching = true;
	auto caching_setting = TryGetSetting(context, "azure_context_caching");
	if (caching_setting) {
		azure_context_caching = caching_setting->Get<bool>();
	}

	if (azure_context_caching) {
		auto secret = LookupSecret(context, path);
		std::string key_path = GetContextKeyPath(secret, parsed_url);

		// Ok, now use account in key, or otherwise skip the cache
		if (!key_path.empty()) {
			// A client built for another secret (or none) on the same account must not serve this path
			auto context_key = GetContextPrefix() + key_path + "#" + GetContextCredentialKey(secret);
			auto result = state.FindStorageContext(context_key);
			if (result) {
				return result;
			}
			result = CreateStorageContext(context, path, parsed_url);
			auto entries = state.AddStorageContext(context_key, result);
			context.Log(LogLevel::LOG_DEBUG,
			            Format("azure context cache: %llu entries after adding %s", entries, context_key.c_str()));
			return result;
		}
	}

	return CreateStorageContext(context, path, parsed_url);
}

std::string AzureStorageFileSystem::AsDirectoryPath(const std::string &path) {
	return !path.empty() && path.back() == '/' ? path : path + "/";
}

AzureParsedUrl AzureStorageFileSystem::ParseStatUrl(const std::string &path) {
	try {
		return ParseUrl(path);
	} catch (const Exception &) {
		if (!path.empty() && path.back() == '/') {
			throw;
		}
		try {
			return ParseUrl(AsDirectoryPath(path));
		} catch (const Exception &) {
			// report the path as it was given
			return ParseUrl(path);
		}
	}
}

AzureOptions AzureStorageFileSystem::ParseAzureOptions(const Context &context) {
	AzureOptions options;

	auto concurrency = TryGetSetting(context, "azure_read_transfer_concurrency");
	if (concurrency) {
		options.read_transfer_concurrency = concurrency->Get<int32_t>();
	}

	auto chunk_size = TryGetSetting(context, "azure_read_transfer_chunk_size");
	if (chunk_size) {
		options.read_transfer_chunk_size = chunk_size->Get<int64_t>();
	}

	auto buffer_size = TryGetSetting(context, "azure_read_buffer_size");
	if (buffer_size) {
		options.read_buffer_size = buffer_size->Get<uint64_t>();
	}

	auto write_block_size = TryGetSetting(context, "azure_write_block_size");
	if (write_block_size) {
		auto size = write_block_size->Get<uint64_t>();
		if (size > AzureOptions::WRITE_BLOCK_SIZE_MAX) {
			throw InvalidInputException("azure_write_block_size must be at most 4000 MiB");
		}
		options.write_block_size = (size > 0) ? size : AzureOptions::WRITE_BLOCK_SIZE_DEFAULT;
	}

	auto staged_blocks = TryGetSetting(context, "azure_write_staged_blocks_per_commit");
	if (staged_blocks) {
		options.write_staged_blocks_per_commit = staged_blocks->Get<uint64_t>();
	}

	return options;
}

std::vector<std::string> AzureStorageFileSystem::StatSecretPaths(Context &context, const std::string &path) {
	if (!path.empty() && path.back() == '/') {
		return {path};
	}
	auto directory_path = AsDirectoryPath(path);
	auto directory_secret = context.LookupSecret(directory_path, "azure");
	if (!directory_secret) {
		return {path};
	}
	auto file_secret = context.LookupSecret(path, "azure");
	if (file_secret && file_secret->GetName() == directory_secret->GetName() &&
	    file_secret->GetStorage() == directory_secret->GetStorage()) {
		return {path};
	}
	return {directory_path, path};
}

int64_t AzureStorageFileSystem::ToTimestamp(const Azure::DateTime &dt) {
	auto time_point = static_cast<std::chrono::system_clock::time_point>(dt);
	return std::chrono::duration_cast<std::chrono::microseconds>(time_point.time_since_epoch()).count();
}

std::string AzureStorageFileSystem::StripETagQuotes(std::string etag) {
	if (etag.size() >= 2 && etag.front() == '"' && etag.back() == '"') {
		return etag.substr(1, etag.size() - 2);
	}
	return etag;
}

void AzureStorageFileSystem::SetMetadata(FileMetadata &metadata, std::optional<idx_t> size, int64_t last_modified,
                                         const std::string &etag) {
	if (size) {
		metadata.SetSize(*size);
	}
	metadata.SetLastModified(timestamp_t {last_modified});
	if (!etag.empty()) {
		metadata.SetVersionTag(etag);
	}
}

void AzureStorageFileSystem::AddListingEntry(FileListing &listing, const std::string &path, FileType type,
                                             std::optional<idx_t> size, int64_t last_modified,
                                             const std::string &etag) {
	auto metadata = FileMetadata::Create();
	metadata.SetType(type);
	SetMetadata(metadata, size, last_modified, etag);
	listing.AddEntry(path, type, metadata.AsView());
}

// taken from s3fs.cpp TODO: deduplicate!
bool AzureStorageFileSystem::MatchGlob(std::vector<std::string>::const_iterator key,
                                       std::vector<std::string>::const_iterator key_end,
                                       std::vector<std::string>::const_iterator pattern,
                                       std::vector<std::string>::const_iterator pattern_end) {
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
		if (!GlobMatch(*key, *pattern)) {
			return false;
		}
		key++;
		pattern++;
	}
	return key == key_end && pattern == pattern_end;
}

//----------------------------------------------------------------------------------------------------------------------
// Callbacks
//----------------------------------------------------------------------------------------------------------------------

static AzureStorageFileSystem &FileSystemOf(VirtualFileSystem::Info &info) {
	return *info.GetUserData<AzureFileSystemRef>().fs;
}

//! The log the clients of the connection of a callback record their requests in
static std::shared_ptr<AzureHttpLog> ConnectionLog(VirtualFileSystem::Info &info) {
	auto context = info.TryGetContext();
	if (!context || context->GetScope() != ContextScope::CONNECTION) {
		return nullptr;
	}
	return AzureConnectionState::Get(*context).GetHttpLog();
}

static std::unique_ptr<VirtualFile> OpenCallback(VirtualFileSystem::OpenInput &input) {
	AzureHttpLogScope log_scope(input, ConnectionLog(input));
	auto file = FileSystemOf(input).Open(input);
	file->As<AzureFile>().http_log = ConnectionLog(input);
	return file;
}

static std::optional<FileMetadata> StatCallback(VirtualFileSystem::Info &info, std::string_view path) {
	AzureHttpLogScope log_scope(info, ConnectionLog(info));
	auto metadata = FileMetadata::Create();
	if (!FileSystemOf(info).Stat(info, path, metadata)) {
		return std::nullopt;
	}
	return metadata;
}

static FileListing ListCallback(VirtualFileSystem::Info &info, std::string_view path) {
	AzureHttpLogScope log_scope(info, ConnectionLog(info));
	auto listing = FileListing::Create();
	FileSystemOf(info).List(info, path, listing);
	return listing;
}

static FileListing GlobCallback(VirtualFileSystem::Info &info, std::string_view pattern) {
	AzureHttpLogScope log_scope(info, ConnectionLog(info));
	auto listing = FileListing::Create();
	FileSystemOf(info).Glob(info, pattern, listing);
	return listing;
}

static void RemoveFileCallback(VirtualFileSystem::Info &info, std::string_view path) {
	AzureHttpLogScope log_scope(info, ConnectionLog(info));
	FileSystemOf(info).RemoveFile(info, path);
}

static void CreateDirectoryCallback(VirtualFileSystem::Info &info, std::string_view path) {
	AzureHttpLogScope log_scope(info, ConnectionLog(info));
	FileSystemOf(info).CreateDirectory(info, path);
}

static idx_t FileReadAtCallback(VirtualFileSystem::Info &info, VirtualFile &file, void *buffer, idx_t size,
                                idx_t location) {
	auto &azure_file = file.As<AzureFile>();
	AzureHttpLogScope log_scope(info, azure_file.http_log);
	return azure_file.ReadAt(buffer, size, location);
}

static idx_t FileWriteAtCallback(VirtualFileSystem::Info &info, VirtualFile &file, const void *buffer, idx_t size,
                                 idx_t location) {
	auto &azure_file = file.As<AzureFile>();
	AzureHttpLogScope log_scope(info, azure_file.http_log);
	return azure_file.WriteAt(buffer, size, location);
}

static FileMetadata FileStatCallback(VirtualFileSystem::Info &, VirtualFile &file_p) {
	auto &file = file_p.As<AzureFile>();
	auto metadata = FileMetadata::Create();
	metadata.SetType(file.file_type == FileType::INVALID ? FileType::REGULAR : file.file_type);
	AzureStorageFileSystem::SetMetadata(metadata, file.length, file.last_modified, file.etag);
	return metadata;
}

static void FileSyncCallback(VirtualFileSystem::Info &info, VirtualFile &file) {
	auto &azure_file = file.As<AzureFile>();
	AzureHttpLogScope log_scope(info, azure_file.http_log);
	azure_file.Sync();
}

static void FileCloseCallback(VirtualFileSystem::Info &info, VirtualFile &file) {
	auto &azure_file = file.As<AzureFile>();
	AzureHttpLogScope log_scope(info, azure_file.http_log);
	azure_file.Close();
}

void AzureStorageFileSystem::RegisterCallbacks(VirtualFileSystem &vfs, Extension &extension) {
	vfs.SetUserData<AzureFileSystemRef>(AzureFileSystemRef {shared_from_this()})
	    .SetFileOpenCallback(OpenCallback)
	    .SetStatCallback(StatCallback)
	    .SetListCallback(ListCallback)
	    .SetGlobCallback(GlobCallback)
	    .SetRemoveFileCallback(RemoveFileCallback)
	    .SetCreateDirectoryCallback(CreateDirectoryCallback)
	    .SetFileReadAtCallback(FileReadAtCallback)
	    .SetFileWriteAtCallback(FileWriteAtCallback)
	    .SetFileStatCallback(FileStatCallback)
	    .SetFileSyncCallback(FileSyncCallback)
	    .SetFileCloseCallback(FileCloseCallback);
	vfs.Register(extension);
}

} // namespace duckdb_azure
