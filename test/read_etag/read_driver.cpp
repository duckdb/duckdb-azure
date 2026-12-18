// Reads an Azure file in two ranges through DuckDB's file system, optionally replacing it in between. SQL cannot
// replace a file between two reads of one query, so the tests open files here. Built and run by check_read_etag.py
// against build/release/src/libduckdb.so.
//
// Usage: read_driver <azure.duckdb_extension> <setup.sql> <op> <url> <content>
//   write <url> <content>  writes content to url (create or overwrite); prints "written"
//   read  <url> <content>  opens url for reading, reads its first half, overwrites url with content if it is not
//                          "-", then reads the second half on the same handle;
//                          prints "first=<bytes> second=<bytes>", or "first=<bytes> error: <message>"
//   glob  <url> <content>  as read, but opens the file from a glob of "<url>*" (its ETag comes from the listing)
#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"

#include <fstream>
#include <iostream>
#include <sstream>

using namespace duckdb;

static void Check(unique_ptr<QueryResult> res) {
	if (res->HasError()) {
		throw std::runtime_error(res->GetError());
	}
}

static void WriteFile(FileSystem &fs, const string &url, const string &content) {
	auto handle = fs.OpenFile(url, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	handle->Write((void *)content.data(), content.size());
	handle->Close();
}

int main(int argc, char **argv) {
	if (argc < 6) {
		std::cerr << "usage: read_driver <extension> <setup.sql> <op> <url> <content>\n";
		return 2;
	}
	string extension = argv[1], op = argv[3], url = argv[4], content = argv[5];
	std::ifstream setup_file(argv[2]);
	std::stringstream setup_buf;
	setup_buf << setup_file.rdbuf();
	string setup = "LOAD '" + extension + "';\n" + setup_buf.str();

	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
	config.SetOptionByName("autoload_known_extensions", Value::BOOLEAN(false));
	// Registered by httpfs, which these tests do not build; the azure extension honours it as well
	config.AddExtensionOption("unsafe_disable_etag_checks", "Disable checks on ETag consistency", LogicalType::BOOLEAN,
	                          Value(false));
	DuckDB db(nullptr, &config);
	Connection con(db);
	std::stringstream ss(setup);
	string line;
	while (std::getline(ss, line)) {
		if (!line.empty()) {
			Check(con.Query(line));
		}
	}

	try {
		con.context->RunFunctionInTransaction([&]() {
			auto &fs = FileSystem::GetFileSystem(*con.context);
			if (op == "write") {
				WriteFile(fs, url, content);
				std::cout << "written" << std::endl;
				return;
			}
			OpenFileInfo info(url);
			if (op == "glob") {
				auto matches = fs.Glob(url + "*");
				if (matches.size() != 1 || matches[0].path != url) {
					throw std::runtime_error("expected one match for " + url + "*");
				}
				info = matches[0];
			}
			// As parquet does: parallel access, so every read is a range read and nothing is buffered
			auto handle = fs.OpenFile(info, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
			auto size = handle->GetFileSize();
			auto half = size / 2;
			string first(half, '\0'), second(size - half, '\0');
			handle->Read((void *)first.data(), half, 0);
			std::cout << "first=" << first << " " << std::flush;
			if (content != "-") {
				WriteFile(fs, url, content);
			}
			try {
				handle->Read((void *)second.data(), size - half, half);
				std::cout << "second=" << second << std::endl;
			} catch (std::exception &e) {
				ErrorData error(e);
				std::cout << "error: " << error.RawMessage() << std::endl;
			}
		});
	} catch (std::exception &e) {
		ErrorData error(e);
		std::cout << "error: " << error.RawMessage() << std::endl;
		return 1;
	}
	return 0;
}
