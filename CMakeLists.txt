cmake_minimum_required(VERSION 3.5...3.29)

# Set extension name here
set(TARGET_NAME azure)

project(${TARGET_NAME})
include_directories(src/include)
include_directories(${DUCKDB_MODULE_BASE_DIR}/tools/cpp)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED True)

set(EXTENSION_SOURCES
    src/azure_extension.cpp
    src/azure_secret.cpp
    src/azure_filesystem.cpp
    src/azure_glob.cpp
    src/azure_storage_account_client.cpp
    src/azure_blob_filesystem.cpp
    src/azure_dfs_filesystem.cpp
    src/http_logging_policy.cpp
    src/http_state_policy.cpp
    src/azure_parsed_url.cpp)

find_package(azure-identity-cpp CONFIG)
find_package(azure-storage-blobs-cpp CONFIG)
find_package(azure-storage-files-datalake-cpp CONFIG)

if(NOT ${azure-identity-cpp_FOUND}
   OR NOT ${azure-storage-blobs-cpp_FOUND}
   OR NOT ${azure-storage-files-datalake-cpp_FOUND})
  message(FATAL_ERROR "Azure SDK not found, did you set up vcpkg correctly?")
endif()

# The extension is written against the stable C++ API, so it only has a loadable flavor
build_loadable_extension_capi_unstable(${TARGET_NAME} "" ${EXTENSION_SOURCES})
target_link_libraries(
  ${TARGET_NAME}_loadable_extension duckdb_cpp_api_loadable
  Azure::azure-identity Azure::azure-storage-blobs
  Azure::azure-storage-files-datalake)
target_compile_definitions(${TARGET_NAME}_loadable_extension
                           PRIVATE DUCKDB_CPP_API_LOADABLE)
