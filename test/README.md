# Testing the quack extension
This directory contains all the tests for the quack extension. The `sql` directory holds tests that are written as [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html). DuckDB aims to have most its tests in this format as SQL statements, so for the quack extension, this should probably be the goal too. However, client specific testing is also available.

The root makefile contains targets to build and run all of these tests. To run the SQLLogicTests:
```bash
make test
```

To run the python tests:
```sql
make test_python
```

For other client tests check the makefile in the root of this repository.

The `azure_metadata_cache_test` C++ target covers extended open metadata,
structured cache identity and lifetime, OneLake Blob/DFS workspace/item paths,
exclusive create, truncate, sync, close, and delete invalidation, old listings opened after
writes, synthetic directory names that overlap real blobs, in-flight reads
during mutations, ambiguous mutation failures, missing-object delete probes,
and trailing-slash directory hints without Azure credentials.
It is built with `BUILD_UNITTESTS` and runs in the local-test CI jobs:

```bash
build/release/test/azure_metadata_cache_test
```
