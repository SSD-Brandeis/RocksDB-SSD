# Sources and the registration function come from auto_tune.mk, which RocksDB's CMakeLists.txt reads for every
# plugin; listing the sources here too would compile them twice.
set(auto_tune_TESTS
    auto_tune_recording_test.cc
    auto_tune_db_test.cc
    auto_tune_knobs_test.cc
    auto_tune_chain_test.cc
    methods/auto_tune_methods_test.cc
    PARENT_SCOPE)
set(auto_tune_HEADERS auto_tune.h PARENT_SCOPE)
