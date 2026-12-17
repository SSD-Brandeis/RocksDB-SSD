#include "plugin/auto_tune/validate.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <functional>
#include <set>
#include <thread>

#include "plugin/auto_tune/json.h"
#include "port/port.h"
#include "rocksdb/convenience.h"
#include "util/string_util.h"

#ifndef OS_WIN
#include <unistd.h>
#endif

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

// Memtables, caches and dictionary buffers may use up to this share of the
// machine's memory (src/llsm/validation/rules/hardware.py).
constexpr double kMemoryBudget = 0.8;

std::string Db(const char* name) { return std::string("DBOptions.") + name; }
std::string Cf(const char* name) {
  return std::string("ColumnFamilyOptions.") + name;
}
std::string Acf(const char* name) {
  return std::string("AdvancedColumnFamilyOptions.") + name;
}
std::string Bbt(const char* name) {
  return std::string(
             "ColumnFamilyOptions.table_factory.BlockBasedTableOptions.") +
         name;
}

const char kDbOpen[] = "db/db_impl/db_impl_open.cc";
const char kMemtable[] = "db/memtable.cc";
const char kColumnFamily[] = "db/column_family.cc";
const char kDbImpl[] = "db/db_impl/db_impl.cc";
const char kTableFactory[] =
    "table/block_based/block_based_table_factory.cc";
const char kAdvanced[] = "include/rocksdb/advanced_options.h";
const char kTableHeader[] = "include/rocksdb/table.h";
const char kCompressionHeader[] = "include/rocksdb/compression_type.h";

std::string Ref(const char* file, int line) {
  return std::string(file) + ":" + std::to_string(line);
}

// The values a rule reads: the knobs with the change on top, the change, the
// machine. Reading a value that is not known marks the rule as skipped.
class RuleEnv {
 public:
  RuleEnv(const Settings& merged, const Settings& change,
          const Machine& machine)
      : merged_(merged), change_(change), machine_(machine) {}

  const std::string& Text(const std::string& name) {
    const Settings::const_iterator found = merged_.find(name);
    if (found == merged_.end()) {
      unknown_ = true;
      return empty_;
    }
    return found->second;
  }
  double Number(const std::string& name) {
    double value = 0;
    if (!ParseDouble(Text(name), &value)) {
      unknown_ = true;
    }
    return value;
  }
  bool Flag(const std::string& name) {
    bool value = false;
    if (!ParseBool(Text(name), &value)) {
      unknown_ = true;
    }
    return value;
  }
  bool Is(const std::string& name, const char* value) {
    return Text(name) == value;
  }
  bool IsSet(const std::string& name) const {
    return change_.count(name) > 0;
  }
  bool AnySet(const std::string& prefix) const {
    for (const std::pair<const std::string, std::string>& entry : change_) {
      if (entry.first.rfind(prefix + ".", 0) == 0) {
        return true;
      }
    }
    return false;
  }
  double Cores() {
    unknown_ = unknown_ || machine_.cores == 0;
    return machine_.cores;
  }
  double MemoryBytes() {
    unknown_ = unknown_ || machine_.memory_bytes == 0;
    return static_cast<double>(machine_.memory_bytes);
  }
  double OpenFilesLimit() {
    unknown_ = unknown_ || machine_.open_files_limit < 0;
    return static_cast<double>(machine_.open_files_limit);
  }
  double HugePages() {
    unknown_ = unknown_ || machine_.huge_pages < 0;
    return static_cast<double>(machine_.huge_pages);
  }

  void Reset() { unknown_ = false; }
  bool unknown() const { return unknown_; }

 private:
  const Settings& merged_;
  const Settings& change_;
  const Machine& machine_;
  const std::string empty_;
  bool unknown_ = false;
};

enum class Effect : uint8_t {
  kRejected,
  kRewritten,
  kExceedsHardware,
  kIgnored,
  kPolicy,
};

const char* EffectText(Effect effect) {
  switch (effect) {
    case Effect::kRejected:
      return "otherwise RocksDB refuses the config";
    case Effect::kRewritten:
      return "otherwise RocksDB silently changes a value";
    case Effect::kExceedsHardware:
      return "otherwise it exceeds this machine";
    case Effect::kIgnored:
      return "otherwise the setting has no effect";
    case Effect::kPolicy:
      return "the tuner never removes the filter";
  }
  return "";
}

using Test = std::function<bool(RuleEnv&)>;

// One dependency between knobs: when `when` holds, `then` must hold.
struct Rule {
  std::string code;
  Effect effect;
  Provenance provenance;
  std::string ref;
  // `then` in words, for the message.
  std::string text;
  // A change to one of these knobs, or to a knob below one of the prefixes,
  // checks the rule.
  std::vector<std::string> knobs;
  std::vector<std::string> prefixes;
  Test when;
  Test then;
};

bool Always(RuleEnv& /*env*/) { return true; }

bool PowerOfTwo(double value) {
  if (value <= 0) {
    return false;
  }
  const uint64_t integer = static_cast<uint64_t>(value);
  return static_cast<double>(integer) == value &&
         (integer & (integer - 1)) == 0;
}

double BlockCacheBytes(RuleEnv& env) {
  const std::string& cache = env.Text(Bbt("block_cache"));
  if (cache == "LRUCacheOptions") {
    return env.Number(Bbt("block_cache.LRUCacheOptions.capacity"));
  }
  if (cache == "HyperClockCacheOptions") {
    return env.Number(Bbt("block_cache.HyperClockCacheOptions.capacity"));
  }
  if (cache == "TieredCacheOptions") {
    return env.Number(Bbt("block_cache.TieredCacheOptions.total_capacity"));
  }
  return 0;
}

double RowCacheBytes(RuleEnv& env) {
  if (env.Text(Db("row_cache")) == "LRUCacheOptions") {
    return env.Number(Db("row_cache.LRUCacheOptions.capacity"));
  }
  return 0;
}

bool Compresses(const std::string& codec) {
  return codec != "kNoCompression" && codec != "kDisableCompressionOption";
}

double DictionaryBuffer(RuleEnv& env, const std::string& opts, bool compresses,
                        double output) {
  if (!compresses || env.Number(opts + ".max_dict_bytes") <= 0) {
    return 0;
  }
  const double limit = env.Number(opts + ".max_dict_buffer_bytes");
  return limit > 0 ? std::min(limit, output) : output;
}

// Data blocks table builders hold to sample a dictionary from
// (BlockBasedTableBuilder's buffered state): a flush's whole output, a
// compaction's output files up to twice target_file_size_base, each up to
// max_dict_buffer_bytes; one builder per flush and compaction thread
// (DBImpl::GetBGJobLimits).
double DictionaryBufferBytes(RuleEnv& env) {
  bool upper = false;
  const std::string& per_level = env.Text(Acf("compression_per_level"));
  if (per_level.empty()) {
    upper = Compresses(env.Text(Cf("compression")));
  } else {
    for (const std::string& codec : StringSplit(per_level, ':')) {
      upper = upper || (!codec.empty() && Compresses(codec));
    }
  }
  const std::string& bottom_codec = env.Text(Cf("bottommost_compression"));
  const bool bottom = bottom_codec == "kDisableCompressionOption"
                          ? upper
                          : Compresses(bottom_codec);
  const std::string opts = Cf("compression_opts");
  const std::string bottom_opts =
      env.Flag(Cf("bottommost_compression_opts.enabled"))
          ? Cf("bottommost_compression_opts")
          : opts;
  const double jobs = env.Number(Db("max_background_jobs"));
  const double flushes = std::max(1.0, std::floor(jobs / 4));
  const double compactions = std::max(1.0, jobs - flushes);
  const double output = 2 * env.Number(Acf("target_file_size_base"));
  const double flush = DictionaryBuffer(env, opts, upper,
                                        env.Number(Cf("write_buffer_size")));
  const double compaction =
      std::max(DictionaryBuffer(env, opts, upper, output),
               DictionaryBuffer(env, bottom_opts, bottom, output));
  return flushes * flush + compactions * compaction;
}

// A memtable flushes once its arena passes write_buffer_size by more than 0.6
// of a block, and holds at least one block (db/memtable.cc:295); an arena
// block of 0 is write_buffer_size / 8 (db/column_family.cc:241).
double MemtableBytes(RuleEnv& env) {
  const double size = env.Number(Cf("write_buffer_size"));
  const double set = env.Number(Acf("arena_block_size"));
  const double block = set > 0 ? set : size / 8;
  return std::max(size + 0.6 * block, block);
}

// A flush that mempurges writes into one more memtable while the ones it
// purges are still held (db/flush_job.cc:505).
double MemtableCount(RuleEnv& env) {
  return env.Number(Acf("max_write_buffer_number")) +
         (env.Number(Acf("experimental_mempurge_threshold")) > 0 ? 1 : 0);
}

double MemoryUse(RuleEnv& env) {
  return MemtableBytes(env) * MemtableCount(env) +
         BlockCacheBytes(env) + RowCacheBytes(env) +
         DictionaryBufferBytes(env);
}

// The rules of src/llsm/validation/rules/ that read a live knob, and the
// tuner's own policy. Each keeps the Python rule's code.
std::vector<Rule>* BuildRules() {
  const std::string fifo = "kCompactionStyleFIFO";
  const std::string style = Acf("compaction_style");
  std::vector<Rule>* rules = new std::vector<Rule>();
  std::vector<Rule>& r = *rules;

  r.push_back({"arena-block-exceeds-write-buffer",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kMemtable, 241),
               "arena_block_size <= write_buffer_size: a new memtable with a "
               "larger arena block is already full, so every write switches "
               "memtables",
               {Acf("arena_block_size"), Cf("write_buffer_size")},
               {},
               [](RuleEnv& e) { return e.Number(Acf("arena_block_size")) > 0; },
               [](RuleEnv& e) {
                 return e.Number(Acf("arena_block_size")) <=
                        e.Number(Cf("write_buffer_size"));
               }});
  r.push_back({"unordered-write-excludes-successive-merges",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kColumnFamily, 1516),
               "unordered_write needs max_successive_merges == 0",
               {Db("unordered_write"), Acf("max_successive_merges")},
               {},
               [](RuleEnv& e) { return e.Flag(Db("unordered_write")); },
               [](RuleEnv& e) {
                 return e.Number(Acf("max_successive_merges")) == 0;
               }});
  r.push_back({"direct-writes-need-write-buffer",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kDbOpen, 303),
               "direct writes need writable_file_max_buffer_size > 0",
               {Db("use_direct_io_for_flush_and_compaction"),
                Db("writable_file_max_buffer_size")},
               {},
               [](RuleEnv& e) {
                 return e.Flag(Db("use_direct_io_for_flush_and_compaction"));
               },
               [](RuleEnv& e) {
                 return e.Number(Db("writable_file_max_buffer_size")) > 0;
               }});
  r.push_back({"zstd-trainer-needs-dictionary",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kColumnFamily, 171),
               "compression_opts.zstd_max_train_bytes > 0 needs "
               "compression_opts.max_dict_bytes > 0",
               {Cf("compression_opts.zstd_max_train_bytes"),
                Cf("compression_opts.max_dict_bytes")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Cf("compression_opts.zstd_max_train_bytes")) >
                        0;
               },
               [](RuleEnv& e) {
                 return e.Number(Cf("compression_opts.max_dict_bytes")) > 0;
               }});
  r.push_back({"fifo-needs-all-files-open",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kColumnFamily, 1625),
               "FIFO compaction needs max_open_files == -1",
               {style, Db("max_open_files")},
               {},
               [=](RuleEnv& e) { return e.Is(style, fifo.c_str()); },
               [](RuleEnv& e) { return e.Number(Db("max_open_files")) == -1; }});
  r.push_back(
      {"universal-read-amp-below-trigger",
       Effect::kRejected,
       Provenance::kSource,
       Ref(kColumnFamily, 1695),
       "compaction_options_universal.max_read_amp >= "
       "level0_file_num_compaction_trigger",
       {style, Acf("compaction_options_universal.max_read_amp"),
        Cf("level0_file_num_compaction_trigger")},
       {},
       [=](RuleEnv& e) {
         return e.Is(style, "kCompactionStyleUniversal") &&
                e.Number(Acf("compaction_options_universal.max_read_amp")) > 0;
       },
       [](RuleEnv& e) {
         return e.Number(Acf("compaction_options_universal.max_read_amp")) >=
                e.Number(Cf("level0_file_num_compaction_trigger"));
       }});
  r.push_back({"hash-index-needs-prefix-extractor",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 672),
               "index_type kHashSearch needs a prefix_extractor",
               {Bbt("index_type"), Cf("prefix_extractor")},
               {},
               [](RuleEnv& e) { return e.Is(Bbt("index_type"), "kHashSearch"); },
               [](RuleEnv& e) {
                 return !e.Is(Cf("prefix_extractor"), "nullptr");
               }});
  r.push_back({"cached-index-needs-block-cache",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 686),
               "cache_index_and_filter_blocks needs a block cache",
               {Bbt("cache_index_and_filter_blocks"), Bbt("no_block_cache")},
               {},
               [](RuleEnv& e) {
                 return e.Flag(Bbt("cache_index_and_filter_blocks"));
               },
               [](RuleEnv& e) { return !e.Flag(Bbt("no_block_cache")); }});
  r.push_back({"pinned-l0-index-needs-block-cache",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 692),
               "pin_l0_filter_and_index_blocks_in_cache needs a block cache",
               {Bbt("pin_l0_filter_and_index_blocks_in_cache"),
                Bbt("no_block_cache")},
               {},
               [](RuleEnv& e) {
                 return e.Flag(Bbt("pin_l0_filter_and_index_blocks_in_cache"));
               },
               [](RuleEnv& e) { return !e.Flag(Bbt("no_block_cache")); }});
  r.push_back({"block-align-needs-power-of-two-block-size",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 766),
               "block_align needs a power-of-two block_size",
               {Bbt("block_align"), Bbt("block_size")},
               {},
               [](RuleEnv& e) { return e.Flag(Bbt("block_align")); },
               [](RuleEnv& e) {
                 return PowerOfTwo(e.Number(Bbt("block_size")));
               }});
  r.push_back({"block-align-needs-uncompressed-blocks",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 737),
               "block_align needs compression kNoCompression",
               {Bbt("block_align"), Cf("compression")},
               {},
               [](RuleEnv& e) { return e.Flag(Bbt("block_align")); },
               [](RuleEnv& e) {
                 return e.Is(Cf("compression"), "kNoCompression");
               }});
  r.push_back({"block-align-needs-uncompressed-bottommost-blocks",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 737),
               "block_align needs bottommost_compression kNoCompression or "
               "kDisableCompressionOption",
               {Bbt("block_align"), Cf("bottommost_compression")},
               {},
               [](RuleEnv& e) { return e.Flag(Bbt("block_align")); },
               [](RuleEnv& e) {
                 return e.Is(Cf("bottommost_compression"), "kNoCompression") ||
                        e.Is(Cf("bottommost_compression"),
                             "kDisableCompressionOption");
               }});
  r.push_back({"compression-cannot-be-disable-option",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 728),
               "compression != kDisableCompressionOption",
               {Cf("compression")},
               {},
               Always,
               [](RuleEnv& e) {
                 return !e.Is(Cf("compression"), "kDisableCompressionOption");
               }});
  r.push_back({"super-block-alignment-power-of-two",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 775),
               "super_block_alignment_size is a power of two",
               {Bbt("super_block_alignment_size")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Bbt("super_block_alignment_size")) > 0;
               },
               [](RuleEnv& e) {
                 return PowerOfTwo(e.Number(Bbt("super_block_alignment_size")));
               }});
  r.push_back({"super-block-alignment-above-block-size",
               Effect::kRejected,
               Provenance::kDoc,
               Ref(kTableHeader, 849),
               "super_block_alignment_size > block_size",
               {Bbt("super_block_alignment_size"), Bbt("block_size")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Bbt("super_block_alignment_size")) > 0;
               },
               [](RuleEnv& e) {
                 return e.Number(Bbt("super_block_alignment_size")) >
                        e.Number(Bbt("block_size"));
               }});
  r.push_back({"hash-data-index-needs-util-ratio",
               Effect::kRejected,
               Provenance::kSource,
               Ref(kTableFactory, 795),
               "kDataBlockBinaryAndHash needs data_block_hash_table_util_ratio "
               "> 0",
               {Bbt("data_block_index_type"),
                Bbt("data_block_hash_table_util_ratio")},
               {},
               [](RuleEnv& e) {
                 return e.Is(Bbt("data_block_index_type"),
                             "kDataBlockBinaryAndHash");
               },
               [](RuleEnv& e) {
                 return e.Number(Bbt("data_block_hash_table_util_ratio")) > 0;
               }});

  r.push_back({"l0-slowdown-below-compaction-trigger",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kColumnFamily, 331),
               "level0_slowdown_writes_trigger >= "
               "level0_file_num_compaction_trigger",
               {style, Acf("level0_slowdown_writes_trigger"),
                Cf("level0_file_num_compaction_trigger")},
               {},
               [=](RuleEnv& e) { return !e.Is(style, fifo.c_str()); },
               [](RuleEnv& e) {
                 return e.Number(Acf("level0_slowdown_writes_trigger")) >=
                        e.Number(Cf("level0_file_num_compaction_trigger"));
               }});
  r.push_back({"l0-stop-below-slowdown",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kColumnFamily, 331),
               "level0_stop_writes_trigger >= level0_slowdown_writes_trigger",
               {style, Acf("level0_stop_writes_trigger"),
                Acf("level0_slowdown_writes_trigger")},
               {},
               [=](RuleEnv& e) { return !e.Is(style, fifo.c_str()); },
               [](RuleEnv& e) {
                 return e.Number(Acf("level0_stop_writes_trigger")) >=
                        e.Number(Acf("level0_slowdown_writes_trigger"));
               }});
  r.push_back({"memtables-to-merge-exceed-write-buffers",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kColumnFamily, 250),
               "min_write_buffer_number_to_merge <= max_write_buffer_number "
               "- 1",
               {Acf("min_write_buffer_number_to_merge"),
                Acf("max_write_buffer_number")},
               {},
               Always,
               [](RuleEnv& e) {
                 return e.Number(Acf("min_write_buffer_number_to_merge")) <=
                        e.Number(Acf("max_write_buffer_number")) - 1;
               }});
  r.push_back({"hash-memtable-needs-prefix-extractor",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kColumnFamily, 304),
               "a hash memtable needs a prefix_extractor",
               {Acf("memtable_factory"), Cf("prefix_extractor")},
               {},
               [](RuleEnv& e) {
                 return e.Is(Acf("memtable_factory"),
                             "NewHashSkipListRepFactory") ||
                        e.Is(Acf("memtable_factory"),
                             "NewHashLinkListRepFactory");
               },
               [](RuleEnv& e) {
                 return !e.Is(Cf("prefix_extractor"), "nullptr");
               }});
  r.push_back({"soft-pending-limit-above-hard",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kColumnFamily, 365),
               "soft_pending_compaction_bytes_limit <= "
               "hard_pending_compaction_bytes_limit",
               {Acf("soft_pending_compaction_bytes_limit"),
                Acf("hard_pending_compaction_bytes_limit")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Acf("hard_pending_compaction_bytes_limit")) >
                        0;
               },
               [](RuleEnv& e) {
                 return e.Number(Acf("soft_pending_compaction_bytes_limit")) <=
                        e.Number(Acf("hard_pending_compaction_bytes_limit"));
               }});
  r.push_back({"partition-filters-need-two-level-index",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kTableFactory, 523),
               "partition_filters needs index_type kTwoLevelIndexSearch",
               {Bbt("partition_filters"), Bbt("index_type")},
               {},
               [](RuleEnv& e) { return e.Flag(Bbt("partition_filters")); },
               [](RuleEnv& e) {
                 return e.Is(Bbt("index_type"), "kTwoLevelIndexSearch");
               }});
  r.push_back({"hash-index-forces-restart-interval",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kTableFactory, 517),
               "index_type kHashSearch needs index_block_restart_interval 1",
               {Bbt("index_type"), Bbt("index_block_restart_interval")},
               {},
               [](RuleEnv& e) { return e.Is(Bbt("index_type"), "kHashSearch"); },
               [](RuleEnv& e) {
                 return e.Number(Bbt("index_block_restart_interval")) == 1;
               }});
  r.push_back({"rate-limiter-forces-bytes-per-sync",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kDbOpen, 88),
               "with a rate limiter, bytes_per_sync > 0",
               {Db("rate_limiter"), Db("bytes_per_sync")},
               {},
               [](RuleEnv& e) {
                 return !e.Is(Db("rate_limiter"), "nullptr") &&
                        e.IsSet(Db("bytes_per_sync"));
               },
               [](RuleEnv& e) { return e.Number(Db("bytes_per_sync")) > 0; }});
  r.push_back({"initial-readahead-above-max",
               Effect::kRewritten,
               Provenance::kDoc,
               Ref(kTableHeader, 970),
               "initial_auto_readahead_size <= max_auto_readahead_size",
               {Bbt("max_auto_readahead_size"),
                Bbt("initial_auto_readahead_size")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Bbt("max_auto_readahead_size")) > 0;
               },
               [](RuleEnv& e) {
                 return e.Number(Bbt("initial_auto_readahead_size")) <=
                        e.Number(Bbt("max_auto_readahead_size"));
               }});

  for (const std::pair<const char*, const char*>& pool :
       {std::make_pair("background-jobs", "max_background_jobs"),
        std::make_pair("subcompactions", "max_subcompactions")}) {
    const std::string knob = Db(pool.second);
    r.push_back({std::string(pool.first) + "-exceed-cores",
                 Effect::kExceedsHardware,
                 Provenance::kHardware,
                 "",
                 std::string(pool.second) + " <= the machine's cores",
                 {knob},
                 {},
                 [=](RuleEnv& e) { return e.IsSet(knob); },
                 [=](RuleEnv& e) { return e.Number(knob) <= e.Cores(); }});
  }
  r.push_back(
      {"memory-exceeds-budget",
       Effect::kExceedsHardware,
       Provenance::kHardware,
       "",
       "max(write_buffer_size + 0.6 arena block, arena block) * "
       "(max_write_buffer_number + 1 with mempurge) + block cache + row cache "
       "+ dictionary buffers <= 0.8 of the machine's memory",
       {Cf("write_buffer_size"), Acf("arena_block_size"),
        Acf("max_write_buffer_number"),
        Acf("experimental_mempurge_threshold"),
        Bbt("block_cache"), Db("row_cache"), Cf("compression"),
        Acf("compression_per_level"), Cf("bottommost_compression"),
        Cf("bottommost_compression_opts.enabled"),
        Cf("compression_opts.max_dict_bytes"),
        Cf("compression_opts.max_dict_buffer_bytes"),
        Cf("bottommost_compression_opts.max_dict_bytes"),
        Cf("bottommost_compression_opts.max_dict_buffer_bytes"),
        Db("max_background_jobs"), Acf("target_file_size_base")},
       {Bbt("block_cache"), Db("row_cache")},
       Always,
       [](RuleEnv& e) {
         return MemoryUse(e) <= e.MemoryBytes() * kMemoryBudget;
       }});
  r.push_back({"open-files-exceed-limit",
               Effect::kRewritten,
               Provenance::kHardware,
               Ref(kDbOpen, 55),
               "max_open_files <= the open-file limit",
               {Db("max_open_files")},
               {},
               [](RuleEnv& e) { return e.Number(Db("max_open_files")) != -1; },
               [](RuleEnv& e) {
                 return e.Number(Db("max_open_files")) <= e.OpenFilesLimit();
               }});
  r.push_back({"memtable-huge-pages-not-reserved",
               Effect::kIgnored,
               Provenance::kHardware,
               Ref(kAdvanced, 457),
               "memtable_huge_page_size > 0 needs reserved huge pages",
               {Acf("memtable_huge_page_size")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Acf("memtable_huge_page_size")) > 0;
               },
               [](RuleEnv& e) { return e.HugePages() > 0; }});

  r.push_back({"universal-options-need-universal-style",
               Effect::kIgnored,
               Provenance::kDoc,
               "include/rocksdb/universal_compaction.h:30",
               "compaction_options_universal needs universal compaction",
               {style},
               {Acf("compaction_options_universal")},
               [](RuleEnv& e) {
                 return e.AnySet(Acf("compaction_options_universal"));
               },
               [=](RuleEnv& e) {
                 return e.Is(style, "kCompactionStyleUniversal");
               }});
  r.push_back({"fifo-options-need-fifo-style",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kAdvanced, 75),
               "compaction_options_fifo needs FIFO compaction",
               {style},
               {Acf("compaction_options_fifo")},
               [](RuleEnv& e) {
                 return e.AnySet(Acf("compaction_options_fifo"));
               },
               [=](RuleEnv& e) { return e.Is(style, fifo.c_str()); }});
  r.push_back({"fifo-overrides-l0-write-triggers",
               Effect::kIgnored,
               Provenance::kSource,
               Ref(kColumnFamily, 317),
               "the L0 write triggers need a compaction style other than FIFO",
               {style, Acf("level0_slowdown_writes_trigger"),
                Acf("level0_stop_writes_trigger")},
               {},
               [](RuleEnv& e) {
                 return e.IsSet(Acf("level0_slowdown_writes_trigger")) ||
                        e.IsSet(Acf("level0_stop_writes_trigger"));
               },
               [=](RuleEnv& e) { return !e.Is(style, fifo.c_str()); }});
  r.push_back({"fifo-ignores-periodic-compaction",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kAdvanced, 942),
               "periodic_compaction_seconds needs a compaction style other "
               "than FIFO",
               {style, Acf("periodic_compaction_seconds")},
               {},
               [](RuleEnv& e) {
                 return e.IsSet(Acf("periodic_compaction_seconds"));
               },
               [=](RuleEnv& e) { return !e.Is(style, fifo.c_str()); }});
  for (const std::pair<const char*, const char*>& options :
       {std::make_pair("compression_opts", "compression"),
        std::make_pair("bottommost_compression_opts",
                       "bottommost_compression")}) {
    std::string code = options.first;
    std::replace(code.begin(), code.end(), '_', '-');
    const std::string prefix = Cf(options.first);
    const std::string compression = Cf(options.second);
    r.push_back({code + "-dictionary-buffer-needs-dictionary",
                 Effect::kIgnored,
                 Provenance::kDoc,
                 Ref(kCompressionHeader, 290),
                 std::string(options.first) +
                     ".max_dict_buffer_bytes needs max_dict_bytes > 0",
                 {prefix + ".max_dict_buffer_bytes", prefix + ".max_dict_bytes"},
                 {},
                 [=](RuleEnv& e) {
                   return e.IsSet(prefix + ".max_dict_buffer_bytes");
                 },
                 [=](RuleEnv& e) {
                   return e.Number(prefix + ".max_dict_bytes") > 0;
                 }});
    r.push_back({code + "-zlib-options-need-zlib",
                 Effect::kIgnored,
                 Provenance::kDoc,
                 Ref(kCompressionHeader, 185),
                 std::string(options.first) +
                     ".window_bits and .strategy need kZlibCompression",
                 {prefix + ".window_bits", prefix + ".strategy", compression},
                 {},
                 [=](RuleEnv& e) {
                   return e.IsSet(prefix + ".window_bits") ||
                          e.IsSet(prefix + ".strategy");
                 },
                 [=](RuleEnv& e) {
                   return e.Is(compression, "kZlibCompression");
                 }});
  }
  r.push_back({"memtable-whole-key-filter-needs-bloom",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kAdvanced, 436),
               "memtable_whole_key_filtering needs "
               "memtable_prefix_bloom_size_ratio > 0",
               {Acf("memtable_whole_key_filtering"),
                Acf("memtable_prefix_bloom_size_ratio")},
               {},
               [](RuleEnv& e) {
                 return e.Flag(Acf("memtable_whole_key_filtering"));
               },
               [](RuleEnv& e) {
                 return e.Number(Acf("memtable_prefix_bloom_size_ratio")) > 0;
               }});
  r.push_back({"high-priority-index-needs-cached-index",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kTableHeader, 244),
               "cache_index_and_filter_blocks_with_high_priority needs "
               "cache_index_and_filter_blocks",
               {Bbt("cache_index_and_filter_blocks_with_high_priority"),
                Bbt("cache_index_and_filter_blocks")},
               {},
               [](RuleEnv& e) {
                 return e.IsSet(
                     Bbt("cache_index_and_filter_blocks_with_high_priority"));
               },
               [](RuleEnv& e) {
                 return e.Flag(Bbt("cache_index_and_filter_blocks"));
               }});
  r.push_back({"avg-scan-flush-needs-larger-scan-flush",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kAdvanced, 1411),
               "memtable_op_scan_flush_trigger > "
               "memtable_avg_op_scan_flush_trigger",
               {Acf("memtable_avg_op_scan_flush_trigger"),
                Acf("memtable_op_scan_flush_trigger")},
               {},
               [](RuleEnv& e) {
                 return e.Number(Acf("memtable_avg_op_scan_flush_trigger")) > 0;
               },
               [](RuleEnv& e) {
                 return e.Number(Acf("memtable_op_scan_flush_trigger")) >
                        e.Number(Acf("memtable_avg_op_scan_flush_trigger"));
               }});
  r.push_back({"inplace-locks-need-inplace-update",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kAdvanced, 357),
               "inplace_update_num_locks needs inplace_update_support",
               {Acf("inplace_update_num_locks"), Acf("inplace_update_support")},
               {},
               [](RuleEnv& e) { return e.IsSet(Acf("inplace_update_num_locks")); },
               [](RuleEnv& e) { return e.Flag(Acf("inplace_update_support")); }});
  r.push_back({"hash-util-ratio-needs-hash-index",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kTableHeader, 366),
               "data_block_hash_table_util_ratio needs "
               "kDataBlockBinaryAndHash",
               {Bbt("data_block_hash_table_util_ratio"),
                Bbt("data_block_index_type")},
               {},
               [](RuleEnv& e) {
                 return e.IsSet(Bbt("data_block_hash_table_util_ratio"));
               },
               [](RuleEnv& e) {
                 return e.Is(Bbt("data_block_index_type"),
                             "kDataBlockBinaryAndHash");
               }});
  r.push_back({"metadata-block-size-needs-partitions",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kTableHeader, 423),
               "metadata_block_size needs a partitioned index or filter",
               {Bbt("metadata_block_size"), Bbt("index_type"),
                Bbt("partition_filters")},
               {},
               [](RuleEnv& e) { return e.IsSet(Bbt("metadata_block_size")); },
               [](RuleEnv& e) {
                 return e.Is(Bbt("index_type"), "kTwoLevelIndexSearch") ||
                        e.Flag(Bbt("partition_filters"));
               }});
  r.push_back({"strict-bytes-per-sync-needs-sync",
               Effect::kIgnored,
               Provenance::kDoc,
               "include/rocksdb/options.h:1372",
               "strict_bytes_per_sync needs bytes_per_sync or "
               "wal_bytes_per_sync > 0",
               {Db("strict_bytes_per_sync"), Db("bytes_per_sync"),
                Db("wal_bytes_per_sync")},
               {},
               [](RuleEnv& e) { return e.Flag(Db("strict_bytes_per_sync")); },
               [](RuleEnv& e) {
                 return e.Number(Db("bytes_per_sync")) > 0 ||
                        e.Number(Db("wal_bytes_per_sync")) > 0;
               }});
  r.push_back({"level-multiplier-additional-needs-static-levels",
               Effect::kIgnored,
               Provenance::kDoc,
               Ref(kAdvanced, 682),
               "max_bytes_for_level_multiplier_additional needs "
               "level_compaction_dynamic_level_bytes false",
               {Acf("max_bytes_for_level_multiplier_additional"),
                Acf("level_compaction_dynamic_level_bytes")},
               {},
               [](RuleEnv& e) {
                 return e.IsSet(Acf("max_bytes_for_level_multiplier_additional"));
               },
               [](RuleEnv& e) {
                 return !e.Flag(Acf("level_compaction_dynamic_level_bytes"));
               }});

  const std::vector<std::pair<std::string, std::string>> resolved_at_open = {
      {Db("delayed_write_rate"), "0"},
      {Acf("arena_block_size"), "0"},
      {Acf("max_compaction_bytes"), "0"},
      {Acf("ttl"), "18446744073709551614"},
      {Acf("periodic_compaction_seconds"), "18446744073709551614"},
  };
  std::vector<std::string> resolved_knobs;
  for (const std::pair<std::string, std::string>& special : resolved_at_open) {
    resolved_knobs.push_back(special.first);
  }
  r.push_back({"special-resolved-only-at-open",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kColumnFamily, 1721),
               "delayed_write_rate 0, arena_block_size 0, max_compaction_bytes "
               "0 and the default ttl and periodic_compaction_seconds are "
               "resolved only when the database opens (db_impl_open.cc:94, "
               "column_family.cc:241, 405, 419, 469); set live, RocksDB keeps "
               "them as they are",
               resolved_knobs,
               {},
               Always,
               [=](RuleEnv& e) {
                 for (const std::pair<std::string, std::string>& special :
                      resolved_at_open) {
                   if (e.IsSet(special.first) &&
                       SameValue(*FindKnob(special.first),
                                 e.Text(special.first), special.second)) {
                     return false;
                   }
                 }
                 return true;
               }});

  r.push_back({"bytes-per-sync-zero-live",
               Effect::kRewritten,
               Provenance::kSource,
               Ref(kDbImpl, 1824),
               "bytes_per_sync other than 0: every SetDBOptions call turns 0 "
               "into 1 MiB",
               {Db("bytes_per_sync")},
               {},
               [](RuleEnv& e) { return e.IsSet(Db("bytes_per_sync")); },
               [](RuleEnv& e) { return e.Number(Db("bytes_per_sync")) != 0; }});

  const std::string filter = Bbt("filter_policy");
  const std::string bloom_bits = filter + ".NewBloomFilterPolicy.bits_per_key";
  r.push_back({"filter-never-removed",
               Effect::kPolicy,
               Provenance::kPolicy,
               "",
               "a filter_policy with at least 1 bit per key",
               {filter, bloom_bits},
               {filter},
               Always,
               [=](RuleEnv& e) {
                 if (e.Is(filter, "nullptr")) {
                   return false;
                 }
                 return !e.Is(filter, "NewBloomFilterPolicy") ||
                        e.Number(bloom_bits) >= 1;
               }});
  return rules;
}

const std::vector<Rule>& Rules() {
  static const std::vector<Rule>* const rules = BuildRules();
  return *rules;
}

bool Touches(const Rule& rule, const Settings& change) {
  for (const std::pair<const std::string, std::string>& entry : change) {
    for (const std::string& knob : rule.knobs) {
      if (entry.first == knob) {
        return true;
      }
    }
    for (const std::string& prefix : rule.prefixes) {
      if (entry.first.rfind(prefix + ".", 0) == 0) {
        return true;
      }
    }
  }
  return false;
}

Severity SeverityOf(Provenance provenance, const ValidationPolicy& policy) {
  if (provenance == Provenance::kChosen ||
      (provenance == Provenance::kDoc && policy.relax_doc)) {
    return Severity::kWarning;
  }
  return Severity::kError;
}

class Checker {
 public:
  Checker(const ValidationPolicy& policy, std::vector<Issue>* issues)
      : policy_(policy), issues_(issues) {}

  void Add(const char* code, Severity severity, Provenance provenance,
           std::vector<std::string> knobs, std::string message,
           std::string ref) {
    issues_->push_back({code, severity, provenance, std::move(knobs),
                        std::move(message), std::move(ref)});
  }

  void Value(const KnobInfo& knob, const std::string& value) {
    switch (knob.kind) {
      case KnobKind::kBool: {
        bool parsed = false;
        if (!ParseBool(value, &parsed)) {
          BadValue(knob, value, "expected true or false");
        }
        return;
      }
      case KnobKind::kInt: {
        Integer parsed{};
        if (!ParseInteger(value, &parsed)) {
          BadValue(knob, value, "expected an integer");
          return;
        }
        if (knob.IsSpecial(value)) {
          return;
        }
        if (!FitsType(knob, parsed)) {
          Add("type-limit", Severity::kError, Provenance::kSource, {knob.name},
              knob.name + " = " + value + " does not fit in " + knob.cpp_type,
              "");
          return;
        }
        double number = 0;
        ParseDouble(value, &number);
        Range(knob, value, number);
        return;
      }
      case KnobKind::kFloat: {
        double number = 0;
        if (!ParseDouble(value, &number)) {
          BadValue(knob, value, "expected a finite number");
          return;
        }
        if (!knob.IsSpecial(value)) {
          Range(knob, value, number);
        }
        return;
      }
      case KnobKind::kChoice:
        Choice(knob, value);
        return;
      case KnobKind::kList:
        for (const std::string& item : SplitList(value)) {
          Integer parsed{};
          if (!knob.choices.empty()) {
            Choice(knob, item);
          } else if (!ParseInteger(item, &parsed)) {
            BadValue(knob, value, "expected integers separated by ':'");
            return;
          }
        }
        return;
      case KnobKind::kText:
        return;
    }
  }

 private:
  void BadValue(const KnobInfo& knob, const std::string& value,
                const char* expected) {
    Add("bad-value", Severity::kError, Provenance::kSource, {knob.name},
        knob.name + ": cannot read '" + value + "': " + expected, "");
  }

  void Range(const KnobInfo& knob, const std::string& value, double number) {
    if (knob.min.set && number < knob.min.value) {
      OutOfRange(knob, "below-min", value + " is below the minimum",
                 knob.min);
    }
    if (knob.max.set && number > knob.max.value) {
      OutOfRange(knob, "above-max", value + " is above the maximum",
                 knob.max);
    }
  }

  void OutOfRange(const KnobInfo& knob, const char* code,
                  const std::string& what, const Bound& bound) {
    char limit[32];
    snprintf(limit, sizeof(limit), "%.15g", bound.value);
    Add(code, SeverityOf(bound.provenance, policy_), bound.provenance,
        {knob.name},
        knob.name + " = " + what + " " + limit + " (" +
            ProvenanceName(bound.provenance) + " bound)",
        bound.provenance == Provenance::kDoc ? knob.source : "");
  }

  void Choice(const KnobInfo& knob, const std::string& value) {
    const bool listed =
        std::find(knob.choices.begin(), knob.choices.end(), value) !=
        knob.choices.end();
    if (!listed) {
      Add("not-a-choice", SeverityOf(knob.choices_provenance, policy_),
          knob.choices_provenance, {knob.name},
          knob.name + " = '" + value + "' is not one of its choices", "");
      return;
    }
    const bool compression =
        knob.cpp_type.find("CompressionType") != std::string::npos;
    if (compression && value != "kDisableCompressionOption" &&
        Supported().count(value) == 0) {
      Add("not-supported", Severity::kError, Provenance::kHardware,
          {knob.name}, value + " is not built into this RocksDB", "");
    }
  }

  static const std::set<std::string>& Supported() {
    static const std::set<std::string>* const supported = [] {
      std::set<std::string>* names = new std::set<std::string>();
      for (CompressionType type : GetSupportedCompressions()) {
        std::string name;
        if (GetStringFromCompressionType(&name, type).ok()) {
          names->insert(name);
        }
      }
      return names;
    }();
    return *supported;
  }

  const ValidationPolicy& policy_;
  std::vector<Issue>* issues_;
};

}  // namespace

uint64_t MemoryBudget(const Settings& settings) {
  const Settings none;
  const Machine machine{};
  RuleEnv env(settings, none, machine);
  const double bytes = MemoryUse(env);
  if (env.unknown() || !(bytes > 0)) {
    return 0;
  }
  return static_cast<uint64_t>(bytes);
}

Machine Machine::Detect() {
  Machine machine{};
  machine.cores = std::thread::hardware_concurrency();
  machine.memory_bytes = 0;
  machine.open_files_limit = port::GetMaxOpenFiles();
  machine.huge_pages = -1;
#if !defined(OS_WIN) && defined(_SC_PHYS_PAGES) && defined(_SC_PAGESIZE)
  const long pages = sysconf(_SC_PHYS_PAGES);
  const long page_size = sysconf(_SC_PAGESIZE);
  if (pages > 0 && page_size > 0) {
    machine.memory_bytes =
        static_cast<uint64_t>(pages) * static_cast<uint64_t>(page_size);
  }
#endif
#ifdef OS_LINUX
  std::ifstream huge_pages("/proc/sys/vm/nr_hugepages");
  int64_t reserved = 0;
  if (huge_pages >> reserved) {
    machine.huge_pages = reserved;
  }
#endif
  return machine;
}

std::vector<Issue> Validate(const Settings& current, const Settings& change,
                            const Machine& machine,
                            const ValidationPolicy& policy) {
  std::vector<Issue> issues;
  Checker checker(policy, &issues);
  const Settings merged = Merge(current, change);
  for (const std::pair<const std::string, std::string>& entry : change) {
    const KnobInfo* knob = FindKnob(entry.first);
    if (knob == nullptr) {
      checker.Add("unknown-knob", Severity::kError, Provenance::kSource,
                  {entry.first}, "no live knob is named " + entry.first, "");
      continue;
    }
    if (!knob->live()) {
      checker.Add("not-live", Severity::kError, Provenance::kPolicy,
                  {entry.first},
                  entry.first + " needs a reopen; only live knobs are tuned",
                  "");
      continue;
    }
    checker.Value(*knob, entry.second);
    for (const KnobCondition& condition : knob->needs) {
      if (!Holds(condition, merged)) {
        checker.Add("requires", Severity::kError, Provenance::kSource,
                    {knob->name, condition.knob},
                    knob->name + " only applies when " + Describe(condition),
                    "");
      }
    }
  }
  for (const KnobInfo& knob : KnobTable()) {
    if (!knob.live() || knob.has_default || knob.needs.empty() ||
        merged.count(knob.name) > 0) {
      continue;
    }
    const bool selected =
        std::all_of(knob.needs.begin(), knob.needs.end(),
                    [&](const KnobCondition& c) { return Holds(c, merged); });
    const bool touched = std::any_of(
        knob.needs.begin(), knob.needs.end(),
        [&](const KnobCondition& c) { return change.count(c.knob) > 0; });
    if (selected && touched) {
      const std::string& factory = knob.needs.back().knob;
      checker.Add("missing-parameter", Severity::kError, Provenance::kSource,
                  {factory, knob.name},
                  factory + " = " + merged.at(factory) + " needs " +
                      knob.name + ", which has no default",
                  knob.source);
    }
  }
  RuleEnv env(merged, change, machine);
  for (const Rule& rule : Rules()) {
    if (!Touches(rule, change)) {
      continue;
    }
    env.Reset();
    const bool applies = rule.when(env);
    if (env.unknown() || !applies) {
      continue;
    }
    const bool holds = rule.then(env);
    if (env.unknown() || holds) {
      continue;
    }
    const Severity severity = rule.effect == Effect::kIgnored
                                  ? Severity::kWarning
                                  : SeverityOf(rule.provenance, policy);
    checker.Add(rule.code.c_str(), severity, rule.provenance, rule.knobs,
                rule.text + "; " + EffectText(rule.effect), rule.ref);
  }
  return issues;
}

bool Runnable(const std::vector<Issue>& issues) {
  return std::none_of(issues.begin(), issues.end(), [](const Issue& issue) {
    return issue.severity == Severity::kError;
  });
}

void WriteIssuesJson(const std::vector<Issue>& issues, JsonWriter* json) {
  json->BeginArray();
  for (const Issue& issue : issues) {
    json->BeginObject();
    json->Key("code").String(issue.code);
    json->Key("severity").String(issue.severity == Severity::kError ? "error"
                                                                     : "warning");
    json->Key("provenance").String(ProvenanceName(issue.provenance));
    json->Key("knobs").BeginArray();
    for (const std::string& knob : issue.knobs) {
      json->String(knob);
    }
    json->EndArray();
    json->Key("message").String(issue.message);
    json->Key("ref").String(issue.ref);
    json->EndObject();
  }
  json->EndArray();
}

std::vector<std::string> RuleCodes() {
  std::vector<std::string> codes;
  for (const Rule& rule : Rules()) {
    codes.push_back(rule.code);
  }
  return codes;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
