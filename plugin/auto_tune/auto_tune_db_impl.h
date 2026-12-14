#pragma once

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/gate.h"
#include "plugin/auto_tune/recording.h"
#include "plugin/auto_tune/settings.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// A finished window, handed to the tuning.
struct Window {
  uint64_t phase = 0;
  uint64_t number = 0;
  // The recording, and a checkpoint of the database where it started.
  std::string recording;
  std::string snapshot;
  uint64_t requests = 0;
  uint64_t bytes = 0;
  // JSON: the requests' profile, and the tree the snapshot holds.
  std::string profile;
  std::string tree;
  Profile mix;
  // The snapshot's tree: compaction debt and L0 files.
  uint64_t pending_compaction_bytes = 0;
  uint64_t l0_files = 0;
};

// Looks for better options for one window and applies them to the live
// database. Runs on the tuning thread. When hold_during_tuning is set, the
// application's requests wait and the live database's background work is
// paused while it runs.
class Tuning {
 public:
  virtual ~Tuning() = default;
  // Writes a JSON report to *report. Should return soon after *cancel becomes
  // true (the application shifted or the database is closing).
  virtual Status Run(const Window& window, DB* live,
                     const std::atomic<bool>& cancel, std::string* report) = 0;
};

// Opens a database tuned by `tuning`; AutoTuneDB::Open uses the default one.
Status OpenAutoTuneDB(const Options& options, const AutoTuneOptions& tuning,
                      const std::string& name, std::unique_ptr<Tuning> runner,
                      std::unique_ptr<DB>* dbptr);

// Deletes a file, or a directory and everything in it. A missing path is not
// an error.
IOStatus DeleteTree(FileSystem* fs, const std::string& path);

// The JSON summary of a database's tree: files and bytes per level, sorted
// runs and pending compaction bytes.
std::string DescribeTree(DB* db);

class RecordingIterator;

class AutoTuneDBImpl : public AutoTuneDB {
 public:
  AutoTuneDBImpl(DB* db, const AutoTuneOptions& tuning,
                 const std::string& work_dir,
                 const std::shared_ptr<FileSystem>& fs,
                 std::unique_ptr<Tuning> runner);
  ~AutoTuneDBImpl() override;

  Status Start();
  Status NotifyShift() override;
  AutoTuneStatus GetAutoTuneStatus() const override;
  Status Close() override;

  using StackableDB::Put;
  Status Put(const WriteOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, const Slice& value) override;
  Status Put(const WriteOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, const Slice& ts, const Slice& value) override;
  using StackableDB::PutEntity;
  Status PutEntity(const WriteOptions& options,
                   ColumnFamilyHandle* column_family, const Slice& key,
                   const WideColumns& columns) override;
  Status PutEntity(const WriteOptions& options, const Slice& key,
                   const AttributeGroups& attribute_groups) override;
  using StackableDB::Delete;
  Status Delete(const WriteOptions& options, ColumnFamilyHandle* column_family,
                const Slice& key) override;
  Status Delete(const WriteOptions& options, ColumnFamilyHandle* column_family,
                const Slice& key, const Slice& ts) override;
  using StackableDB::SingleDelete;
  Status SingleDelete(const WriteOptions& options,
                      ColumnFamilyHandle* column_family,
                      const Slice& key) override;
  Status SingleDelete(const WriteOptions& options,
                      ColumnFamilyHandle* column_family, const Slice& key,
                      const Slice& ts) override;
  using StackableDB::DeleteRange;
  Status DeleteRange(const WriteOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& begin,
                     const Slice& end) override;
  using StackableDB::Merge;
  Status Merge(const WriteOptions& options, ColumnFamilyHandle* column_family,
               const Slice& key, const Slice& value) override;
  Status Merge(const WriteOptions& options, ColumnFamilyHandle* column_family,
               const Slice& key, const Slice& ts, const Slice& value) override;
  Status Write(const WriteOptions& options, WriteBatch* updates) override;

  using StackableDB::Get;
  Status Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, PinnableSlice* value,
             std::string* timestamp) override;
  using StackableDB::GetWithMetadata;
  Status GetWithMetadata(const ReadOptions& options,
                         ColumnFamilyHandle* column_family, const Slice& key,
                         PinnableSlice* value,
                         OutputMetadata* output_metadata) override;
  using StackableDB::GetEntity;
  Status GetEntity(const ReadOptions& options,
                   ColumnFamilyHandle* column_family, const Slice& key,
                   PinnableWideColumns* columns) override;
  Status GetEntity(const ReadOptions& options, const Slice& key,
                   PinnableAttributeGroups* result) override;
  using StackableDB::GetEntityLazy;
  Status GetEntityLazy(const ReadOptions& options,
                       ColumnFamilyHandle* column_family, const Slice& key,
                       LazyWideColumns* result) override;
  using StackableDB::GetMergeOperands;
  Status GetMergeOperands(const ReadOptions& options,
                          ColumnFamilyHandle* column_family, const Slice& key,
                          PinnableSlice* slice,
                          GetMergeOperandsOptions* get_merge_operands_options,
                          int* number_of_operands) override;
  using StackableDB::MultiGet;
  void MultiGet(const ReadOptions& options, const size_t num_keys,
                ColumnFamilyHandle** column_families, const Slice* keys,
                PinnableSlice* values, std::string* timestamps,
                Status* statuses, const bool sorted_input) override;
  using StackableDB::MultiGetWithMetadata;
  void MultiGetWithMetadata(const ReadOptions& options, const size_t num_keys,
                            ColumnFamilyHandle* const* column_families,
                            const Slice* keys, PinnableSlice* values,
                            Status* statuses,
                            MultiGetOutputMetadata* output_metadata,
                            const bool sorted_input) override;
  using StackableDB::MultiGetEntity;
  void MultiGetEntity(const ReadOptions& options,
                      ColumnFamilyHandle* column_family, size_t num_keys,
                      const Slice* keys, PinnableWideColumns* results,
                      Status* statuses, bool sorted_input) override;
  void MultiGetEntity(const ReadOptions& options, size_t num_keys,
                      ColumnFamilyHandle** column_families, const Slice* keys,
                      PinnableWideColumns* results, Status* statuses,
                      bool sorted_input) override;
  void MultiGetEntity(const ReadOptions& options, size_t num_keys,
                      const Slice* keys,
                      PinnableAttributeGroups* results) override;
  using StackableDB::MultiGetEntityLazy;
  void MultiGetEntityLazy(const ReadOptions& options,
                          ColumnFamilyHandle* column_family, size_t num_keys,
                          const Slice* keys, LazyWideColumnsBatch* result,
                          Status* statuses, bool sorted_input) override;
  using StackableDB::IngestExternalFile;
  Status IngestExternalFile(ColumnFamilyHandle* column_family,
                            const std::vector<std::string>& external_files,
                            const IngestExternalFileOptions& options) override;
  using StackableDB::IngestExternalFiles;
  Status IngestExternalFiles(
      const std::vector<IngestExternalFileArg>& args) override;

  using StackableDB::NewIterator;
  Iterator* NewIterator(const ReadOptions& options,
                        ColumnFamilyHandle* column_family) override;
  Status NewIterators(const ReadOptions& options,
                      const std::vector<ColumnFamilyHandle*>& column_families,
                      std::vector<Iterator*>* iterators) override;
  Status NewIterators(const std::vector<ReadOptions>& read_options,
                      const std::vector<ColumnFamilyHandle*>& column_families,
                      std::vector<Iterator*>* iterators) override;
  using StackableDB::NewCoalescingIterator;
  std::unique_ptr<Iterator> NewCoalescingIterator(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families) override;
  using StackableDB::NewAttributeGroupIterator;
  std::unique_ptr<AttributeGroupIterator> NewAttributeGroupIterator(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families) override;
  using StackableDB::NewMultiScan;
  std::unique_ptr<MultiScan> NewMultiScan(
      const ReadOptions& options, ColumnFamilyHandle* column_family,
      const MultiScanArgs& scan_options) override;

 private:
  friend class Request;
  friend class RecordingIterator;

  // A request the recorder does not keep: it passes the gate and is counted.
  void Unrecorded() {
    unrecorded_.fetch_add(1, std::memory_order_relaxed);
  }
  uint64_t recording_window() const {
    return recording_window_.load(std::memory_order_acquire);
  }
  void WindowDue();
  // Starts the tuning of a window that ended at `now`, once.
  void CheckDue(uint64_t now) {
    if (now >= window_end_.load(std::memory_order_relaxed) &&
        !due_.exchange(true)) {
      WindowDue();
    }
  }

  void Loop();
  Status Shift();
  void EndWindowAndTune();
  Status StartWindow();
  void DropWindow();
  void RemoveWindowFiles(const std::string& recording,
                         const std::string& snapshot);
  // A window that is only timed, while a change is watched and no tuning is
  // left in the phase.
  void StartTimedWindow();
  void EndTimedWindow();
  // The application's requests per second in the window that started at
  // window_start_ and closes now.
  double WindowRate(uint64_t requests) const;
  // Watches the change a tuning made to the live database, if any.
  void Watch(uint64_t window, double rate, const Settings& before);
  // Compares a window's rate under the watched change with the tuned window's
  // and keeps the change, puts it back, or watches on.
  void Judge(uint64_t window, double rate);
  void EndWatch(const char* why);
  void StopTuning();
  void SetState(AutoTuneState state);
  void SetError(const Status& s);
  void Emit(const char* name, const std::string& json);

  const AutoTuneOptions tuning_;
  const std::string work_dir_;
  const std::shared_ptr<FileSystem> fs_;
  const std::shared_ptr<SystemClock> clock_;
  std::unique_ptr<Tuning> runner_;
  Gate gate_;

  // Set only while the gate is held and no request is inside, so a request
  // reads a stable value between Enter and Exit.
  std::atomic<RecordingWriter*> writer_{nullptr};
  std::atomic<uint64_t> recording_window_{0};
  std::atomic<uint64_t> window_start_{0};
  std::atomic<uint64_t> window_end_{0};
  std::atomic<bool> due_{false};
  std::atomic<uint64_t> unrecorded_{0};
  std::atomic<uint64_t> next_iterator_{1};
  std::atomic<bool> cancel_{false};
  std::atomic<bool> timed_{false};
  std::atomic<uint64_t> timed_requests_{0};

  // Owned by the tuning thread.
  std::unique_ptr<RecordingWriter> window_writer_;
  std::string window_recording_;
  std::string window_snapshot_;
  std::string window_tree_;
  uint64_t window_pending_bytes_ = 0;
  uint64_t window_l0_files_ = 0;
  uint64_t tunings_in_phase_ = 0;
  struct Watched {
    bool active = false;
    uint64_t window = 0;
    double tuned_rate = 0.0;
    // The knobs the change moved: their values before and after.
    Settings before;
    Settings after;
    uint64_t windows = 0;
    uint64_t wins = 0;
  };
  Watched watch_;

  mutable std::mutex mutex_;
  std::condition_variable changed_;
  AutoTuneStatus status_;
  Status shift_status_;
  uint64_t shifts_requested_ = 0;
  uint64_t shifts_done_ = 0;
  bool window_due_ = false;
  bool stopping_ = false;
  bool stopped_ = false;
  std::thread thread_;
};

// The gate passage of one request, and where to record it.
class Request {
 public:
  explicit Request(AutoTuneDBImpl* db);
  ~Request() { db_->gate_.Exit(); }
  Request(const Request&) = delete;
  Request& operator=(const Request&) = delete;

  RecordingWriter* writer() const { return writer_; }
  uint64_t micros() const { return micros_; }

 private:
  AutoTuneDBImpl* db_;
  RecordingWriter* writer_;
  uint64_t micros_ = 0;
};

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
