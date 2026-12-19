#include "plugin/auto_tune/auto_tune_db_impl.h"

#include <limits>

#include "plugin/auto_tune/chain.h"
#include "plugin/auto_tune/change.h"
#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/methods/math/design.h"
#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/iterator.h"
#include "rocksdb/metadata.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/write_batch.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// Iterators record their calls in the window that is recording when they are
// used. An iterator opened before the window, or used across two windows, is
// recorded as opened again in the new window, positioned where it stands, so
// every recording replays on its own.
class RecordingIterator : public Iterator {
 public:
  RecordingIterator(AutoTuneDBImpl* db, Iterator* base, uint32_t cf,
                    const ReadOptions& options)
      : db_(db),
        base_(base),
        id_(db->next_iterator_.fetch_add(1, std::memory_order_relaxed)),
        cf_(cf) {
    if (options.iterate_lower_bound != nullptr) {
      flags_ |= IteratorFlags::kLowerBound;
      lower_ = options.iterate_lower_bound->ToString();
    }
    if (options.iterate_upper_bound != nullptr) {
      flags_ |= IteratorFlags::kUpperBound;
      upper_ = options.iterate_upper_bound->ToString();
    }
    if (options.auto_prefix_mode) {
      flags_ |= IteratorFlags::kAutoPrefixMode;
    }
    if (options.total_order_seek) {
      flags_ |= IteratorFlags::kTotalOrderSeek;
    }
    if (options.prefix_same_as_start) {
      flags_ |= IteratorFlags::kPrefixSameAsStart;
    }
  }

  ~RecordingIterator() override {
    {
      Request request(db_);
      if (request.writer() != nullptr && window_ == db_->recording_window()) {
        request.writer()->IteratorDelete(request.micros(), id_);
      }
    }
    base_.reset();
  }

  bool Valid() const override { return base_->Valid(); }

  void SeekToFirst() override {
    Request request(db_);
    RecordingWriter* writer = Prepare(request, false);
    base_->SeekToFirst();
    if (writer != nullptr) {
      writer->SeekToFirst(request.micros(), id_);
    }
  }

  void SeekToLast() override {
    Request request(db_);
    RecordingWriter* writer = Prepare(request, false);
    base_->SeekToLast();
    if (writer != nullptr) {
      writer->SeekToLast(request.micros(), id_);
    }
  }

  void Seek(const Slice& target) override {
    Request request(db_);
    RecordingWriter* writer = Prepare(request, false);
    base_->Seek(target);
    if (writer != nullptr) {
      writer->Seek(request.micros(), id_, target);
    }
  }

  void SeekForPrev(const Slice& target) override {
    Request request(db_);
    RecordingWriter* writer = Prepare(request, false);
    base_->SeekForPrev(target);
    if (writer != nullptr) {
      writer->SeekForPrev(request.micros(), id_, target);
    }
  }

  void Next() override {
    Request request(db_);
    RecordingWriter* writer = Prepare(request, true);
    base_->Next();
    if (writer != nullptr) {
      writer->Next(request.micros(), id_);
    }
  }

  void Prev() override {
    Request request(db_);
    RecordingWriter* writer = Prepare(request, true);
    base_->Prev();
    if (writer != nullptr) {
      writer->Prev(request.micros(), id_);
    }
  }

  using Iterator::Refresh;
  Status Refresh(const Snapshot* snapshot) override {
    Request request(db_);
    if (request.writer() != nullptr) {
      db_->Unrecorded();
    }
    return base_->Refresh(snapshot);
  }

  bool PrepareValue() override { return base_->PrepareValue(); }
  Slice key() const override { return base_->key(); }
  Slice value() const override { return base_->value(); }
  const WideColumns& columns() const override { return base_->columns(); }
  Slice timestamp() const override { return base_->timestamp(); }
  Status status() const override { return base_->status(); }
  Status GetProperty(std::string name, std::string* property) override {
    return base_->GetProperty(std::move(name), property);
  }
  void Prepare(const MultiScanArgs& scan_options) override {
    base_->Prepare(scan_options);
  }

 private:
  // The writer to record this call with, after recording the iterator itself
  // in the window if it is not there yet (and, before a step, its position).
  RecordingWriter* Prepare(const Request& request, bool step) {
    RecordingWriter* writer = request.writer();
    if (writer == nullptr) {
      return nullptr;
    }
    const uint64_t window = db_->recording_window();
    if (window_ != window) {
      writer->IteratorNew(request.micros(), id_, cf_, flags_, lower_, upper_);
      if (step && base_->Valid()) {
        writer->Seek(request.micros(), id_, base_->key());
      }
      window_ = window;
    }
    return writer;
  }

  AutoTuneDBImpl* const db_;
  std::unique_ptr<Iterator> base_;
  const uint64_t id_;
  std::string lower_;
  std::string upper_;
  uint64_t window_ = 0;
  const uint32_t cf_;
  uint8_t flags_ = 0;
};

Request::Request(AutoTuneDBImpl* db) : db_(db) {
  db_->gate_.Enter();
  writer_ = db_->writer_.load(std::memory_order_acquire);
  if (writer_ == nullptr) {
    if (db_->timed_.load(std::memory_order_acquire)) {
      db_->timed_requests_.fetch_add(1, std::memory_order_relaxed);
      db_->CheckDue(db_->clock_->NowMicros());
    }
    return;
  }
  const uint64_t now = db_->clock_->NowMicros();
  const uint64_t start = db_->window_start_.load(std::memory_order_relaxed);
  micros_ = now > start ? now - start : 0;
  db_->CheckDue(now);
}

Status OpenAutoTuneDB(const Options& options, const AutoTuneOptions& tuning,
                      const std::string& name, std::unique_ptr<Tuning> runner,
                      std::unique_ptr<DB>* dbptr) {
  dbptr->reset();
  if (tuning.window.count() <= 0) {
    return Status::InvalidArgument("AutoTuneOptions::window must be positive");
  }
  if (tuning.max_tunings_per_phase < 0) {
    return Status::InvalidArgument(
        "AutoTuneOptions::max_tunings_per_phase must not be negative");
  }
  if (runner == nullptr) {
    return Status::InvalidArgument("no tuning given");
  }
  const Status ranges = CheckRanges(tuning.ranges);
  if (!ranges.ok()) {
    return ranges;
  }
  std::unique_ptr<DB> db;
  Status s = DB::Open(options, name, &db);
  if (!s.ok()) {
    return s;
  }
  const std::string work_dir =
      tuning.work_dir.empty() ? name + "/auto_tune" : tuning.work_dir;
  std::unique_ptr<AutoTuneDBImpl> impl(
      new AutoTuneDBImpl(db.release(), tuning, work_dir,
                         options.env->GetFileSystem(), std::move(runner)));
  s = impl->Start();
  if (!s.ok()) {
    impl->Close().PermitUncheckedError();
    return s;
  }
  *dbptr = std::move(impl);
  return Status::OK();
}

IOStatus DeleteTree(FileSystem* fs, const std::string& path) {
  IOStatus io = fs->FileExists(path, IOOptions(), nullptr);
  if (io.IsNotFound()) {
    return IOStatus::OK();
  }
  if (!io.ok()) {
    return io;
  }
  bool directory = false;
  io = fs->IsDirectory(path, IOOptions(), &directory, nullptr);
  if (!io.ok()) {
    return io;
  }
  if (!directory) {
    return fs->DeleteFile(path, IOOptions(), nullptr);
  }
  std::vector<std::string> children;
  io = fs->GetChildren(path, IOOptions(), &children, nullptr);
  for (size_t i = 0; io.ok() && i < children.size(); ++i) {
    if (children[i] != "." && children[i] != "..") {
      io = DeleteTree(fs, path + "/" + children[i]);
    }
  }
  return io.ok() ? fs->DeleteDir(path, IOOptions(), nullptr) : io;
}

std::string DescribeTree(DB* db) {
  ColumnFamilyMetaData meta;
  db->GetColumnFamilyMetaData(&meta);
  JsonWriter json;
  json.BeginObject();
  uint64_t files = 0;
  uint64_t bytes = 0;
  uint64_t l0_files = 0;
  uint64_t levels_in_use = 0;
  json.Key("levels").BeginArray();
  for (const LevelMetaData& level : meta.levels) {
    if (level.files.empty()) {
      continue;
    }
    uint64_t level_bytes = 0;
    for (const SstFileMetaData& file : level.files) {
      level_bytes += file.size;
    }
    json.BeginObject()
        .Key("level")
        .Int(level.level)
        .Key("files")
        .Uint(level.files.size())
        .Key("bytes")
        .Uint(level_bytes)
        .EndObject();
    files += level.files.size();
    bytes += level_bytes;
    ++levels_in_use;
    if (level.level == 0) {
      l0_files = level.files.size();
    }
  }
  json.EndArray();
  json.Key("files").Uint(files);
  json.Key("bytes").Uint(bytes);
  json.Key("l0_files").Uint(l0_files);
  json.Key("sorted_runs")
      .Uint(l0_files + levels_in_use - (l0_files > 0 ? 1 : 0));
  uint64_t pending = 0;
  if (db->GetIntProperty("rocksdb.estimate-pending-compaction-bytes",
                         &pending)) {
    json.Key("pending_compaction_bytes").Uint(pending);
  }
  json.EndObject();
  return json.str();
}

AutoTuneDBImpl::AutoTuneDBImpl(DB* db, const AutoTuneOptions& tuning,
                               const std::string& work_dir,
                               const std::shared_ptr<FileSystem>& fs,
                               std::unique_ptr<Tuning> runner)
    : AutoTuneDB(db),
      tuning_(tuning),
      work_dir_(work_dir),
      fs_(fs),
      clock_(tuning.clock != nullptr ? tuning.clock : SystemClock::Default()),
      runner_(std::move(runner)),
      gate_(clock_.get()) {}

AutoTuneDBImpl::~AutoTuneDBImpl() {
  StopTuning();
  shift_status_.PermitUncheckedError();
}

Status AutoTuneDBImpl::Start() {
  IOStatus io = DeleteTree(fs_.get(), work_dir_);
  if (io.ok()) {
    io = fs_->CreateDirIfMissing(work_dir_, IOOptions(), nullptr);
  }
  if (!io.ok()) {
    return io;
  }
  thread_ = std::thread([this] { Loop(); });
  JsonWriter json;
  json.BeginObject().Key("work_dir").String(work_dir_).EndObject();
  Emit("open", json.str());
  return Status::OK();
}

Status AutoTuneDBImpl::NotifyShift() {
  std::unique_lock<std::mutex> lock(mutex_);
  if (stopping_) {
    return Status::Aborted("auto-tuning has stopped");
  }
  const uint64_t target = ++shifts_requested_;
  cancel_.store(true);
  changed_.notify_all();
  changed_.wait(lock,
                [&] { return shifts_done_ >= target || stopping_; });
  if (shifts_done_ < target) {
    return Status::Aborted("auto-tuning stopped before the shift");
  }
  return shift_status_;
}

AutoTuneStatus AutoTuneDBImpl::GetAutoTuneStatus() const {
  std::lock_guard<std::mutex> lock(mutex_);
  AutoTuneStatus status = status_;
  if (window_writer_ != nullptr) {
    status.recorded_requests = window_writer_->requests();
    status.recorded_bytes = window_writer_->bytes();
  }
  status.unrecorded_requests = unrecorded_.load(std::memory_order_relaxed);
  status.held_micros = gate_.held_micros();
  return status;
}

Status AutoTuneDBImpl::Close() {
  StopTuning();
  return db_->Close();
}

void AutoTuneDBImpl::WindowDue() {
  if (tuning_.hold_during_tuning) {
    gate_.Close();
  }
  std::lock_guard<std::mutex> lock(mutex_);
  window_due_ = true;
  changed_.notify_all();
}

void AutoTuneDBImpl::Loop() {
  std::unique_lock<std::mutex> lock(mutex_);
  while (true) {
    changed_.wait(lock, [this] {
      return stopping_ || shifts_done_ < shifts_requested_ || window_due_;
    });
    if (stopping_) {
      return;
    }
    if (shifts_done_ < shifts_requested_) {
      const uint64_t target = shifts_requested_;
      lock.unlock();
      const Status s = Shift();
      lock.lock();
      shift_status_ = s;
      shifts_done_ = target;
      if (shifts_done_ == shifts_requested_) {
        cancel_.store(false);
      }
      changed_.notify_all();
      continue;
    }
    lock.unlock();
    EndWindowAndTune();
    lock.lock();
  }
}

Status AutoTuneDBImpl::Shift() {
  gate_.Hold();
  uint64_t phase = 0;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    window_due_ = false;
    phase = ++status_.phase;
  }
  DropWindow();
  timed_.store(false, std::memory_order_release);
  EndWatch("shift");
  tunings_in_phase_ = 0;
  JsonWriter json;
  json.BeginObject().Key("phase").Uint(phase).EndObject();
  Emit("shift", json.str());
  const Status s = StartWindow();
  gate_.Open();
  return s;
}

Status AutoTuneDBImpl::StartWindow() {
  uint64_t number = 0;
  uint64_t phase = 0;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    number = ++status_.windows;
    phase = status_.phase;
  }
  const std::string snapshot = work_dir_ + "/snapshot-" + std::to_string(number);
  const std::string recording =
      work_dir_ + "/window-" + std::to_string(number) + ".rec";
  Checkpoint* raw = nullptr;
  Status s = Checkpoint::Create(db_, &raw);
  std::unique_ptr<Checkpoint> checkpoint(raw);
  if (s.ok()) {
    s = checkpoint->CreateCheckpoint(
        snapshot, std::numeric_limits<uint64_t>::max(), nullptr);
  }
  std::unique_ptr<RecordingWriter> writer;
  if (s.ok()) {
    s = RecordingWriter::Create(fs_, recording, tuning_.record_values,
                                clock_->NowMicros(), &writer);
  }
  if (!s.ok()) {
    RemoveWindowFiles(recording, snapshot);
    SetError(s);
    SetState(AutoTuneState::kIdle);
    JsonWriter json;
    json.BeginObject()
        .Key("window")
        .Uint(number)
        .Key("error")
        .String(s.ToString())
        .EndObject();
    Emit("window_failed", json.str());
    return s;
  }
  window_tree_ = DescribeTree(db_);
  if (!db_->GetIntProperty("rocksdb.estimate-pending-compaction-bytes",
                           &window_pending_bytes_)) {
    window_pending_bytes_ = 0;
  }
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  window_l0_files_ = meta.levels.empty() ? 0 : meta.levels[0].files.size();
  window_recording_ = recording;
  window_snapshot_ = snapshot;
  const uint64_t now = clock_->NowMicros();
  window_start_.store(now, std::memory_order_relaxed);
  window_end_.store(now + static_cast<uint64_t>(tuning_.window.count()),
                    std::memory_order_relaxed);
  due_.store(false);
  recording_window_.store(number, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    window_writer_ = std::move(writer);
    writer_.store(window_writer_.get(), std::memory_order_release);
    status_.state = AutoTuneState::kRecording;
  }
  JsonWriter json;
  json.BeginObject()
      .Key("phase")
      .Uint(phase)
      .Key("window")
      .Uint(number)
      .Key("snapshot")
      .String(snapshot)
      .Key("tree")
      .Raw(window_tree_)
      .EndObject();
  Emit("window_started", json.str());
  return Status::OK();
}

void AutoTuneDBImpl::DropWindow() {
  std::unique_ptr<RecordingWriter> writer;
  uint64_t number = 0;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    writer = std::move(window_writer_);
    writer_.store(nullptr, std::memory_order_release);
    number = recording_window_.exchange(0);
    window_due_ = false;
  }
  if (writer == nullptr) {
    return;
  }
  due_.store(false);
  writer->Finish().PermitUncheckedError();
  writer.reset();
  RemoveWindowFiles(window_recording_, window_snapshot_);
  SetState(AutoTuneState::kIdle);
  JsonWriter json;
  json.BeginObject().Key("window").Uint(number).EndObject();
  Emit("window_dropped", json.str());
}

void AutoTuneDBImpl::EndWindowAndTune() {
  gate_.Hold();
  Window window;
  std::unique_ptr<RecordingWriter> writer;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    window_due_ = false;
    writer = std::move(window_writer_);
    writer_.store(nullptr, std::memory_order_release);
    window.number = recording_window_.exchange(0);
    window.phase = status_.phase;
  }
  if (writer == nullptr) {
    if (timed_.load(std::memory_order_acquire)) {
      EndTimedWindow();
    }
    gate_.Open();
    return;
  }
  due_.store(false);
  window.recording = window_recording_;
  window.snapshot = window_snapshot_;
  window.tree = window_tree_;
  window.pending_compaction_bytes = window_pending_bytes_;
  window.l0_files = window_l0_files_;
  Status s = writer->Finish();
  window.requests = writer->requests();
  window.bytes = writer->bytes();
  const double rate = WindowRate(window.requests);
  Judge(window.number, rate);
  JsonWriter profile;
  writer->profile().WriteJson(&profile);
  window.profile = profile.str();
  window.mix = writer->profile();
  writer.reset();

  const bool hold = tuning_.hold_during_tuning;
  bool paused = false;
  if (hold) {
    const Status pause = db_->PauseBackgroundWork();
    paused = pause.ok();
    if (!pause.ok()) {
      SetError(pause);
    }
  } else {
    gate_.Open();
  }
  JsonWriter closed;
  closed.BeginObject()
      .Key("phase")
      .Uint(window.phase)
      .Key("window")
      .Uint(window.number)
      .Key("requests")
      .Uint(window.requests)
      .Key("bytes")
      .Uint(window.bytes)
      .Key("status")
      .String(s.ToString())
      .Key("profile")
      .Raw(window.profile)
      .EndObject();
  Emit("window_closed", closed.str());

  if (s.ok() && !cancel_.load()) {
    SetState(AutoTuneState::kTuning);
    Settings before;
    const bool read =
        ReadSettings(db_, db_->DefaultColumnFamily(), &before).ok();
    std::string report;
    s = runner_->Run(window, db_, cancel_, &report);
    const bool cancelled = cancel_.load();
    if (read && !cancelled) {
      Watch(window.number, rate, before);
    }
    if (s.ok() && !cancelled) {
      std::lock_guard<std::mutex> lock(mutex_);
      ++status_.tunings;
      status_.last_tuning = report;
    }
    JsonWriter done;
    done.BeginObject()
        .Key("phase")
        .Uint(window.phase)
        .Key("window")
        .Uint(window.number)
        .Key("status")
        .String(s.ToString())
        .Key("report")
        .Raw(report.empty() ? Slice("null") : Slice(report))
        .EndObject();
    Emit(!s.ok() ? "tuning_failed"
                 : (cancelled ? "tuning_cancelled" : "tuning_finished"),
         done.str());
  }
  if (!s.ok()) {
    SetError(s);
  }
  if (!tuning_.keep_windows) {
    RemoveWindowFiles(window.recording, window.snapshot);
  }
  ++tunings_in_phase_;
  const bool more =
      !cancel_.load() && (tuning_.max_tunings_per_phase == 0 ||
                          tunings_in_phase_ <
                              static_cast<uint64_t>(
                                  tuning_.max_tunings_per_phase));
  if (hold) {
    if (paused) {
      const Status resumed = db_->ContinueBackgroundWork();
      if (!resumed.ok()) {
        SetError(resumed);
      }
    }
  } else if (more) {
    gate_.Hold();
  }
  if (more) {
    StartWindow().PermitUncheckedError();
  } else if (watch_.active && !cancel_.load()) {
    StartTimedWindow();
  } else {
    SetState(AutoTuneState::kIdle);
  }
  gate_.Open();
}

void AutoTuneDBImpl::StartTimedWindow() {
  const uint64_t now = clock_->NowMicros();
  window_start_.store(now, std::memory_order_relaxed);
  window_end_.store(now + static_cast<uint64_t>(tuning_.window.count()),
                    std::memory_order_relaxed);
  timed_requests_.store(0, std::memory_order_relaxed);
  due_.store(false);
  SetState(AutoTuneState::kWatching);
  timed_.store(true, std::memory_order_release);
}

void AutoTuneDBImpl::EndTimedWindow() {
  timed_.store(false, std::memory_order_release);
  due_.store(false);
  Judge(0, WindowRate(timed_requests_.load(std::memory_order_relaxed)));
  if (watch_.active && !cancel_.load()) {
    StartTimedWindow();
  } else {
    SetState(AutoTuneState::kIdle);
  }
}

double AutoTuneDBImpl::WindowRate(uint64_t requests) const {
  const uint64_t start = window_start_.load(std::memory_order_relaxed);
  const uint64_t now = clock_->NowMicros();
  const double seconds =
      static_cast<double>(now > start ? now - start : 0) / 1e6;
  return seconds > 0.0 ? static_cast<double>(requests) / seconds : 0.0;
}

void AutoTuneDBImpl::Watch(uint64_t window, double rate,
                           const Settings& before) {
  Settings after;
  if (tuning_.watch_windows <= 0 || !(rate > 0.0) ||
      !ReadSettings(db_, db_->DefaultColumnFamily(), &after).ok()) {
    return;
  }
  Watched watch;
  for (const std::pair<const std::string, std::string>& entry : after) {
    const Settings::const_iterator old = before.find(entry.first);
    const KnobInfo* knob = FindKnob(entry.first);
    if (old == before.end() || knob == nullptr ||
        !SameValue(*knob, old->second, entry.second)) {
      watch.after[entry.first] = entry.second;
      if (old != before.end()) {
        watch.before[entry.first] = old->second;
      }
    }
  }
  if (watch.after.empty()) {
    return;
  }
  EndWatch("a new change");
  watch.active = true;
  watch.window = window;
  watch.tuned_rate = rate;
  watch_ = std::move(watch);
  JsonWriter json;
  json.BeginObject()
      .Key("window")
      .Uint(window)
      .Key("tuned_rate")
      .Double(rate)
      .Key("decision")
      .String("watching")
      .EndObject();
  Emit("watch", json.str());
}

void AutoTuneDBImpl::Judge(uint64_t window, double rate) {
  if (!watch_.active) {
    return;
  }
  ++watch_.windows;
  const double ratio = rate / watch_.tuned_rate;
  if (ratio >= 1.0) {
    ++watch_.wins;
  }
  const bool slower = ratio < 1.0 - tuning_.revert_drop;
  const bool shown = tuning_.keep_level > 0.0 &&
                     WilsonLowerBound(watch_.wins, watch_.windows, 1.645) >=
                         tuning_.keep_level;
  const bool last =
      watch_.windows >= static_cast<uint64_t>(tuning_.watch_windows);
  const bool revert = slower || (last && !shown && tuning_.keep_level > 0.0);
  const char* decision =
      revert ? "reverted" : (shown || last ? "kept" : "watching");
  JsonWriter json;
  json.BeginObject()
      .Key("watched")
      .Uint(watch_.window)
      .Key("window")
      .Uint(window)
      .Key("rate")
      .Double(rate)
      .Key("tuned_rate")
      .Double(watch_.tuned_rate)
      .Key("ratio")
      .Double(ratio)
      .Key("windows")
      .Uint(watch_.windows)
      .Key("wins")
      .Uint(watch_.wins)
      .Key("decision")
      .String(decision);
  if (revert) {
    json.Key("why").String(slower ? "slower than the tuned window"
                                  : "not shown to help");
    ColumnFamilyHandle* family = db_->DefaultColumnFamily();
    Settings now;
    Status s = ReadSettings(db_, family, &now);
    Settings back = watch_.before;
    json.Key("not_restorable").BeginArray();
    for (const Issue& issue :
         Validate(now, back, Machine{0, 0, -1, -1},
                  ValidationPolicy{tuning_.relax_doc})) {
      if (issue.severity != Severity::kError) {
        continue;
      }
      for (const std::string& knob : issue.knobs) {
        if (back.erase(knob) > 0) {
          json.String(knob);
        }
      }
    }
    json.EndArray();
    if (s.ok()) {
      s = ApplyToLive(db_, now, back, &json);
    }
    json.Key("revert_status").String(s.ToString());
    if (!s.ok()) {
      SetError(s);
    }
    std::lock_guard<std::mutex> lock(mutex_);
    ++status_.reverts;
  }
  json.EndObject();
  Emit("watch", json.str());
  if (revert || shown || last) {
    watch_.active = false;
  }
}

void AutoTuneDBImpl::EndWatch(const char* why) {
  if (!watch_.active) {
    return;
  }
  watch_.active = false;
  JsonWriter json;
  json.BeginObject()
      .Key("watched")
      .Uint(watch_.window)
      .Key("windows")
      .Uint(watch_.windows)
      .Key("decision")
      .String("kept")
      .Key("why")
      .String(why)
      .EndObject();
  Emit("watch", json.str());
}

void AutoTuneDBImpl::RemoveWindowFiles(const std::string& recording,
                                       const std::string& snapshot) {
  if (!recording.empty()) {
    DeleteTree(fs_.get(), recording).PermitUncheckedError();
  }
  if (!snapshot.empty()) {
    DeleteTree(fs_.get(), snapshot).PermitUncheckedError();
  }
}

void AutoTuneDBImpl::StopTuning() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (stopped_) {
      return;
    }
    stopping_ = true;
    cancel_.store(true);
    changed_.notify_all();
  }
  if (thread_.joinable()) {
    thread_.join();
  }
  gate_.Hold();
  DropWindow();
  gate_.Open();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopped_ = true;
    status_.state = AutoTuneState::kStopped;
  }
  Emit("close", "{}");
}

void AutoTuneDBImpl::SetState(AutoTuneState state) {
  std::lock_guard<std::mutex> lock(mutex_);
  status_.state = state;
}

void AutoTuneDBImpl::SetError(const Status& s) {
  std::lock_guard<std::mutex> lock(mutex_);
  status_.last_error = s.ToString();
}

void AutoTuneDBImpl::Emit(const char* name, const std::string& json) {
  if (tuning_.listener != nullptr) {
    tuning_.listener->OnEvent(name, json);
  }
}

Status AutoTuneDBImpl::Put(const WriteOptions& options,
                           ColumnFamilyHandle* column_family, const Slice& key,
                           const Slice& value) {
  Request request(this);
  const Status s = db_->Put(options, column_family, key, value);
  if (s.ok() && request.writer() != nullptr) {
    request.writer()->Put(request.micros(), column_family->GetID(), key,
                          value);
  }
  return s;
}

Status AutoTuneDBImpl::Put(const WriteOptions& options,
                           ColumnFamilyHandle* column_family, const Slice& key,
                           const Slice& ts, const Slice& value) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->Put(options, column_family, key, ts, value);
}

Status AutoTuneDBImpl::PutEntity(const WriteOptions& options,
                                 ColumnFamilyHandle* column_family,
                                 const Slice& key, const WideColumns& columns) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->PutEntity(options, column_family, key, columns);
}

Status AutoTuneDBImpl::PutEntity(const WriteOptions& options, const Slice& key,
                                 const AttributeGroups& attribute_groups) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->PutEntity(options, key, attribute_groups);
}

Status AutoTuneDBImpl::Delete(const WriteOptions& options,
                              ColumnFamilyHandle* column_family,
                              const Slice& key) {
  Request request(this);
  const Status s = db_->Delete(options, column_family, key);
  if (s.ok() && request.writer() != nullptr) {
    request.writer()->Delete(request.micros(), column_family->GetID(), key);
  }
  return s;
}

Status AutoTuneDBImpl::Delete(const WriteOptions& options,
                              ColumnFamilyHandle* column_family,
                              const Slice& key, const Slice& ts) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->Delete(options, column_family, key, ts);
}

Status AutoTuneDBImpl::SingleDelete(const WriteOptions& options,
                                    ColumnFamilyHandle* column_family,
                                    const Slice& key) {
  Request request(this);
  const Status s = db_->SingleDelete(options, column_family, key);
  if (s.ok() && request.writer() != nullptr) {
    request.writer()->SingleDelete(request.micros(), column_family->GetID(),
                                   key);
  }
  return s;
}

Status AutoTuneDBImpl::SingleDelete(const WriteOptions& options,
                                    ColumnFamilyHandle* column_family,
                                    const Slice& key, const Slice& ts) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->SingleDelete(options, column_family, key, ts);
}

Status AutoTuneDBImpl::DeleteRange(const WriteOptions& options,
                                   ColumnFamilyHandle* column_family,
                                   const Slice& begin, const Slice& end) {
  Request request(this);
  const Status s = db_->DeleteRange(options, column_family, begin, end);
  if (s.ok() && request.writer() != nullptr) {
    request.writer()->DeleteRange(request.micros(), column_family->GetID(),
                                  begin, end);
  }
  return s;
}

Status AutoTuneDBImpl::Merge(const WriteOptions& options,
                             ColumnFamilyHandle* column_family,
                             const Slice& key, const Slice& value) {
  Request request(this);
  const Status s = db_->Merge(options, column_family, key, value);
  if (s.ok() && request.writer() != nullptr) {
    request.writer()->Merge(request.micros(), column_family->GetID(), key,
                            value);
  }
  return s;
}

Status AutoTuneDBImpl::Merge(const WriteOptions& options,
                             ColumnFamilyHandle* column_family,
                             const Slice& key, const Slice& ts,
                             const Slice& value) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->Merge(options, column_family, key, ts, value);
}

Status AutoTuneDBImpl::Write(const WriteOptions& options,
                             WriteBatch* updates) {
  Request request(this);
  const Status s = db_->Write(options, updates);
  if (s.ok() && request.writer() != nullptr) {
    request.writer()->Write(request.micros(), updates->Data());
  }
  return s;
}

Status AutoTuneDBImpl::Get(const ReadOptions& options,
                           ColumnFamilyHandle* column_family, const Slice& key,
                           PinnableSlice* value, std::string* timestamp) {
  Request request(this);
  const Status s = db_->Get(options, column_family, key, value, timestamp);
  if (request.writer() != nullptr) {
    if (timestamp != nullptr) {
      Unrecorded();
    } else if (s.ok() || s.IsNotFound()) {
      request.writer()->Get(request.micros(), column_family->GetID(), key,
                            s.ok(), s.ok() ? value->size() : 0);
    }
  }
  return s;
}

Status AutoTuneDBImpl::GetWithMetadata(const ReadOptions& options,
                                       ColumnFamilyHandle* column_family,
                                       const Slice& key, PinnableSlice* value,
                                       OutputMetadata* output_metadata) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->GetWithMetadata(options, column_family, key, value,
                              output_metadata);
}

Status AutoTuneDBImpl::GetEntity(const ReadOptions& options,
                                 ColumnFamilyHandle* column_family,
                                 const Slice& key,
                                 PinnableWideColumns* columns) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->GetEntity(options, column_family, key, columns);
}

Status AutoTuneDBImpl::GetEntity(const ReadOptions& options, const Slice& key,
                                 PinnableAttributeGroups* result) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->GetEntity(options, key, result);
}

Status AutoTuneDBImpl::GetEntityLazy(const ReadOptions& options,
                                     ColumnFamilyHandle* column_family,
                                     const Slice& key,
                                     LazyWideColumns* result) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->GetEntityLazy(options, column_family, key, result);
}

Status AutoTuneDBImpl::GetMergeOperands(
    const ReadOptions& options, ColumnFamilyHandle* column_family,
    const Slice& key, PinnableSlice* slice,
    GetMergeOperandsOptions* get_merge_operands_options,
    int* number_of_operands) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->GetMergeOperands(options, column_family, key, slice,
                               get_merge_operands_options,
                               number_of_operands);
}

void AutoTuneDBImpl::MultiGet(const ReadOptions& options,
                              const size_t num_keys,
                              ColumnFamilyHandle** column_families,
                              const Slice* keys, PinnableSlice* values,
                              std::string* timestamps, Status* statuses,
                              const bool sorted_input) {
  Request request(this);
  db_->MultiGet(options, num_keys, column_families, keys, values, timestamps,
                statuses, sorted_input);
  if (request.writer() == nullptr) {
    return;
  }
  if (timestamps != nullptr) {
    Unrecorded();
    return;
  }
  std::vector<uint32_t> cfs(num_keys);
  std::unique_ptr<bool[]> found(new bool[num_keys]);
  for (size_t i = 0; i < num_keys; ++i) {
    cfs[i] = column_families[i]->GetID();
    found[i] = statuses[i].ok();
  }
  request.writer()->MultiGet(request.micros(), num_keys, cfs.data(), keys,
                             found.get());
}

void AutoTuneDBImpl::MultiGetWithMetadata(
    const ReadOptions& options, const size_t num_keys,
    ColumnFamilyHandle* const* column_families, const Slice* keys,
    PinnableSlice* values, Status* statuses,
    MultiGetOutputMetadata* output_metadata, const bool sorted_input) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  db_->MultiGetWithMetadata(options, num_keys, column_families, keys, values,
                            statuses, output_metadata, sorted_input);
}

void AutoTuneDBImpl::MultiGetEntity(const ReadOptions& options,
                                    ColumnFamilyHandle* column_family,
                                    size_t num_keys, const Slice* keys,
                                    PinnableWideColumns* results,
                                    Status* statuses, bool sorted_input) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  db_->MultiGetEntity(options, column_family, num_keys, keys, results,
                      statuses, sorted_input);
}

void AutoTuneDBImpl::MultiGetEntity(const ReadOptions& options,
                                    size_t num_keys,
                                    ColumnFamilyHandle** column_families,
                                    const Slice* keys,
                                    PinnableWideColumns* results,
                                    Status* statuses, bool sorted_input) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  db_->MultiGetEntity(options, num_keys, column_families, keys, results,
                      statuses, sorted_input);
}

void AutoTuneDBImpl::MultiGetEntity(const ReadOptions& options,
                                    size_t num_keys, const Slice* keys,
                                    PinnableAttributeGroups* results) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  db_->MultiGetEntity(options, num_keys, keys, results);
}

void AutoTuneDBImpl::MultiGetEntityLazy(const ReadOptions& options,
                                        ColumnFamilyHandle* column_family,
                                        size_t num_keys, const Slice* keys,
                                        LazyWideColumnsBatch* result,
                                        Status* statuses, bool sorted_input) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  db_->MultiGetEntityLazy(options, column_family, num_keys, keys, result,
                          statuses, sorted_input);
}

Status AutoTuneDBImpl::IngestExternalFile(
    ColumnFamilyHandle* column_family,
    const std::vector<std::string>& external_files,
    const IngestExternalFileOptions& options) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->IngestExternalFile(column_family, external_files, options);
}

Status AutoTuneDBImpl::IngestExternalFiles(
    const std::vector<IngestExternalFileArg>& args) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->IngestExternalFiles(args);
}

Iterator* AutoTuneDBImpl::NewIterator(const ReadOptions& options,
                                      ColumnFamilyHandle* column_family) {
  Request request(this);
  return new RecordingIterator(this, db_->NewIterator(options, column_family),
                               column_family->GetID(), options);
}

Status AutoTuneDBImpl::NewIterators(
    const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_families,
    std::vector<Iterator*>* iterators) {
  Request request(this);
  const Status s = db_->NewIterators(options, column_families, iterators);
  if (s.ok()) {
    for (size_t i = 0; i < iterators->size(); ++i) {
      (*iterators)[i] = new RecordingIterator(
          this, (*iterators)[i], column_families[i]->GetID(), options);
    }
  }
  return s;
}

Status AutoTuneDBImpl::NewIterators(
    const std::vector<ReadOptions>& read_options,
    const std::vector<ColumnFamilyHandle*>& column_families,
    std::vector<Iterator*>* iterators) {
  Request request(this);
  const Status s = db_->NewIterators(read_options, column_families, iterators);
  if (s.ok()) {
    for (size_t i = 0; i < iterators->size(); ++i) {
      (*iterators)[i] =
          new RecordingIterator(this, (*iterators)[i],
                                column_families[i]->GetID(), read_options[i]);
    }
  }
  return s;
}

std::unique_ptr<Iterator> AutoTuneDBImpl::NewCoalescingIterator(
    const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_families) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->NewCoalescingIterator(options, column_families);
}

std::unique_ptr<AttributeGroupIterator>
AutoTuneDBImpl::NewAttributeGroupIterator(
    const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_families) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->NewAttributeGroupIterator(options, column_families);
}

std::unique_ptr<MultiScan> AutoTuneDBImpl::NewMultiScan(
    const ReadOptions& options, ColumnFamilyHandle* column_family,
    const MultiScanArgs& scan_options) {
  Request request(this);
  if (request.writer() != nullptr) {
    Unrecorded();
  }
  return db_->NewMultiScan(options, column_family, scan_options);
}

}  // namespace auto_tune

Status AutoTuneDB::Open(const Options& options, const AutoTuneOptions& tuning,
                        const std::string& name, std::unique_ptr<DB>* dbptr) {
  dbptr->reset();
  std::unique_ptr<auto_tune::Tuning> chain;
  const Status s = auto_tune::NewChainTuning(tuning, &chain);
  if (!s.ok()) {
    return s;
  }
  return auto_tune::OpenAutoTuneDB(options, tuning, name, std::move(chain),
                                   dbptr);
}

}  // namespace ROCKSDB_NAMESPACE
