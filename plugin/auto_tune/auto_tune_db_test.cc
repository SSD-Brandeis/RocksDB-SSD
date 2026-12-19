#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "file/file_util.h"
#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/auto_tune_db_impl.h"
#include "plugin/auto_tune/gate.h"
#include "plugin/auto_tune/replay.h"
#include "port/stack_trace.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/write_batch.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

namespace {

constexpr std::chrono::seconds kWindow{60};

class ManualClock : public SystemClockWrapper {
 public:
  ManualClock() : SystemClockWrapper(SystemClock::Default()) {}
  static const char* kClassName() { return "ManualClock"; }
  const char* Name() const override { return kClassName(); }
  uint64_t NowMicros() override { return now_.load(); }
  uint64_t NowNanos() override { return now_.load() * 1000; }
  void Advance(std::chrono::microseconds by) {
    now_.fetch_add(static_cast<uint64_t>(by.count()));
  }

 private:
  std::atomic<uint64_t> now_{1000000};
};

class EventLog : public AutoTuneListener {
 public:
  void OnEvent(const std::string& name, const std::string& json) override {
    std::lock_guard<std::mutex> lock(mutex_);
    names_.push_back(name);
    details_.push_back(json);
  }
  std::vector<std::string> names() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return names_;
  }
  std::string last(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (size_t i = names_.size(); i > 0; --i) {
      if (names_[i - 1] == name) {
        return details_[i - 1];
      }
    }
    return "";
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> names_;
  std::vector<std::string> details_;
};

// Remembers the windows it was given; can be made to wait inside Run until
// the test releases it, or until it is cancelled.
class FakeTuning : public Tuning {
 public:
  struct Shared {
    std::mutex mutex;
    std::vector<Window> windows;
    std::promise<void> started;
    std::atomic<bool> signalled{false};
    std::shared_future<void> release;
    bool wait_for_release = false;
    bool wait_for_cancel = false;
    std::atomic<bool> running{false};
    std::atomic<int> finished{0};
    // Run on the live database in each tuning, e.g. to change an option.
    std::function<Status(DB*)> act;
  };

  explicit FakeTuning(std::shared_ptr<Shared> shared)
      : shared_(std::move(shared)) {}

  Status Run(const Window& window, DB* live,
             const std::atomic<bool>& cancel, std::string* report) override {
    {
      std::lock_guard<std::mutex> lock(shared_->mutex);
      shared_->windows.push_back(window);
    }
    if (shared_->act) {
      Status s = shared_->act(live);
      if (!s.ok()) {
        return s;
      }
    }
    shared_->running.store(true);
    if ((shared_->wait_for_release || shared_->wait_for_cancel) &&
        !shared_->signalled.exchange(true)) {
      shared_->started.set_value();
    }
    if (shared_->wait_for_release) {
      shared_->release.wait();
    }
    while (shared_->wait_for_cancel && !cancel.load()) {
      std::this_thread::yield();
    }
    shared_->running.store(false);
    shared_->finished.fetch_add(1);
    *report = "{\"fake\":true}";
    return Status::OK();
  }

 private:
  std::shared_ptr<Shared> shared_;
};

std::map<std::string, std::string> Contents(DB* db) {
  std::map<std::string, std::string> contents;
  std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions()));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    contents[it->key().ToString()] = it->value().ToString();
  }
  EXPECT_OK(it->status());
  return contents;
}

}  // namespace

class AutoTuneDBTest : public testing::Test {
 protected:
  AutoTuneDBTest()
      : dbname_(test::PerThreadDBPath("auto_tune_db_test")),
        clock_(std::make_shared<ManualClock>()),
        events_(std::make_shared<EventLog>()),
        fake_(std::make_shared<FakeTuning::Shared>()) {
    options_.create_if_missing = true;
    EXPECT_OK(DestroyAll());
    tuning_.window = kWindow;
    tuning_.clock = clock_;
    tuning_.listener = events_;
    tuning_.keep_windows = true;
  }

  ~AutoTuneDBTest() override {
    if (db_ != nullptr) {
      EXPECT_OK(db_->Close());
      db_.reset();
    }
    EXPECT_OK(DestroyAll());
  }

  Status DestroyAll() {
    DestroyDir(Env::Default(), dbname_ + "/auto_tune").PermitUncheckedError();
    return DestroyDB(dbname_, options_);
  }

  void Open() {
    ASSERT_OK(OpenAutoTuneDB(options_, tuning_, dbname_,
                             std::make_unique<FakeTuning>(fake_), &db_));
  }

  AutoTuneDB* tuned() { return static_cast<AutoTuneDB*>(db_.get()); }

  // Ends the window: this request is the last one recorded in it.
  void EndWindow() {
    clock_->Advance(kWindow);
    std::string value;
    db_->Get(ReadOptions(), "end-of-window", &value).PermitUncheckedError();
  }

  // Ends the window and, with requests held during tunings, returns once the
  // tuning is done.
  void EndWindowAndWait() {
    EndWindow();
    std::string value;
    db_->Get(ReadOptions(), "after-tuning", &value).PermitUncheckedError();
  }

  void Requests(int n) {
    for (int i = 0; i < n; ++i) {
      ASSERT_OK(db_->Put(WriteOptions(), "key" + std::to_string(i), "v"));
    }
  }

  // A tuning that makes the live database's write buffers 8 MiB.
  void ShrinkBuffersInTheTuning() {
    fake_->act = [](DB* live) {
      return live->SetOptions({{"write_buffer_size", "8388608"}});
    };
  }

  uint64_t BufferSize() { return db_->GetOptions().write_buffer_size; }

  // Replays a window's recording on a copy of its snapshot.
  std::map<std::string, std::string> Replayed(const Window& window,
                                               ReplayResult* result) {
    std::unique_ptr<DB> copy;
    Options options;
    EXPECT_OK(DB::Open(options, window.snapshot, &copy));
    std::unique_ptr<RecordingReader> reader;
    EXPECT_OK(RecordingReader::Open(Env::Default()->GetFileSystem(),
                                    window.recording, &reader));
    EXPECT_OK(Replay(copy.get(), reader.get(), ReplayOptions(), result));
    std::map<std::string, std::string> contents = Contents(copy.get());
    EXPECT_OK(copy->Close());
    return contents;
  }

  std::string dbname_;
  Options options_;
  AutoTuneOptions tuning_;
  std::shared_ptr<ManualClock> clock_;
  std::shared_ptr<EventLog> events_;
  std::shared_ptr<FakeTuning::Shared> fake_;
  std::unique_ptr<DB> db_;
};

TEST_F(AutoTuneDBTest, BehavesAsADatabaseBeforeAnyShift) {
  Open();
  ASSERT_OK(db_->Put(WriteOptions(), "a", "1"));
  WriteBatch batch;
  ASSERT_OK(batch.Put("b", "2"));
  ASSERT_OK(batch.Delete("a"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), "a", &value).IsNotFound());
  ASSERT_OK(db_->Get(ReadOptions(), "b", &value));
  ASSERT_EQ(value, "2");
  EXPECT_EQ(Contents(db_.get()), (std::map<std::string, std::string>{{"b", "2"}}));
  const AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.state, AutoTuneState::kIdle);
  EXPECT_EQ(status.windows, 0u);
  EXPECT_EQ(events_->names(), std::vector<std::string>({"open"}));
}

TEST_F(AutoTuneDBTest, ShiftSnapshotsTheDatabaseAndStartsRecording) {
  Open();
  ASSERT_OK(db_->Put(WriteOptions(), "before", "1"));
  ASSERT_OK(tuned()->NotifyShift());
  ASSERT_OK(db_->Put(WriteOptions(), "after", "2"));
  const AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.state, AutoTuneState::kRecording);
  EXPECT_EQ(status.phase, 1u);
  EXPECT_EQ(status.windows, 1u);
  EXPECT_EQ(status.recorded_requests, 1u);
  EXPECT_EQ(events_->names(),
            std::vector<std::string>({"open", "shift", "window_started"}));

  std::unique_ptr<DB> snapshot;
  ASSERT_OK(DB::OpenForReadOnly(Options(), dbname_ + "/auto_tune/snapshot-1",
                                &snapshot));
  EXPECT_EQ(Contents(snapshot.get()),
            (std::map<std::string, std::string>{{"before", "1"}}));
}

TEST_F(AutoTuneDBTest, ReplayingAWindowOnItsSnapshotGivesTheLiveDatabase) {
  Open();
  for (int i = 0; i < 50; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "old" + std::to_string(i), "v"));
  }
  std::unique_ptr<Iterator> early(db_->NewIterator(ReadOptions()));
  early->Seek("old1");
  ASSERT_TRUE(early->Valid());
  ASSERT_OK(tuned()->NotifyShift());

  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "new" + std::to_string(i),
                       std::string(static_cast<size_t>(i), 'x')));
  }
  ASSERT_OK(db_->Delete(WriteOptions(), "old3"));
  ASSERT_OK(db_->SingleDelete(WriteOptions(), "old4"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             "old40", "old45"));
  WriteBatch batch;
  ASSERT_OK(batch.Put("batch", "b"));
  ASSERT_OK(batch.Delete("old5"));
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  std::string value;
  ASSERT_OK(db_->Get(ReadOptions(), "new7", &value));
  ASSERT_TRUE(db_->Get(ReadOptions(), "missing", &value).IsNotFound());
  std::vector<std::string> values;
  db_->MultiGet(ReadOptions(), {Slice("old1"), Slice("nope")}, &values);
  early->Next();
  early->Next();
  std::string upper = "new2";
  Slice upper_slice(upper);
  ReadOptions bounded;
  bounded.iterate_upper_bound = &upper_slice;
  {
    std::unique_ptr<Iterator> scan(db_->NewIterator(bounded));
    int seen = 0;
    for (scan->Seek("new1"); scan->Valid(); scan->Next()) {
      ++seen;
    }
    ASSERT_OK(scan->status());
    EXPECT_GT(seen, 0);
  }
  early.reset();
  EndWindowAndWait();

  ASSERT_EQ(fake_->windows.size(), 1u);
  const Window window = fake_->windows[0];
  EXPECT_EQ(window.phase, 1u);
  EXPECT_EQ(window.number, 1u);
  ReplayResult result;
  EXPECT_EQ(Replayed(window, &result), Contents(db_.get()));
  EXPECT_EQ(result.mismatches, 0u);
  EXPECT_EQ(result.requests, window.requests);
  EXPECT_NE(window.profile.find("\"put\":201"), std::string::npos)
      << window.profile;

  const AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.tunings, 1u);
  EXPECT_EQ(status.windows, 2u);
  EXPECT_EQ(status.state, AutoTuneState::kRecording);
  EXPECT_EQ(status.last_tuning, "{\"fake\":true}");
}

TEST_F(AutoTuneDBTest, HeldRequestsWaitForTheTuning) {
  fake_->wait_for_release = true;
  std::promise<void> release;
  fake_->release = release.get_future().share();
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  clock_->Advance(kWindow);
  ASSERT_OK(db_->Put(WriteOptions(), "last", "1"));
  fake_->started.get_future().wait();

  std::atomic<int> finished_when_put_returned{-1};
  std::thread writer([&] {
    ASSERT_OK(db_->Put(WriteOptions(), "held", "1"));
    finished_when_put_returned.store(fake_->finished.load());
  });
  clock_->Advance(std::chrono::seconds(5));
  release.set_value();
  writer.join();
  EXPECT_EQ(finished_when_put_returned.load(), 1);
  EXPECT_GE(tuned()->GetAutoTuneStatus().held_micros, 5000000u);
}

TEST_F(AutoTuneDBTest, WithoutHoldRequestsRunDuringTheTuning) {
  tuning_.hold_during_tuning = false;
  fake_->wait_for_release = true;
  std::promise<void> release;
  fake_->release = release.get_future().share();
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  EndWindow();
  fake_->started.get_future().wait();
  ASSERT_OK(db_->Put(WriteOptions(), "during", "1"));
  EXPECT_TRUE(fake_->running.load());
  release.set_value();
  ASSERT_OK(tuned()->NotifyShift());
  EXPECT_EQ(tuned()->GetAutoTuneStatus().phase, 2u);
}

TEST_F(AutoTuneDBTest, AShiftCancelsTheTuningAndStartsOver) {
  fake_->wait_for_cancel = true;
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  EndWindow();
  fake_->started.get_future().wait();
  ASSERT_OK(tuned()->NotifyShift());
  const AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.phase, 2u);
  EXPECT_EQ(status.tunings, 0u);
  EXPECT_EQ(status.state, AutoTuneState::kRecording);
  const std::vector<std::string> names = events_->names();
  const std::vector<std::string> tail(names.end() - 3, names.end());
  EXPECT_EQ(tail, std::vector<std::string>(
                      {"tuning_cancelled", "shift", "window_started"}));
}

TEST_F(AutoTuneDBTest, TuningsStopAtThePhaseLimit) {
  tuning_.max_tunings_per_phase = 1;
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  EndWindowAndWait();
  ASSERT_OK(db_->Put(WriteOptions(), "unrecorded", "1"));
  AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.state, AutoTuneState::kIdle);
  EXPECT_EQ(status.tunings, 1u);
  EXPECT_EQ(status.windows, 1u);
  ASSERT_OK(tuned()->NotifyShift());
  status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.state, AutoTuneState::kRecording);
  EXPECT_EQ(status.windows, 2u);
}

TEST_F(AutoTuneDBTest, TheWatchPutsBackAChangeThatSlowsTheDatabase) {
  tuning_.max_tunings_per_phase = 1;
  tuning_.watch_windows = 2;
  ShrinkBuffersInTheTuning();
  Open();
  const uint64_t before = BufferSize();
  ASSERT_OK(tuned()->NotifyShift());
  Requests(100);
  EndWindowAndWait();
  EXPECT_EQ(BufferSize(), 8388608u);
  AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.state, AutoTuneState::kWatching);
  EXPECT_NE(events_->last("watch").find("\"decision\":\"watching\""),
            std::string::npos);

  Requests(10);
  EndWindowAndWait();
  EXPECT_EQ(BufferSize(), before);
  status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.reverts, 1u);
  EXPECT_EQ(status.state, AutoTuneState::kIdle);
  const std::string watch = events_->last("watch");
  EXPECT_NE(watch.find("\"decision\":\"reverted\""), std::string::npos);
  EXPECT_NE(watch.find("\"applied\":true"), std::string::npos) << watch;
}

TEST_F(AutoTuneDBTest, TheWatchKeepsAChangeThatHoldsUp) {
  tuning_.max_tunings_per_phase = 1;
  tuning_.watch_windows = 2;
  ShrinkBuffersInTheTuning();
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  Requests(100);
  EndWindowAndWait();
  Requests(150);
  EndWindowAndWait();
  EXPECT_EQ(tuned()->GetAutoTuneStatus().state, AutoTuneState::kWatching);
  Requests(150);
  EndWindowAndWait();
  EXPECT_EQ(BufferSize(), 8388608u);
  const AutoTuneStatus status = tuned()->GetAutoTuneStatus();
  EXPECT_EQ(status.reverts, 0u);
  EXPECT_EQ(status.state, AutoTuneState::kIdle);
  EXPECT_NE(events_->last("watch").find("\"decision\":\"kept\""),
            std::string::npos);
}

TEST_F(AutoTuneDBTest, WithAKeepLevelAChangeMustShowItHelps) {
  tuning_.max_tunings_per_phase = 1;
  tuning_.watch_windows = 2;
  tuning_.keep_level = 0.5;
  ShrinkBuffersInTheTuning();
  Open();
  const uint64_t before = BufferSize();
  ASSERT_OK(tuned()->NotifyShift());
  Requests(100);
  EndWindowAndWait();
  Requests(90);
  EndWindowAndWait();
  Requests(90);
  EndWindowAndWait();
  EXPECT_EQ(BufferSize(), before);
  EXPECT_NE(events_->last("watch").find("not shown to help"),
            std::string::npos);
}

TEST_F(AutoTuneDBTest, AShiftEndsTheWatchAndKeepsTheChange) {
  tuning_.max_tunings_per_phase = 1;
  tuning_.watch_windows = 3;
  ShrinkBuffersInTheTuning();
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  Requests(100);
  EndWindowAndWait();
  ASSERT_OK(tuned()->NotifyShift());
  EXPECT_EQ(BufferSize(), 8388608u);
  EXPECT_EQ(tuned()->GetAutoTuneStatus().state, AutoTuneState::kRecording);
  const std::string watch = events_->last("watch");
  EXPECT_NE(watch.find("\"why\":\"shift\""), std::string::npos) << watch;
}

TEST_F(AutoTuneDBTest, RequestsTheRecorderSkipsAreCounted) {
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  PinnableSlice value;
  db_->GetWithMetadata(ReadOptions(), db_->DefaultColumnFamily(), "k", &value,
                       nullptr)
      .PermitUncheckedError();
  EXPECT_EQ(tuned()->GetAutoTuneStatus().unrecorded_requests, 1u);
}

TEST_F(AutoTuneDBTest, ClosingDropsTheWindowAndOpeningCleansTheWorkDir) {
  tuning_.keep_windows = false;
  Open();
  ASSERT_OK(tuned()->NotifyShift());
  ASSERT_OK(db_->Close());
  EXPECT_EQ(tuned()->GetAutoTuneStatus().state, AutoTuneState::kStopped);
  EXPECT_TRUE(tuned()->NotifyShift().IsAborted());
  EXPECT_EQ(events_->names().back(), "close");
  db_.reset();

  const std::string junk = dbname_ + "/auto_tune/junk";
  ASSERT_OK(WriteStringToFile(Env::Default(), "x", junk, false));
  Open();
  EXPECT_TRUE(Env::Default()->FileExists(junk).IsNotFound());
}

TEST_F(AutoTuneDBTest, InvalidOptionsAreRefused) {
  tuning_.window = std::chrono::microseconds(0);
  std::unique_ptr<DB> db;
  EXPECT_TRUE(AutoTuneDB::Open(options_, tuning_, dbname_, &db)
                  .IsInvalidArgument());
  tuning_.window = kWindow;
  tuning_.max_tunings_per_phase = -1;
  EXPECT_TRUE(AutoTuneDB::Open(options_, tuning_, dbname_, &db)
                  .IsInvalidArgument());
  tuning_.max_tunings_per_phase = 0;
  tuning_.ranges["DBOptions.max_background_jobs"] = AutoTuneRange{2.0, 64.0, {}};
  EXPECT_TRUE(AutoTuneDB::Open(options_, tuning_, dbname_, &db)
                  .IsInvalidArgument());
}

TEST(GateTest, HoldWaitsForRequestsInside) {
  Gate gate(SystemClock::Default().get());
  gate.Enter();
  std::atomic<bool> idle{false};
  std::thread holder([&] {
    gate.Hold();
    idle.store(true);
  });
  std::promise<void> entered;
  std::atomic<bool> second_inside{false};
  std::thread second([&] {
    while (!gate.closed()) {
      std::this_thread::yield();
    }
    entered.set_value();
    gate.Enter();
    second_inside.store(true);
    gate.Exit();
  });
  entered.get_future().wait();
  EXPECT_FALSE(idle.load());
  gate.Exit();
  holder.join();
  EXPECT_TRUE(idle.load());
  EXPECT_FALSE(second_inside.load());
  gate.Open();
  second.join();
  EXPECT_TRUE(second_inside.load());
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
