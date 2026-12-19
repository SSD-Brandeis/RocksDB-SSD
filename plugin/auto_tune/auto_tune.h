#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/utilities/stackable_db.h"

namespace ROCKSDB_NAMESPACE {

// Receives every step of the tuning as an event: a name ("shift",
// "window_started", "window_closed", "tuning_finished", ...) and a JSON object
// with its details. Called from the tuning thread, one event at a time; it
// must not call back into the database.
class AutoTuneListener {
 public:
  virtual ~AutoTuneListener() = default;
  virtual void OnEvent(const std::string& name, const std::string& json) = 0;
};

// A knob's place in a ranking: how much it matters for the window and which
// way helps.
struct AutoTuneKnobRank {
  std::string knob;
  double importance = 0.0;
  // +1 when a larger value (or true) helps, -1 when a smaller one (or false)
  // does, 0 unknown.
  int direction = 0;
};

// A narrower search range for one knob: [low, high] for a number, or some of
// its choices ("false" and "true" for a boolean) as levels.
struct AutoTuneRange {
  double low = 0.0;
  double high = 0.0;
  std::vector<std::string> levels;
};

// Ranks the candidate knobs of a tuning for the "callback" selector, for
// example by asking a language model: the database makes no network calls
// and holds no keys, the application does. Called on the tuning thread.
class AutoTuneKnobRanker {
 public:
  virtual ~AutoTuneKnobRanker() = default;
  // `request` is a JSON object: "profile" (the window's requests), "tree" (the
  // tree its snapshot holds), "baseline" (the trial of the current options)
  // and "knobs", one object per candidate with its "name", "current" value,
  // "kind", "levels" or "low", "high", "log" and "specials", "group",
  // "branch" and "source" (the RocksDB header line that documents it).
  // Fills *ranked, most important first. Names that are not candidates are
  // ignored; candidates left out follow, in the request's order.
  virtual Status Rank(const std::string& request,
                      std::vector<AutoTuneKnobRank>* ranked) = 0;
};

struct AutoTuneOptions {
  // Where recordings, snapshots and trial databases are kept. Empty means
  // <db>/auto_tune. RocksDB ignores this directory inside a database
  // directory. Its contents are deleted when the database opens.
  std::string work_dir;

  // How long one window records the application's requests before they are
  // tuned on.
  std::chrono::microseconds window = std::chrono::seconds(60);

  // Tunings after each shift, back to back. Zero keeps tuning until the next
  // shift.
  int max_tunings_per_phase = 0;

  // For development and experiments: while a tuning runs, the application's
  // requests wait and the live database's background work is paused, so the
  // tuning neither competes with the application nor lets the live database
  // catch up on compactions for free. When false, the application keeps
  // running and requests wait only for the moment a window starts or ends.
  bool hold_during_tuning = true;

  // Record the values of writes. When false only their lengths are kept and
  // a replay writes filler of the same length, which changes compression.
  bool record_values = true;

  // Keep each window's recording and snapshot after its tuning, for
  // inspection. They are deleted otherwise.
  bool keep_windows = false;

  // How a tuning looks for better options: the knobs that survive pruning
  // go to the selector, which ranks them; the tuner searches the top ones.
  // Selectors: "all" (every knob, no trials), "random" (a random order, no
  // trials), "group_screening", "plackett_burman",
  // "plackett_burman_foldover", "lasso", "morris", "sequential_bifurcation",
  // "random_forest", "fanova", "callback" (knob_ranker). Tuners: "random",
  // "gp_bo".
  std::string selector = "all";
  std::string tuner = "random";

  // A selector that screens the knobs first, on half of the selection
  // budget; `selector` then ranks only the ones it found to matter. Empty
  // means none.
  std::string screen;

  // The order group_screening screens knob groups in: "random", or
  // "signals", most of the baseline trial's time the group can act on first
  // (point reads, scans, unstalled writes, or the stalls and debt compaction
  // leaves), with every fourth group drawn at random; or "costs": the
  // baseline trial's time is split into costs (wasted probes, block and row
  // re-reads a cache four times larger would serve, scan reads, read CPU,
  // index and filter misses, stalls by cause, writes, and the time to repay
  // the debt it added), each group is bounded by the costs it can act on, the
  // groups whose bound is below min_improvement are skipped, a group screened
  // without a gain halves the rank of the groups sharing its main cost, and
  // screening stops once a move beats every bound left. The costs are in the
  // tuning report.
  std::string group_order = "random";

  // Ranks the knobs for selector "callback".
  std::shared_ptr<AutoTuneKnobRanker> knob_ranker;

  // Trials per tuning, the baseline (the current options) included. Each
  // replays the window on a copy of its snapshot.
  int trial_budget = 20;

  // Most of the budget the selector may use.
  double selection_share = 0.5;

  // Knobs the tuner searches: the selector's top ones. Zero means all; the
  // "all" selector always passes every knob.
  int top_knobs = 5;

  // Narrower search ranges, by full knob name (for example
  // "DBOptions.max_background_jobs"). A range lies inside the knob's own and
  // leaves out its special values; levels are some of its choices. Opening
  // fails on a knob that is not live or a range that does not fit it. A knob
  // a tuning does not search is ignored.
  std::map<std::string, AutoTuneRange> ranges;

  // A branch of the knob tree is dropped when its share of the window is
  // below this: reads by their share of the baseline trial's time, writes by
  // their share of the window's operations.
  double prune_share = 0.05;

  // A trial stops once it has run this multiple of the baseline's time.
  double trial_time_cap = 1.25;

  // The best trial is applied only when its score beats the current
  // options' by this share and its share of time in write stalls is at most
  // the current options' plus stall_slack.
  double min_improvement = 0.05;
  double stall_slack = 0.01;

  // A trial's score counts the compaction debt it leaves: its operations over
  // its replay time plus the time repaying the debt it added would take, at
  // the rate the baseline trial's compactions read. The debt is measured
  // after the trial's options are put back to the current ones, so options
  // that change how debt is computed (level sizes, compaction style) are
  // weighed by the same rule. False scores raw throughput.
  bool count_debt = true;

  // The best trial and the current options are each measured this many times
  // less one more, alternating, and the best is applied only if the geometric
  // mean of its repeats' rates beats that of the current options' repeats.
  // The earlier trials do not count: the best was picked for its score, and
  // the first trial of a window reads a cold snapshot. One applies the best
  // single trial. The repeats come on top of trial_budget.
  int confirm_trials = 3;

  // After a change is applied, the live database's throughput in the
  // following windows (recorded for a tuning or only timed) is compared with
  // that of the window the change was found on, for up to this many windows.
  // Zero turns the watch off.
  int watch_windows = 2;
  // A watched window slower than the tuned window by more than this share
  // puts the change back.
  double revert_drop = 0.25;
  // Above zero, a change is also put back when, at the end of its watch, the
  // one-sided 95% Wilson lower bound of the share of watched windows at least
  // as fast as the tuned window is below this level.
  double keep_level = 0.0;

  // Memory the process may use, which candidates are validated against.
  // Zero means the machine's physical memory. A trial runs beside the live
  // database, which holds still while it is tuned, so its candidates get
  // what the process does not hold yet of 0.9 of the limit, and a trial
  // stops (outcome "memory") once the process holds that much. With a limit,
  // a tuning runs no more trials once one leaves the process holding 64 MiB
  // more than before the first, since the live database would lose it.
  uint64_t memory_limit = 0;

  // Bounds and rules stated only in RocksDB's documentation warn instead of
  // refusing a candidate.
  bool relax_doc = false;

  // Seed of the selector and tuner. Zero takes one from the clock.
  uint64_t seed = 0;

  std::shared_ptr<AutoTuneListener> listener;

  // Called before each trial; for example to drop the operating system's page
  // cache so every trial starts cold.
  std::function<void()> before_trial;

  // The clock windows are timed with. nullptr means SystemClock::Default().
  std::shared_ptr<SystemClock> clock;
};

enum class AutoTuneState : uint8_t {
  kIdle,       // no window: before the first shift, or tunings used up
  kRecording,  // a window is recording the application's requests
  kTuning,     // a finished window is being tuned on
  kWatching,   // timing the live database after a change (watch_windows)
  kStopped,    // closed, or stopped after an error
};

struct AutoTuneStatus {
  AutoTuneState state = AutoTuneState::kIdle;
  // Shifts the application signalled.
  uint64_t phase = 0;
  // Windows started, and tunings finished, since the database opened.
  uint64_t windows = 0;
  uint64_t tunings = 0;
  // Requests recorded in the current window and the recording's size.
  uint64_t recorded_requests = 0;
  uint64_t recorded_bytes = 0;
  // Requests of kinds the recorder does not keep (timestamps, wide columns,
  // merge operands, ...). They run as usual but a replay will not have them.
  uint64_t unrecorded_requests = 0;
  // Time the application's requests were held, since the database opened.
  uint64_t held_micros = 0;
  // Changes put back by the watch.
  uint64_t reverts = 0;
  std::string last_error;
  // The last finished tuning's report, as JSON.
  std::string last_tuning;
};

// A database that tunes its own options while the application uses it.
//
//   std::unique_ptr<DB> db;
//   Status s = AutoTuneDB::Open(options, AutoTuneOptions(), path, &db);
//   ... db->Put(...), db->Get(...), db->NewIterator(...) ...
//   static_cast<AutoTuneDB*>(db.get())->NotifyShift();  // the workload changes
//
// After each shift it records a window of the application's requests and a
// snapshot of the database where the window started, then looks for better
// options by replaying the window on copies of the snapshot, and applies what
// it finds to the live database. Only the default column family is tuned.
// Thread-safe like any DB.
class AutoTuneDB : public StackableDB {
 public:
  static Status Open(const Options& options, const AutoTuneOptions& tuning,
                     const std::string& name, std::unique_ptr<DB>* dbptr);

  // The application's workload changes now. Drops the window being recorded
  // or tuned on, and starts a new one; returns once it has started.
  virtual Status NotifyShift() = 0;

  virtual AutoTuneStatus GetAutoTuneStatus() const = 0;

 protected:
  explicit AutoTuneDB(DB* db) : StackableDB(db) {}
};

}  // namespace ROCKSDB_NAMESPACE
