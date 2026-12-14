#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "plugin/auto_tune/space.h"
#include "plugin/auto_tune/trial.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// What a tuning optimizes, and what a winner must not break.
struct Objective {
  // A winner's throughput beats the current options' by at least this share.
  double min_improvement = 0.05;
  // A winner's share of time in write stalls exceeds the current options' by
  // at most this.
  double stall_slack = 0.01;

  // Higher is better; zero for a trial that was not measured.
  double Score(const TrialResult& trial) const { return trial.throughput(); }
  // Whether `trial` may replace the options `baseline` measured.
  bool Beats(const TrialResult& trial, const TrialResult& baseline) const;
};

struct MethodContext {
  // The candidate knobs, as dimensions.
  const Space* space = nullptr;
  TrialRunner* trials = nullptr;
  const Objective* objective = nullptr;
  Machine machine{};
  ValidationPolicy policy{};
  // Trials the method may run; the runner's own budget also stops it.
  uint64_t budget = 0;
  uint64_t seed = 0;
};

struct RankedKnob {
  std::string knob;
  double importance = 0.0;
  // +1 when raising the knob helps, -1 when lowering it does, 0 unknown.
  int direction = 0;
};

// Ranks the candidate knobs by how much they matter for the window, running
// trials if it needs them.
class KnobSelector {
 public:
  virtual ~KnobSelector() = default;
  virtual const char* Name() const = 0;
  virtual Status Select(const MethodContext& context,
                        std::vector<RankedKnob>* ranked) = 0;
};

// Searches the selected knobs for better options by running trials. The
// trials it and the selector ran are in context.trials->results().
class Tuner {
 public:
  virtual ~Tuner() = default;
  virtual const char* Name() const = 0;
  virtual Status Tune(const MethodContext& context) = 0;
};

// Built in: "all" (every candidate, no trials).
Status NewKnobSelector(const std::string& name,
                       std::unique_ptr<KnobSelector>* selector);
// Built in: "random" (random search).
Status NewTuner(const std::string& name, std::unique_ptr<Tuner>* tuner);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
