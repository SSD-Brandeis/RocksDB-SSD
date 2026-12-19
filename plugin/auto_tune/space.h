#pragma once

#include <map>
#include <string>
#include <utility>
#include <vector>

#include "plugin/auto_tune/auto_tune.h"
#include "plugin/auto_tune/knobs.h"
#include "plugin/auto_tune/settings.h"
#include "plugin/auto_tune/validate.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Random64;

namespace auto_tune {

class JsonWriter;

// The values a tuner may give one knob, as a function of a number in [0, 1).
// The same rules as the LLSM sampler (src/llsm/sampling/space.py).
struct Dimension {
  static constexpr double kSpecialShare = 0.2;
  static constexpr double kLogRatio = 16.0;

  const KnobInfo* knob = nullptr;
  // Choices and booleans, drawn evenly.
  std::vector<std::string> levels;
  // Numbers: the range, on a log scale when it spans kLogRatio or more, and
  // the special values, drawn kSpecialShare of the time.
  double low = 0.0;
  double high = 0.0;
  bool log = false;
  bool power_of_two = false;
  std::vector<std::string> specials;

  std::string Value(double u) const;
  // The value nearest to `x` in the range, rounded as Value rounds.
  std::string At(double x) const;
  // A u whose Value is `value`: the middle of a level's or a special's share,
  // or its place in the range (clipped to it). False when `value` is none of
  // them.
  bool Position(const std::string& value, double* u) const;
};

// A value a screening tries for a knob, from its current value.
struct Move {
  std::string value;
  // +1 a larger value (or true), -1 a smaller one (or false), 0 another
  // choice.
  int sign = 0;
};

// The moves of a knob from `current`: for a number, x4 and /4 on a log range
// or a quarter of the range up and down on a linear one, clipped to the range
// (from a special or missing value, the range's quarter points); for a
// boolean, the other value; for a choice, the next two levels after the
// current one. A move to the current value is left out; up moves first.
std::vector<Move> Moves(const Dimension& dimension,
                        const Settings& current);

struct Space {
  std::vector<Dimension> dimensions;
  // Knobs left out, and why.
  std::vector<std::pair<std::string, std::string>> fixed;
  // Choices and special values left out, as "knob=value", and why.
  std::vector<std::pair<std::string, std::string>> excluded;

  // The dimensions of the named knobs, in this space's order.
  Space Subspace(const std::vector<std::string>& names) const;
  void WriteJson(JsonWriter* json) const;
};

// The dimensions of `knobs` on a database holding `current`. A choice or
// special value that validation refuses as the only change is left out.
// Dimensions come in an order where a factory precedes its parameters.
Space BuildSpace(const std::vector<const KnobInfo*>& knobs,
                 const Settings& current, const Machine& machine,
                 const ValidationPolicy& policy);

// OK when every range names a live knob and fits it (AutoTuneOptions::ranges).
Status CheckRanges(const std::map<std::string, AutoTuneRange>& ranges);

// Narrows the dimensions `ranges` names (checked by CheckRanges): a number to
// the overlap of both ranges, without its special values, on a log scale only
// when the overlap spans Dimension::kLogRatio; a choice to the levels both
// allow. A dimension left with fewer than two values moves to `fixed`.
void NarrowSpace(const std::map<std::string, AutoTuneRange>& ranges,
                 Space* space);

// The change that puts every dimension at its value for `u` (one number per
// dimension). A knob is left out when its value equals the current one, or
// when the choice it needs or that opens it does not hold for the current
// knobs with the values before it.
Settings ChangeAt(const Space& space, const Settings& current,
                  const std::vector<double>& u);

// The change that sets the knobs in `values` (dimensions of `space`), in the
// space's order. A knob is left out when its value equals the current one or
// its conditions do not hold with the values before it; a factory parameter
// the change opens that has no value gets the middle of its range.
Settings MoveChange(const Space& space, const Settings& current,
                    const Settings& values);

// A random change that validation accepts: drawn, and the knobs named in
// errors drawn again, up to `rounds` times. Returns Incomplete with the last
// draw in *change if none was accepted.
Status DrawChange(const Space& space, const Settings& current,
                  const Machine& machine, const ValidationPolicy& policy,
                  int rounds, Random64* random, Settings* change);

// A number in [0, 1).
double Unit(Random64* random);

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
