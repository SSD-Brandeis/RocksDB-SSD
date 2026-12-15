#include "plugin/auto_tune/methods/methods.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

Status NewKnobSelector(const std::string& name,
                       std::unique_ptr<KnobSelector>* selector) {
  if (name == "all") {
    *selector = NewAllSelector();
  } else if (name == "random") {
    *selector = NewRandomSelector();
  } else if (name == "group_screening") {
    *selector = NewGroupScreening();
  } else if (name == "plackett_burman") {
    *selector = NewPlackettBurman(false);
  } else if (name == "plackett_burman_foldover") {
    *selector = NewPlackettBurman(true);
  } else if (name == "lasso") {
    *selector = NewLassoSelector();
  } else if (name == "morris") {
    *selector = NewMorrisSelector();
  } else if (name == "sequential_bifurcation") {
    *selector = NewSequentialBifurcation();
  } else if (name == "random_forest") {
    *selector = NewRandomForestSelector();
  } else if (name == "fanova") {
    *selector = NewFanovaSelector();
  } else if (name == "callback") {
    *selector = NewCallbackSelector();
  } else {
    return Status::InvalidArgument("unknown knob selector", name);
  }
  return Status::OK();
}

Status NewTuner(const std::string& name, std::unique_ptr<Tuner>* tuner) {
  if (name == "random") {
    *tuner = NewRandomTuner();
  } else if (name == "gp_bo") {
    *tuner = NewGpBoTuner();
  } else {
    return Status::InvalidArgument("unknown tuner", name);
  }
  return Status::OK();
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
