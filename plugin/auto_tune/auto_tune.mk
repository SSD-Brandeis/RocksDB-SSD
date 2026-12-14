auto_tune_SOURCES = auto_tune_db_impl.cc chain.cc change.cc gate.cc json.cc knobs.cc live_knobs.cc profile.cc prune.cc recording.cc replay.cc settings.cc space.cc trial.cc validate.cc methods/methods.cc methods/registry.cc methods/math/design.cc methods/math/gp.cc methods/math/lasso.cc methods/selectors/all.cc methods/selectors/callback.cc methods/selectors/group_screening.cc methods/selectors/lasso.cc methods/selectors/plackett_burman.cc methods/selectors/random.cc methods/tuners/gp_bo.cc methods/tuners/random.cc
auto_tune_HEADERS = auto_tune.h
auto_tune_TESTS = auto_tune_recording_test.cc auto_tune_db_test.cc auto_tune_knobs_test.cc auto_tune_chain_test.cc methods/auto_tune_methods_test.cc
auto_tune_LIBS =
