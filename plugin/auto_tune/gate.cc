#include "plugin/auto_tune/gate.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// Enter increments `inside_` and then reads `closed_`; Close writes `closed_`
// and WaitIdle then reads `inside_`. Both pairs are sequentially consistent,
// so either the request sees the gate closed and steps back out, or WaitIdle
// sees it inside and waits for its Exit.
void Gate::Enter() {
  while (true) {
    inside_.fetch_add(1);
    if (!closed_.load()) {
      return;
    }
    Exit();
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [this] { return !closed_.load(); });
  }
}

void Gate::Exit() {
  if (inside_.fetch_sub(1) == 1 && closed_.load()) {
    std::lock_guard<std::mutex> lock(mutex_);
    changed_.notify_all();
  }
}

void Gate::Close() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (!closed_.load()) {
    closed_at_ = clock_->NowMicros();
    closed_.store(true);
  }
}

void Gate::WaitIdle() {
  std::unique_lock<std::mutex> lock(mutex_);
  changed_.wait(lock, [this] { return inside_.load() == 0; });
}

void Gate::Open() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (closed_.load()) {
    const uint64_t now = clock_->NowMicros();
    held_micros_ += now > closed_at_ ? now - closed_at_ : 0;
    closed_.store(false);
    changed_.notify_all();
  }
}

uint64_t Gate::held_micros() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return held_micros_;
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
