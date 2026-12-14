#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>

#include "rocksdb/system_clock.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

// Lets the application's requests through, or holds them while the database
// is between windows or being tuned. Entering and leaving an open gate costs
// two atomic operations; only a closed gate takes the lock.
class Gate {
 public:
  explicit Gate(SystemClock* clock) : clock_(clock) {}

  // Waits while the gate is closed, then counts the caller as inside.
  void Enter();
  void Exit();

  // Requests that have not entered wait from now on. Idempotent.
  void Close();
  // Returns once no request is inside. Call after Close.
  void WaitIdle();
  void Hold() {
    Close();
    WaitIdle();
  }
  // Lets waiting and new requests through.
  void Open();

  bool closed() const { return closed_.load(); }
  // Time the gate was closed, in all.
  uint64_t held_micros() const;

 private:
  SystemClock* const clock_;
  std::atomic<int64_t> inside_{0};
  std::atomic<bool> closed_{false};
  mutable std::mutex mutex_;
  std::condition_variable changed_;
  uint64_t closed_at_ = 0;
  uint64_t held_micros_ = 0;
};

// Counts a request as inside the gate for its lifetime.
class GateGuard {
 public:
  explicit GateGuard(Gate* gate) : gate_(gate) { gate_->Enter(); }
  ~GateGuard() { gate_->Exit(); }
  GateGuard(const GateGuard&) = delete;
  GateGuard& operator=(const GateGuard&) = delete;

 private:
  Gate* gate_;
};

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE
