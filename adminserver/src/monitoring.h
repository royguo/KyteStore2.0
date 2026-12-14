#pragma once
#include <atomic>
#include <thread>

#include "config.h"

namespace kyte::admin {
struct Child {
  std::string name;               // Component name for supervisor diagnostics.
  Path binary;                    // Absolute path inside the installed distribution.
  std::vector<std::string> args;  // No credentials, only flags and private config paths.
};
void CheckMonitoring(const Config&, const Path& home, const Path& state);
std::vector<Child> PrepareMonitoring(const Config&, const Path& home, const Path& state);
class Supervisor {
 public:
  void Start(std::vector<Child>);
  ~Supervisor();

 private:
  void Run(const Child&);
  std::atomic<bool> stopping_{false};
  std::vector<std::thread> threads_;
};
}  // namespace kyte::admin
