#pragma once
#include "config.h"

namespace kyte::admin {
void Serve(const Config& config, const Path& state, const Path& save_to = {});
}  // namespace kyte::admin
