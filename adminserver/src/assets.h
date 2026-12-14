#pragma once
#include <map>
#include <string_view>

namespace kyte::admin {
using Assets = std::map<std::string_view, std::string_view>;
extern const Assets kAssets;
}  // namespace kyte::admin
