#include "page/page.h"

#include <bit>
#include <cstring>

#include "storage/format.h"

namespace kytestore::tree::detail {
// These helpers access already validated, possibly unaligned little-endian
// length fields. Untrusted disk input is checked in the frame decoder.
static uint32_t Little(uint32_t value) {
  if constexpr (std::endian::native == std::endian::little) return value;
  return __builtin_bswap32(value);
}
static uint32_t Length(const char* p) {
  uint32_t n;
  std::memcpy(&n, p, sizeof(n));
  return Little(n);
}
std::string_view Image::Key(size_t i) const {
  auto p = data_.data() + offsets_[i].offset;
  return {p + 4, Length(p)};
}
Entry Image::At(size_t i) const {
  auto key = Key(i);
  auto v = key.data() + key.size();
  auto n = Length(v);
  return {key, std::string_view(v + 4, n == UINT32_MAX ? 0 : n), n == UINT32_MAX};
}
static uint32_t Suffix(std::string_view key) {
  uint32_t v;
  std::memcpy(&v, key.data() + key.size() - 4, 4);
  if constexpr (std::endian::native == std::endian::little) return __builtin_bswap32(v);
  return v;
}
size_t Image::LowerBound(std::string_view key, size_t first) const {
  auto last = Count();
  if (width_ && key.size() == width_) {
    const auto prefix = key.substr(0, width_ - 4);
    if (Key(0).starts_with(prefix) && Key(last - 1).starts_with(prefix)) {
      const auto suffix = Suffix(key);
      while (first < last) {
        size_t mid = first + (last - first) / 2;
        if (offsets_[mid].suffix < suffix)
          first = mid + 1;
        else
          last = mid;
      }
      return first;
    }
  }
  while (first < last) {
    size_t mid = first + (last - first) / 2;
    if (Key(mid) < key)
      first = mid + 1;
    else
      last = mid;
  }
  return first;
}
std::optional<Entry> Image::Exact(std::string_view key) const {
  auto pos = LowerBound(key);
  if (pos == Count() || Key(pos) != key) return {};
  return At(pos);
}
void Image::Index(std::string_view key, size_t offset) {
  if (offsets_.empty())
    width_ = key.size() >= 4 ? key.size() : 0;
  else if (width_ != key.size())
    width_ = 0;
  offsets_.push_back({static_cast<uint32_t>(offset), width_ ? Suffix(key) : 0});
}
Image::Image(std::string_view payload, std::span<const Entry> validated) : data_(payload) {
  // A clean disk page already has the packed representation. Rebuild
  // just its in-memory search index after validating the complete frame.
  offsets_.reserve(validated.size());
  size_t offset = 0;
  for (auto& row : validated) {
    Index(row.key, offset);
    offset += Wire(row);
  }
}
void Image::Append(Entry row) {
  Index(row.key, data_.size());
  auto k = Little(row.key.size());
  auto v = Little(row.erased ? UINT32_MAX : row.value.size());
  data_.append(reinterpret_cast<const char*>(&k), 4);
  if (!row.key.empty()) data_.append(row.key);
  data_.append(reinterpret_cast<const char*>(&v), 4);
  if (!row.erased && !row.value.empty()) data_.append(row.value);
}
void Image::Append(const Image& from, size_t begin, size_t end) {
  if (begin == end) return;
  auto offset = from.Offset(begin);
  auto base = data_.size();
  data_.append(from.data_, offset, from.Offset(end) - offset);
  auto pos = offsets_.size();
  if (!pos)
    width_ = from.width_;
  else if (width_ != from.width_)
    width_ = 0;
  if (base == offset) {
    offsets_.insert(offsets_.end(), from.offsets_.begin() + begin, from.offsets_.begin() + end);
    return;
  }
  offsets_.resize(pos + end - begin);
  for (size_t j = begin; j < end; ++j)
    offsets_[pos++] = {static_cast<uint32_t>(base + (from.offsets_[j].offset - offset)), from.offsets_[j].suffix};
}
Image::Image(const Image& from, size_t begin, size_t end) { Append(from, begin, end); }
Image::Image(std::span<const Entry> edits, const Image* older) {
  size_t size = older ? older->data_.size() : 0;
  for (auto& e : edits) size += Wire(e);
  data_.reserve(size);
  offsets_.reserve(edits.size() + (older ? older->Count() : 0));
  size_t pos = 0;
  for (auto& e : edits) {
    if (older && pos < older->Count()) {
      size_t stop = older->LowerBound(e.key, pos);
      Append(*older, pos, stop);
      pos = stop + (stop < older->Count() && older->Key(stop) == e.key);
    }
    Append(e);
  }
  if (older) Append(*older, pos, older->Count());
}
// This merge always starts at a base page. Once an erase has suppressed its
// older value there is no earlier layer left to hide.
Image::Image(const Image& older, const Image& newer) {
  data_.reserve(older.data_.size() + newer.data_.size());
  offsets_.reserve(older.Count() + newer.Count());
  size_t pos = 0;
  for (size_t i = 0; i < newer.Count(); ++i) {
    auto e = newer.At(i);
    auto first = pos;
    while (pos < older.Count() && older.Key(pos) < e.key) ++pos;
    Append(older, first, pos);
    if (pos < older.Count() && older.Key(pos) == e.key) ++pos;
    if (!e.erased) Append(newer, i, i + 1);
  }
  Append(older, pos, older.Count());
}
void Footprint::Account(const Leaf& leaf, int sign) {
  uint64_t count = 0;
  for (size_t i = 0; i < leaf.parts.size(); ++i) {
    const auto& part = leaf.parts[i];
    bytes += sign * (part.dirty ? kPageOverhead + part.dirty->Payload().size() : uint64_t(part.length));
    if (i && part.segment) ++count;
  }
  fragments += sign * count;
  if (count) pages += sign;
}
size_t Leaf::Dirty() const {
  size_t bytes = 0;
  for (auto& p : parts)
    if (p.dirty) bytes += p.dirty->Charge();
  return bytes;
}
size_t Root::Locate(std::string_view key) const {
  // The first separator is always empty, even after the first key is deleted.
  return pages.Locate(key);
}

Rows Normalize(std::span<const Record> rows) {
  // Borrow the caller's strings until the synchronous submit returns. They
  // are copied exactly once into the immutable page and separately into WAL.
  Rows sorted;
  sorted.reserve(rows.size());
  bool ordered = true;
  for (auto& r : rows) {
    if (!sorted.empty() && sorted.back().key >= r.key) ordered = false;
    sorted.push_back({r.key, r.value, r.erased});
  }
  if (ordered) return sorted;
  std::stable_sort(sorted.begin(), sorted.end(), [](auto& a, auto& b) { return a.key < b.key; });
  size_t used = 0;
  for (size_t i = 0; i < sorted.size(); ++i) {
    if (i + 1 < sorted.size() && sorted[i].key == sorted[i + 1].key) continue;
    if (i != used) sorted[used] = std::move(sorted[i]);
    ++used;
  }
  sorted.resize(used);
  return sorted;
}

static const Image& Pinned(const Pin& p) { return *p; }
static const Image& Pinned(const Part& p) { return *p.dirty; }
template <class Layer>
static std::optional<Entry> FindPrevious(std::span<const Layer> layers, std::string_view key) {
  bool inclusive = true;
  for (;;) {
    std::optional<Entry> best;
    for (auto it = layers.rbegin(); it != layers.rend(); ++it) {
      auto& page = Pinned(*it);
      size_t i = page.LowerBound(key);
      if (inclusive && i < page.Count() && page.Key(i) == key) {
        best = page.At(i);
        break;
      }
      if (!i) continue;
      auto candidate = page.At(i - 1);
      if (!best || candidate.key > best->key) best = candidate;
    }
    if (!best || !best->erased) return best;
    key = best->key;
    inclusive = false;
  }
}
std::optional<Entry> Previous(std::span<const Pin> layers, std::string_view key) { return FindPrevious(layers, key); }
std::optional<Entry> Previous(std::span<const Part> resident, std::string_view key) {
  return FindPrevious(resident, key);
}
Status Materialize(Context& c, const Leaf& leaf, Pin& image) {
  if (leaf.parts.front().dirty) {
    // An unpublished base has no persisted fragments above it.
    image = leaf.parts.front().dirty;
    for (size_t i = 1; i < leaf.parts.size(); ++i) image = std::make_shared<Image>(*image, *leaf.parts[i].dirty);
    return {};
  }
  std::vector<Pin> pins(leaf.parts.size());
  std::vector<Need> needs;
  needs.reserve(pins.size());
  for (size_t i = 0; i < pins.size(); ++i) needs.push_back({&leaf, i, &pins[i]});
  if (auto s = c.cache.Load(needs); !s.ok()) return s;
  image = pins.front();
  for (size_t i = 1; i < pins.size(); ++i) image = std::make_shared<Image>(*image, *pins[i]);
  return {};
}
}  // namespace kytestore::tree::detail
