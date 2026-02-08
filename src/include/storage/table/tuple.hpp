#ifndef _TUPLE_HPP_
#define _TUPLE_HPP_

#include <string>
#include <vector>

#include <common/config.hpp>
#include <common/rid.hpp>
#include <type/value.hpp>
#include <catalog/schema.hpp>

using Timestamp_t = int64_t;
const Timestamp_t INVALID_TS = -1;

static constexpr size_t TUPLE_META_SIZE = 16;

struct TupleMeta {
  Timestamp_t ts_;
  bool is_deleted_;

  friend auto operator==(const TupleMeta &a, const TupleMeta &b) {
    return a.ts_ == b.ts_ && a.is_deleted_ == b.is_deleted_;
  }

  friend auto operator!=(const TupleMeta &a, const TupleMeta &b) { return !(a == b); }
};

static_assert(sizeof(TupleMeta) == TUPLE_META_SIZE);

class Tuple {
  friend class TablePage;
  friend class TableHeap;
  friend class TableIterator;
public:
  Tuple() = default;
  explicit Tuple(RID rid) : rid_(rid) {}

  static Tuple Empty() { return Tuple{RID{INVALID_PAGE_ID, 0}}; }
  Tuple(std::vector<Value> values, const Schema *schema);
  Tuple(RID rid, const char *data, uint32_t size);
  Tuple(const Tuple &other) = default;
  Tuple(Tuple &&other) noexcept = default;

  Tuple& operator=(const Tuple &other) = default;
  Tuple& operator=(Tuple &&other) noexcept = default;

  void SerializeTo(char *storage) const;
  void DeserializeFrom(const char *storage);

  inline RID GetRid() const { return rid_; }
  inline void SetRid(RID rid) { rid_ = rid; }

  inline const char* GetData() const { return data_.data(); }
  inline uint32_t GetLength() const { return data_.size(); }

  Value GetValue(const Schema *schema, uint32_t column_idx) const;
  Tuple KeyFromTuple(const Schema &schema, const Schema &key_schema, const std::vector<uint32_t> &key_attrs) const;

  inline bool IsNull(const Schema *schema, uint32_t column_idx) const {
    Value value = GetValue(schema, column_idx);
    return value.IsNull();
  }

  std::string ToString(const Schema *schema) const;
  friend inline auto IsTupleContentEqual(const Tuple &a, const Tuple &b) { return a.data_ == b.data_; }
private:
  const char* GetDataPtr(const Schema *schema, uint32_t column_idx) const;

  RID rid_{};
  std::vector<char> data_;
};

#endif
