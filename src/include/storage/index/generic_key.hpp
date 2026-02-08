#ifndef _GENERIC_KEY_HPP_
#define _GENERIC_KEY_HPP_

#include <cstring>

#include <storage/table/tuple.hpp>
#include <type/value.hpp>

template <size_t KeySize>
class GenericKey {
 public:
  inline void SetFromKey(const Tuple &tuple) {
    memset(data_, 0, KeySize);
    memcpy(data_, tuple.GetData(), tuple.GetLength());
  }

  inline void SetFromInteger(int64_t key) {
    memset(data_, 0, KeySize);
    memcpy(data_, &key, sizeof(int64_t));
  }

  inline int64_t GetAsInteger() const {
    int64_t out;
    memcpy(&out, data_, sizeof(int64_t));
    return out;
  }

  inline Value ToValue(Schema *schema, uint32_t column_idx) const {
    const char *data_ptr;
    const auto &col = schema->GetColumn(column_idx);
    const TypeId column_type = col.GetType();
    const bool is_inlined = col.IsInlined();
    if (is_inlined) {
      data_ptr = (data_ + col.GetOffset());
    } else {
      int32_t offset = *reinterpret_cast<int32_t*>(const_cast<char *>(data_ + col.GetOffset()));
      data_ptr = (data_ + offset);
    }
    return Value::DeserializeFrom(data_ptr, column_type);
  }


  inline int64_t ToString() const {
    return *reinterpret_cast<int64_t*>(const_cast<char *>(data_));
  }

  friend std::ostream& operator<<(std::ostream &os, const GenericKey &key) {
    os << key.ToString();
    return os;
  }

  char data_[KeySize];
};

template <size_t KeySize>
class GenericComparator {
 public:
  inline int operator()(const GenericKey<KeySize> &lhs, const GenericKey<KeySize> &rhs) const {
    uint32_t column_count = key_schema_->GetColumnCount();

    for (uint32_t i = 0; i < column_count; i++) {
      Value lhs_value = (lhs.ToValue(key_schema_, i));
      Value rhs_value = (rhs.ToValue(key_schema_, i));

      if (lhs_value.CompareLessThan(rhs_value) == CmpBool::CmpTrue) {
        return -1;
      }
      if (lhs_value.CompareGreaterThan(rhs_value) == CmpBool::CmpTrue) {
        return 1;
      }
    }
    return 0;
  }

  GenericComparator(const GenericComparator &other) : key_schema_{other.key_schema_} {}
  explicit GenericComparator(Schema *key_schema) : key_schema_(key_schema) {}
 private:
  Schema *key_schema_;
};

#endif
