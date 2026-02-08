#include <cassert>
#include <string>
#include <utility>

#include <catalog/column.hpp>
#include <common/exception.hpp>
#include <type/type.hpp>
#include <type/value.hpp>
#include <type/vector_type.hpp>

Value::Value(const Value &other) {
  type_id_ = other.type_id_;
  size_ = other.size_;
  manage_data_ = other.manage_data_;
  value_ = other.value_;
  switch (type_id_) {
    case TypeId::VARCHAR:
    case TypeId::VECTOR:
      if (size_.len_ == TYPE_VALUE_NULL) {
        value_.varlen_ = nullptr;
      } else {
        if (manage_data_) {
          value_.varlen_ = new char[size_.len_];
          memcpy(value_.varlen_, other.value_.varlen_, size_.len_);
        } else {
          value_ = other.value_;
        }
      }
      break;
    default:
      value_ = other.value_;
  }
}

Value&  Value::operator=(Value other) {
  Swap(*this, other);
  return *this;
}

Value::Value(TypeId type, int8_t i) : Value(type) {
  switch (type) {
    case TypeId::BOOLEAN:
      value_.boolean_ = i;
      size_.len_ = (value_.boolean_ == TYPE_BOOLEAN_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TINYINT:
      value_.tinyint_ = i;
      size_.len_ = (value_.tinyint_ == TYPE_INT8_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::SMALLINT:
      value_.smallint_ = i;
      size_.len_ = (value_.smallint_ == TYPE_INT16_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::INTEGER:
      value_.integer_ = i;
      size_.len_ = (value_.integer_ == TYPE_INT32_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::BIGINT:
      value_.bigint_ = i;
      size_.len_ = (value_.bigint_ == TYPE_INT64_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for one-byte Value constructor");
  }
}

Value::Value(TypeId type, int16_t i) : Value(type) {
  switch (type) {
    case TypeId::BOOLEAN:
      value_.boolean_ = i;
      size_.len_ = (value_.boolean_ == TYPE_BOOLEAN_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TINYINT:
      value_.tinyint_ = i;
      size_.len_ = (value_.tinyint_ == TYPE_INT8_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::SMALLINT:
      value_.smallint_ = i;
      size_.len_ = (value_.smallint_ == TYPE_INT16_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::INTEGER:
      value_.integer_ = i;
      size_.len_ = (value_.integer_ == TYPE_INT32_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::BIGINT:
      value_.bigint_ = i;
      size_.len_ = (value_.bigint_ == TYPE_INT64_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TIMESTAMP:
      value_.timestamp_ = i;
      size_.len_ = (value_.timestamp_ == TYPE_TIMESTAMP_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for two-byte Value constructor");
  }
}

Value::Value(TypeId type, int32_t i) : Value(type) {
  switch (type) {
    case TypeId::BOOLEAN:
      value_.boolean_ = i;
      size_.len_ = (value_.boolean_ == TYPE_BOOLEAN_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TINYINT:
      value_.tinyint_ = i;
      size_.len_ = (value_.tinyint_ == TYPE_INT8_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::SMALLINT:
      value_.smallint_ = i;
      size_.len_ = (value_.smallint_ == TYPE_INT16_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::INTEGER:
      value_.integer_ = i;
      size_.len_ = (value_.integer_ == TYPE_INT32_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::BIGINT:
      value_.bigint_ = i;
      size_.len_ = (value_.bigint_ == TYPE_INT64_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TIMESTAMP:
      value_.timestamp_ = i;
      size_.len_ = (value_.timestamp_ == TYPE_TIMESTAMP_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for integer_ Value constructor");
  }
}

Value::Value(TypeId type, int64_t i) : Value(type) {
  switch (type) {
    case TypeId::BOOLEAN:
      value_.boolean_ = i;
      size_.len_ = (value_.boolean_ == TYPE_BOOLEAN_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TINYINT:
      value_.tinyint_ = i;
      size_.len_ = (value_.tinyint_ == TYPE_INT8_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::SMALLINT:
      value_.smallint_ = i;
      size_.len_ = (value_.smallint_ == TYPE_INT16_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::INTEGER:
      value_.integer_ = i;
      size_.len_ = (value_.integer_ == TYPE_INT32_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::BIGINT:
      value_.bigint_ = i;
      size_.len_ = (value_.bigint_ == TYPE_INT64_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TIMESTAMP:
      value_.timestamp_ = i;
      size_.len_ = (value_.timestamp_ == TYPE_TIMESTAMP_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for eight-byte Value constructor");
  }
}

Value::Value(TypeId type, uint64_t i) : Value(type) {
  switch (type) {
    case TypeId::BIGINT:
      value_.bigint_ = i;
      size_.len_ = (value_.bigint_ == TYPE_INT64_NULL ? TYPE_VALUE_NULL : 0);
      break;
    case TypeId::TIMESTAMP:
      value_.timestamp_ = i;
      size_.len_ = (value_.timestamp_ == TYPE_TIMESTAMP_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for timestamp_ Value constructor");
  }
}

Value::Value(TypeId type, double d) : Value(type) {
  switch (type) {
    case TypeId::DECIMAL:
      value_.decimal_ = d;
      size_.len_ = (value_.decimal_ == TYPE_DECIMAL_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for double Value constructor");
  }
}

Value::Value(TypeId type, float f) : Value(type) {
  switch (type) {
    case TypeId::DECIMAL:
      value_.decimal_ = f;
      size_.len_ = (value_.decimal_ == TYPE_DECIMAL_NULL ? TYPE_VALUE_NULL : 0);
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type for float value constructor");
  }
}

Value::Value(TypeId type, const char *data, uint32_t len, bool manage_data) : Value(type) {
  switch (type) {
    case TypeId::VARCHAR:
    case TypeId::VECTOR:
      if (data == nullptr) {
        value_.varlen_ = nullptr;
        size_.len_ = TYPE_VALUE_NULL;
      } else {
        manage_data_ = manage_data;
        if (manage_data_) {
          assert(len < TYPE_VARCHAR_MAX_LEN);
          value_.varlen_ = new char[len];
          assert(value_.varlen_ != nullptr);
          size_.len_ = len;
          memcpy(value_.varlen_, data, len);
        } else {
          value_.const_varlen_ = data;
          size_.len_ = len;
        }
      }
      break;
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type  for variable-length Value constructor");
  }
}

Value::Value(TypeId type, const std::string& data) : Value(type) {
  switch (type) {
    case TypeId::VARCHAR: {
      manage_data_ = true;
      uint32_t len = static_cast<uint32_t>(data.length()) + 1;
      value_.varlen_ = new char[len];
      assert(value_.varlen_ != nullptr);
      size_.len_ = len;
      memcpy(value_.varlen_, data.c_str(), len);
      break;
    }
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type  for variable-length Value constructor");
  }
}

Value::Value(TypeId type, const std::vector<double>& data) : Value(type) {
  switch (type) {
    case TypeId::VECTOR: {
      manage_data_ = true;
      auto len = data.size() * sizeof(double);
      value_.varlen_ = new char[len];
      assert(value_.varlen_ != nullptr);
      size_.len_ = len;
      memcpy(value_.varlen_, data.data(), len);
      break;
    }
    default:
      throw Exception(ExceptionType::INCOMPATIBLE_TYPE, "Invalid Type  for variable-length Value constructor");
  }
}

Value::~Value() {
  switch (type_id_) {
    case TypeId::VARCHAR:
    case TypeId::VECTOR:
      if (manage_data_) {
        delete[] value_.varlen_;
      }
      break;
    default:
      break;
  }
}

bool Value::CheckComparable(const Value &o) const {
  switch (GetTypeId()) {
    case TypeId::BOOLEAN:
      return (o.GetTypeId() == TypeId::BOOLEAN || o.GetTypeId() == TypeId::VARCHAR);
    case TypeId::TINYINT:
    case TypeId::SMALLINT:
    case TypeId::INTEGER:
    case TypeId::BIGINT:
    case TypeId::DECIMAL:
      switch (o.GetTypeId()) {
        case TypeId::TINYINT:
        case TypeId::SMALLINT:
        case TypeId::INTEGER:
        case TypeId::BIGINT:
        case TypeId::DECIMAL:
        case TypeId::VARCHAR:
          return true;
        default:
          break;
      }
      break;
    case TypeId::VARCHAR:
      return true;
      break;
    default:
      break;
  }
  return false;
}

bool Value::CheckInteger() const {
  switch (GetTypeId()) {
    case TypeId::TINYINT:
    case TypeId::SMALLINT:
    case TypeId::INTEGER:
    case TypeId::BIGINT:
      return true;
    default:
      break;
  }
  return false;
}

Column Value::GetColumn() const {
  switch (GetTypeId()) {
    case TypeId::VARCHAR:
    case TypeId::VECTOR: {
      return Column{"<val>", GetTypeId(), GetStorageSize()};
    }
    default:
      return Column{"<val>", GetTypeId()};
  }
}

std::vector<double> Value::GetVector() const {
  return reinterpret_cast<VectorType*>(Type::GetInstance(type_id_))->GetVector(*this);
}
