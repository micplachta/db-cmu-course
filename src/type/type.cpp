#include <string>

#include <common/exception.hpp>
#include <type/bigint_type.hpp>
#include <type/boolean_type.hpp>
#include <type/decimal_type.hpp>
#include <type/integer_type.hpp>
#include <type/smallint_type.hpp>
#include <type/timestamp_type.hpp>
#include <type/tinyint_type.hpp>
#include <type/type_id.hpp>
#include <type/value.hpp>
#include <type/varlen_type.hpp>
#include <type/vector_type.hpp>

Type* Type::k_types[] = {new Type(TypeId::INVALID),
                         new BooleanType(),
                         new TinyintType(),
                         new SmallintType(),
                         new IntegerType(TypeId::INTEGER),
                         new BigintType(),
                         new DecimalType(),
                         new VarlenType(TypeId::VARCHAR),
                         new TimestampType(),
                         new VectorType()};


uint64_t Type::GetTypeSize(const TypeId type_id) {
  switch (type_id) {
    case BOOLEAN:
    case TINYINT:
      return 1;
    case SMALLINT:
      return 2;
    case INTEGER:
      return 4;
    case BIGINT:
    case DECIMAL:
    case TIMESTAMP:
      return 8;
    case VARCHAR:
      return 0;
    default:
      break;
  }
  throw Exception(ExceptionType::UNKNOWN_TYPE, "Unknown type.");
}

bool Type::IsCoercableFrom(const TypeId type_id) const {
  switch (type_id_) {
    case INVALID:
      return false;
    case BOOLEAN:
      return true;
    case TINYINT:
    case SMALLINT:
    case INTEGER:
    case BIGINT:
    case DECIMAL:
      switch (type_id) {
        case TINYINT:
        case SMALLINT:
        case INTEGER:
        case BIGINT:
        case DECIMAL:
        case VARCHAR:
          return true;
        default:
          return false;
      }
      break;
    case TIMESTAMP:
      return (type_id == VARCHAR || type_id == TIMESTAMP);
    case VARCHAR:
      switch (type_id) {
        case BOOLEAN:
        case TINYINT:
        case SMALLINT:
        case INTEGER:
        case BIGINT:
        case DECIMAL:
        case TIMESTAMP:
        case VARCHAR:
          return true;
        default:
          return false;
      }
      break;
    default:
      return (type_id == type_id_);
  }
}

std::string Type::TypeIdToString(const TypeId type_id) {
  switch (type_id) {
    case INVALID:
      return "INVALID";
    case BOOLEAN:
      return "BOOLEAN";
    case TINYINT:
      return "TINYINT";
    case SMALLINT:
      return "SMALLINT";
    case INTEGER:
      return "INTEGER";
    case BIGINT:
      return "BIGINT";
    case DECIMAL:
      return "DECIMAL";
    case TIMESTAMP:
      return "TIMESTAMP";
    case VARCHAR:
      return "VARCHAR";
    case VECTOR:
      return "VECTOR";
    default:
      return "INVALID";
  }
}

Value Type::GetMinValue(TypeId type_id) {
  switch (type_id) {
    case BOOLEAN:
      return {type_id, 0};
    case TINYINT:
      return {type_id, TYPE_INT8_MIN};
    case SMALLINT:
      return {type_id, TYPE_INT16_MIN};
    case INTEGER:
      return {type_id, TYPE_INT32_MIN};
    case BIGINT:
      return {type_id, TYPE_INT64_MIN};
    case DECIMAL:
      return {type_id, TYPE_DECIMAL_MIN};
    case TIMESTAMP:
      return {type_id, 0};
    case VARCHAR:
      return {type_id, ""};
    default:
      break;
  }
  throw Exception(ExceptionType::MISMATCH_TYPE, "Cannot get minimal value.");
}

Value Type::GetMaxValue(TypeId type_id) {
  switch (type_id) {
    case BOOLEAN:
      return {type_id, 1};
    case TINYINT:
      return {type_id, TYPE_INT8_MAX};
    case SMALLINT:
      return {type_id, TYPE_INT16_MAX};
    case INTEGER:
      return {type_id, TYPE_INT32_MAX};
    case BIGINT:
      return {type_id, TYPE_INT64_MAX};
    case DECIMAL:
      return {type_id, TYPE_DECIMAL_MAX};
    case TIMESTAMP:
      return {type_id, TYPE_TIMESTAMP_MAX};
    case VARCHAR:
      return {type_id, nullptr, 0, false};
    default:
      break;
  }
  throw Exception(ExceptionType::MISMATCH_TYPE, "Cannot get max value.");
}

CmpBool Type::CompareEquals(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("CompareEquals not implemented");
}

CmpBool Type::CompareNotEquals(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("CompareNotEquals not implemented");
}

CmpBool Type::CompareLessThan(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("CompareLessThan not implemented");
}
CmpBool Type::CompareLessThanEquals(const Value &left __attribute__((unused)),
                                 const Value &right __attribute__((unused))) const {
  throw NotImplementedException("CompareLessThanEqual not implemented");
}
CmpBool Type::CompareGreaterThan(const Value &left __attribute__((unused)),
                              const Value &right __attribute__((unused))) const {
  throw NotImplementedException("CompareGreaterThan not implemented");
}
CmpBool Type::CompareGreaterThanEquals(const Value &left __attribute__((unused)),
                                    const Value &right __attribute__((unused))) const {
  throw NotImplementedException("CompareGreaterThanEqual not implemented");
}

Value Type::Add(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Add not implemented");
}

Value Type::Subtract(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Subtract not implemented");
}

Value Type::Multiply(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Multiply not implemented");
}

Value Type::Divide(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Divide not implemented");
}

Value Type::Modulo(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Modulo not implemented");
}

Value Type::Min(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Min not implemented");
}

Value Type::Max(const Value &left __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("Max not implemented");
}

Value Type::Sqrt(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("Sqrt not implemented");
}

Value Type::OperateNull(const Value &val __attribute__((unused)), const Value &right __attribute__((unused))) const {
  throw NotImplementedException("OperateNull not implemented");
}

bool Type::IsZero(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("isZero not implemented");
}

bool Type::IsInlined(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("IsLined not implemented");
}

std::string Type::ToString(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("ToString not implemented");
}

void Type::SerializeTo(const Value &val __attribute__((unused)), char *storage __attribute__((unused))) const {
  throw NotImplementedException("SerializeTo not implemented");
}

Value Type::DeserializeFrom(const char *storage __attribute__((unused))) const {
  throw NotImplementedException("DeserializeFrom not implemented");
}

Value Type::Copy(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("Copy not implemented");
}

Value Type::CastAs(const Value &val __attribute__((unused)), const TypeId type_id __attribute__((unused))) const {
  throw NotImplementedException("CastAs not implemented");
}


const char* Type::GetData(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("GetData from value not implemented");
}

uint32_t Type::GetStorageSize(const Value &val __attribute__((unused))) const {
  throw NotImplementedException("GetStorageSize not implemented");
}
