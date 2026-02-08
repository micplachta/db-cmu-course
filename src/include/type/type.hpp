#ifndef _TYPE_HPP_
#define _TYPE_HPP_

#include <cstdint>
#include <string>

#include <type/type_id.hpp>

class Value;

enum class CmpBool { CmpFalse = 0, CmpTrue = 1, CmpNull = 2 };

class Type {
 public:
  explicit Type(TypeId type_id) : type_id_(type_id) {}
  virtual ~Type() = default;

  static uint64_t GetTypeSize(TypeId type_id);
  bool IsCoercableFrom(TypeId type_id) const;

  static std::string TypeIdToString(TypeId type_id);

  static Value GetMinValue(TypeId type_id);
  static Value GetMaxValue(TypeId type_id);

  inline static Type* GetInstance(TypeId type_id) { return k_types[type_id]; }
  inline TypeId GetTypeId() const { return type_id_; }

  virtual CmpBool CompareEquals(const Value &left, const Value &right) const;
  virtual CmpBool CompareNotEquals(const Value &left, const Value &right) const;
  virtual CmpBool CompareLessThan(const Value &left, const Value &right) const;
  virtual CmpBool CompareLessThanEquals(const Value &left, const Value &right) const;
  virtual CmpBool CompareGreaterThan(const Value &left, const Value &right) const;
  virtual CmpBool CompareGreaterThanEquals(const Value &left, const Value &right) const;

  virtual Value Add(const Value &left, const Value &right) const;
  virtual Value Subtract(const Value &left, const Value &right) const;
  virtual Value Multiply(const Value &left, const Value &right) const;
  virtual Value Divide(const Value &left, const Value &right) const;
  virtual Value Modulo(const Value &left, const Value &right) const;
  virtual Value Min(const Value &left, const Value &right) const;
  virtual Value Max(const Value &left, const Value &right) const;
  virtual Value Sqrt(const Value &val) const;
  virtual Value OperateNull(const Value &val, const Value &right) const;
  virtual bool IsZero(const Value &val) const;

  // Is the data inlined into this classes storage space
  virtual bool IsInlined(const Value &val) const;

  virtual std::string ToString(const Value &val) const;
  virtual void SerializeTo(const Value &val, char *storage) const;
  virtual Value DeserializeFrom(const char *storage) const;

  virtual Value Copy(const Value &val) const;
  virtual Value CastAs(const Value &val, TypeId type_id) const;

  virtual const char* GetData(const Value &val) const;

  virtual uint32_t GetStorageSize(const Value &val) const;

 protected:
  TypeId type_id_;
  static Type *k_types[10];
};

#endif
