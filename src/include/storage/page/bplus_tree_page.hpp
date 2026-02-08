#ifndef _BPLUS_TREE_PAGE_HPP_
#define _BPLUS_TREE_PAGE_HPP_

#include <cassert>
#include <climits>
#include <cstdlib>
#include <string>

#include <buffer/buffer_pool_manager.hpp>
#include <storage/index/generic_key.hpp>

enum class IndexPageType {
  INVALID_INDEX_PAGE = 0,
  LEAF_PAGE,
  INTERNAL_PAGE
};

class BPlusTreePage {
 public:
  BPlusTreePage() = delete;
  BPlusTreePage(const BPlusTreePage &other) = delete;
  ~BPlusTreePage() = delete;

  bool IsLeafPage() const;
  void SetPageType(IndexPageType page_type);

  int GetSize() const;
  void SetSize(int size);
  void ChangeSizeBy(int amount);

  int GetMaxSize() const;
  void SetMaxSize(int max_size);
  int GetMinSize() const;
 private:
  IndexPageType page_type_;
  int size_;
  int max_size_;
};

#endif
