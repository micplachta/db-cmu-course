#ifndef _BPLUS_TREE_LEAF_PAGE_HPP_
#define _BPLUS_TREE_LEAF_PAGE_HPP_

#include <string>
#include <utility>
#include <vector>

#include <storage/page/b_plus_tree_page.hpp>


#define LEAF_PAGE_HEADER_SIZE 16
#define LEAF_PAGE_DEFAULT_TOMB_CNT 0
#define LEAF_PAGE_TOMB_CNT ((NumTombs < 0) ? LEAF_PAGE_DEFAULT_TOMB_CNT : NumTombs)
#define LEAF_PAGE_SLOT_CNT                                                                           \
  ((DB_PAGE_SIZE - LEAF_PAGE_HEADER_SIZE - sizeof(size_t) - (LEAF_PAGE_TOMB_CNT * sizeof(size_t))) / \
   (sizeof(KeyType) + sizeof(ValueType)))  // NOLINT

template <typename KeyType, typename ValueType, typename KeyComparator, ssize_t NumTombs = 0>
class BPlusTreeLeafPage : public BPlusTreePage {
 public:
  BPlusTreeLeafPage() = delete;
  BPlusTreeLeafPage(const BPlusTreeLeafPage &other) = delete;

  void Init(int max_size = LEAF_PAGE_SLOT_CNT);
  std::vector<KeyType> GetTombstones() const;

  PageId_t GetNextPageId() const;
  void SetNextPageId(PageId_t next_page_id);
  KeyType KeyAt(int index) const;

  std::string ToString() const  {
    std::string kstr = "(";
    bool first = true;

    auto tombs = GetTombstones();
    for (size_t i = 0; i < tombs.size(); i++) {
      kstr.append(std::to_string(tombs[i].ToString()));
      if ((i + 1) < tombs.size()) {
        kstr.append(",");
      }
    }

    kstr.append("|");

    for (int i = 0; i < GetSize(); i++) {
      KeyType key = KeyAt(i);
      if (first) {
        first = false;
      } else {
        kstr.append(",");
      }

      kstr.append(std::to_string(key.ToString()));
    }
    kstr.append(")");

    return kstr;
  }

 private:
  PageId_t next_page_id_;
  size_t num_tombstones_;
  size_t tombstones_[LEAF_PAGE_TOMB_CNT];
  KeyType key_array_[LEAF_PAGE_SLOT_CNT];
  ValueType rid_array_[LEAF_PAGE_SLOT_CNT];
};

#endif