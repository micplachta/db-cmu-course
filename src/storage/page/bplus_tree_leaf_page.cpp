#include <sstream>

#include <common/exception.hpp>
#include <common/rid.hpp>
#include <storage/page/bplus_tree_leaf_page.hpp>

/**
 * @brief Init method after creating a new leaf page
 *
 * After creating a new leaf page from buffer pool, must call initialize method to set default values,
 * including set page type, set current size to zero, set page id/parent id, set
 * next page id and set max size.
 *
 * @param max_size Max size of the leaf node
 */
template <typename KeyType, typename ValueType, typename KeyComparator, ssize_t NumTombs>
void BPlusTreeLeafPage<KeyType, ValueType, KeyComparator, NumTombs>::Init(int max_size) { UNIMPLEMENTED("TODO(P2): Add implementation."); }

/**
 * @brief Helper function for fetching tombstones of a page.
 * @return The last `NumTombs` keys with pending deletes in this page in order of recency (oldest at front).
 */
template <typename KeyType, typename ValueType, typename KeyComparator, ssize_t NumTombs>
std::vector<KeyType> BPlusTreeLeafPage<KeyType, ValueType, KeyComparator, NumTombs>::GetTombstones() const {
  UNIMPLEMENTED("TODO(P2): Add implementation.");
}

/**
 * Helper methods to set/get next page id
 */
template <typename KeyType, typename ValueType, typename KeyComparator, ssize_t NumTombs>
PageId_t BPlusTreeLeafPage<KeyType, ValueType, KeyComparator, NumTombs>::GetNextPageId() const { UNIMPLEMENTED("TODO(P2): Add implementation."); }

template <typename KeyType, typename ValueType, typename KeyComparator, ssize_t NumTombs>
void BPlusTreeLeafPage<KeyType, ValueType, KeyComparator, NumTombs>::SetNextPageId(PageId_t next_page_id) {
  UNIMPLEMENTED("TODO(P2): Add implementation.");
}

/*
 * Helper method to find and return the key associated with input "index" (a.k.a
 * array offset)
 */
template <typename KeyType, typename ValueType, typename KeyComparator, ssize_t NumTombs>
KeyType BPlusTreeLeafPage<KeyType, ValueType, KeyComparator, NumTombs>::KeyAt(int index) const { UNIMPLEMENTED("TODO(P2): Add implementation."); }

template class BPlusTreeLeafPage<GenericKey<4>, RID, GenericComparator<4>>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, 3>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, 2>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, 1>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, -1>;
template class BPlusTreeLeafPage<GenericKey<16>, RID, GenericComparator<16>>;
template class BPlusTreeLeafPage<GenericKey<32>, RID, GenericComparator<32>>;
template class BPlusTreeLeafPage<GenericKey<64>, RID, GenericComparator<64>>;
