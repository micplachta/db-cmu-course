#include <iostream>
#include <sstream>

#include <common/exception.hpp>
#include <storage/page/bplus_tree_internal_page.hpp>

/**
 * @brief Init method after creating a new internal page.
 *
 * Writes the necessary header information to a newly created page,
 * including set page type, set current size, set page id, set parent id and set max page size,
 * must be called after the creation of a new page to make a valid BPlusTreeInternalPage.
 *
 * @param max_size Maximal size of the page
 */
template <typename KeyType, typename ValueType, typename KeyComparator>
void BPlusTreeInternalPage<KeyType, ValueType, KeyComparator>::Init(int max_size) { UNIMPLEMENTED("TODO(P2): Add implementation."); }

/**
 * @brief Helper method to get/set the key associated with input "index"(a.k.a
 * array offset).
 *
 * @param index The index of the key to get. Index must be non-zero.
 * @return Key at index
 */
template <typename KeyType, typename ValueType, typename KeyComparator>
KeyType BPlusTreeInternalPage<KeyType, ValueType, KeyComparator>::KeyAt(int index) const {
  UNIMPLEMENTED("TODO(P2): Add implementation.");
}

/**
 * @brief Set key at the specified index.
 *
 * @param index The index of the key to set. Index must be non-zero.
 * @param key The new value for key
 */
template <typename KeyType, typename ValueType, typename KeyComparator>
void BPlusTreeInternalPage<KeyType, ValueType, KeyComparator>::SetKeyAt(int index, const KeyType &key) {
  UNIMPLEMENTED("TODO(P2): Add implementation.");
}

/**
 * @brief Helper method to get the value associated with input "index"(a.k.a array
 * offset)
 *
 * @param index The index of the value to get.
 * @return Value at index
 */
template <typename KeyType, typename ValueType, typename KeyComparator>
ValueType BPlusTreeInternalPage<KeyType, ValueType, KeyComparator>::ValueAt(int index) const {
  UNIMPLEMENTED("TODO(P2): Add implementation.");
}

template class BPlusTreeInternalPage<GenericKey<4>, PageId_t, GenericComparator<4>>;
template class BPlusTreeInternalPage<GenericKey<8>, PageId_t, GenericComparator<8>>;
template class BPlusTreeInternalPage<GenericKey<16>, PageId_t, GenericComparator<16>>;
template class BPlusTreeInternalPage<GenericKey<32>, PageId_t, GenericComparator<32>>;
template class BPlusTreeInternalPage<GenericKey<64>, PageId_t, GenericComparator<64>>;
