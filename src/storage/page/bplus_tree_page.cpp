#include <storage/page/bplus_tree_page.hpp>

bool BPlusTreePage::IsLeafPage() const {
  return page_type_ == IndexPageType::LEAF_PAGE;
}

void BPlusTreePage::SetPageType(IndexPageType page_type) {
  page_type_ = page_type;
}

int BPlusTreePage::GetSize() const {
  return size_;
}
void BPlusTreePage::SetSize(int size) {
  size_ = size;
}
void BPlusTreePage::ChangeSizeBy(int amount) {
  size_ += amount;
}

int BPlusTreePage::GetMaxSize() const {
  return max_size_;
}
void BPlusTreePage::SetMaxSize(int size) {
  max_size_ = size;
}

/*
 * Helper method to get min page size
 * Generally, min page size == max page size / 2
 * But whether you will take ceil() or floor() depends on your implementation
 */
int BPlusTreePage::GetMinSize() const {
  // TODO
}
