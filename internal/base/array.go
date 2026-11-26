package base

// ArrayItem is embedded in objects stored in an Array: it holds the index of
// the object in the array. To store the same object in multiple arrays, the
// object embeds one ArrayItem per array and each array is given the accessor
// of its own item.
type ArrayItem struct {
	arrayIndex int
}

func (ai *ArrayItem) CtorArrayItem() {
	ai.arrayIndex = -1
}

func (ai *ArrayItem) SetArrayIndex(index int) {
	ai.arrayIndex = index
}

func (ai *ArrayItem) ArrayIndex() int {
	return ai.arrayIndex
}

// Array is a fast array implementation with O(1) access,
// insertion and removal. The array stores pointers rather than objects.
type Array[T any] struct {
	items []*T
	item  func(*T) *ArrayItem
}

// CtorArray takes the accessor of the ArrayItem the array uses in T.
func (a *Array[T]) CtorArray(item func(*T) *ArrayItem) {
	a.item = item
}

func (a *Array[T]) Size() int {
	return len(a.items)
}

func (a *Array[T]) Empty() bool {
	return len(a.items) == 0
}

// At returns the item at index.
func (a *Array[T]) At(index int) *T {
	return a.items[index]
}

func (a *Array[T]) PushBack(item *T) {
	if item != nil {
		a.item(item).SetArrayIndex(len(a.items))
	}
	a.items = append(a.items, item)
}

func (a *Array[T]) Erase(item *T) {
	a.EraseIndex(a.item(item).ArrayIndex())
}

func (a *Array[T]) EraseIndex(index int) {
	if len(a.items) == 0 {
		return
	}
	a.item(a.items[len(a.items)-1]).SetArrayIndex(index)

	a.items[index] = a.items[len(a.items)-1]
	a.items[len(a.items)-1] = nil
	a.items = a.items[:len(a.items)-1]
}

func (a *Array[T]) Swap(index1 int, index2 int) {
	if a.items[index1] != nil {
		a.item(a.items[index1]).SetArrayIndex(index2)
	}
	if a.items[index2] != nil {
		a.item(a.items[index2]).SetArrayIndex(index1)
	}
	a.items[index1], a.items[index2] = a.items[index2], a.items[index1]
}

func (a *Array[T]) Clear() {
	a.items = nil
}

func (a *Array[T]) Index(item *T) int {
	return a.item(item).ArrayIndex()
}
