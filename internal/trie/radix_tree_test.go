package trie

import (
	"sort"
	"testing"
)

// radixTreeTestAssertTrue fails the test unless condition is true.
func radixTreeTestAssertTrue(t *testing.T, condition bool) {
	t.Helper()
	if !condition {
		t.Fatal("Expected TRUE Was FALSE")
	}
}

// radixTreeTestAssertFalse fails the test if condition is true.
func radixTreeTestAssertFalse(t *testing.T, condition bool) {
	t.Helper()
	if condition {
		t.Fatal("Expected FALSE Was TRUE")
	}
}

func treeAdd(tree *RadixTree, key string) bool {
	return tree.Add([]byte(key))
}

func treeRm(tree *RadixTree, key string) bool {
	return tree.Rm([]byte(key))
}

func treeCheck(tree *RadixTree, key string) bool {
	return tree.Check([]byte(key))
}

func TestRadixTreeEmpty(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	radixTreeTestAssertTrue(t, tree.Size() == 0)

	tree.Delete()
}

func TestRadixTreeAddSingleEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	radixTreeTestAssertTrue(t, treeAdd(&tree, "foo"))

	tree.Delete()
}

func TestRadixTreeAddSameEntryTwice(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	radixTreeTestAssertTrue(t, treeAdd(&tree, "test"))
	radixTreeTestAssertFalse(t, treeAdd(&tree, "test"))

	tree.Delete()
}

func TestRadixTreeRmWhenEmpty(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	radixTreeTestAssertFalse(t, treeRm(&tree, "test"))

	tree.Delete()
}

func TestRadixTreeRmSingleEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "temporary")
	radixTreeTestAssertTrue(t, treeRm(&tree, "temporary"))

	tree.Delete()
}

func TestRadixTreeRmUniqueEntryTwice(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "test")
	radixTreeTestAssertTrue(t, treeRm(&tree, "test"))
	radixTreeTestAssertFalse(t, treeRm(&tree, "test"))

	tree.Delete()
}

func TestRadixTreeRmDuplicateEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "test")
	treeAdd(&tree, "test")
	radixTreeTestAssertFalse(t, treeRm(&tree, "test"))
	radixTreeTestAssertTrue(t, treeRm(&tree, "test"))

	tree.Delete()
}

func TestRadixTreeRmCommonPrefix(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "checkpoint")
	treeAdd(&tree, "checklist")
	radixTreeTestAssertFalse(t, treeRm(&tree, "check"))

	tree.Delete()
}

func TestRadixTreeRmCommonPrefixEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "checkpoint")
	treeAdd(&tree, "checklist")
	treeAdd(&tree, "check")
	radixTreeTestAssertTrue(t, treeRm(&tree, "check"))

	tree.Delete()
}

func TestRadixTreeRmNullEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "")
	radixTreeTestAssertTrue(t, treeRm(&tree, ""))

	tree.Delete()
}

func TestRadixTreeCheckEmpty(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	radixTreeTestAssertFalse(t, treeCheck(&tree, "foo"))

	tree.Delete()
}

func TestRadixTreeCheckAddedEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "entry")
	radixTreeTestAssertTrue(t, treeCheck(&tree, "entry"))

	tree.Delete()
}

func TestRadixTreeCheckCommonPrefix(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "introduce")
	treeAdd(&tree, "introspect")
	radixTreeTestAssertFalse(t, treeCheck(&tree, "intro"))

	tree.Delete()
}

func TestRadixTreeCheckPrefix(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "toasted")
	radixTreeTestAssertFalse(t, treeCheck(&tree, "toast"))
	radixTreeTestAssertFalse(t, treeCheck(&tree, "toaste"))
	radixTreeTestAssertFalse(t, treeCheck(&tree, "toaster"))

	tree.Delete()
}

func TestRadixTreeCheckNonexistentEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "red")
	radixTreeTestAssertFalse(t, treeCheck(&tree, "blue"))

	tree.Delete()
}

func TestRadixTreeCheckQueryLongerThanEntry(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "foo")
	radixTreeTestAssertTrue(t, treeCheck(&tree, "foobar"))

	tree.Delete()
}

func TestRadixTreeCheckNullEntryAdded(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	treeAdd(&tree, "")
	radixTreeTestAssertTrue(t, treeCheck(&tree, "all queries return true"))

	tree.Delete()
}

func TestRadixTreeSize(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	// Adapted from the example on wikipedia.
	var keys []string
	keys = append(keys, "tester")
	keys = append(keys, "water")
	keys = append(keys, "slow")
	keys = append(keys, "slower")
	keys = append(keys, "test")
	keys = append(keys, "team")
	keys = append(keys, "toast")

	for i := 0; i < len(keys); i++ {
		radixTreeTestAssertTrue(t, treeAdd(&tree, keys[i]))
	}
	radixTreeTestAssertTrue(t, tree.Size() == len(keys))
	for i := 0; i < len(keys); i++ {
		radixTreeTestAssertFalse(t, treeAdd(&tree, keys[i]))
	}
	radixTreeTestAssertTrue(t, tree.Size() == 2*len(keys))
	for i := 0; i < len(keys); i++ {
		radixTreeTestAssertFalse(t, treeRm(&tree, keys[i]))
	}
	radixTreeTestAssertTrue(t, tree.Size() == len(keys))
	for i := 0; i < len(keys); i++ {
		radixTreeTestAssertTrue(t, treeRm(&tree, keys[i]))
	}
	radixTreeTestAssertTrue(t, tree.Size() == 0)

	tree.Delete()
}

func returnKey(data []byte, arg any) {
	vec := arg.(*[]string)
	var key []byte
	for i := 0; i < len(data); i++ {
		key = append(key, data[i])
	}
	*vec = append(*vec, string(key))
}

func TestRadixTreeApply(t *testing.T) {
	var tree RadixTree
	tree.CtorRadixTree()

	keys := map[string]bool{}
	keys["tester"] = true
	keys["water"] = true
	keys["slow"] = true
	keys["slower"] = true
	keys["test"] = true
	keys["team"] = true
	keys["toast"] = true

	//  A Go map is not iterated in key order: sort the keys so that they
	//  are added in a deterministic order.
	var sortedKeys []string
	for key := range keys {
		sortedKeys = append(sortedKeys, key)
	}
	sort.Strings(sortedKeys)
	for _, it := range sortedKeys {
		treeAdd(&tree, it)
	}

	vec := new([]string)
	tree.Apply(returnKey, vec)
	for i := 0; i < len(*vec); i++ {
		radixTreeTestAssertTrue(t, keys[(*vec)[i]])
	}

	tree.Delete()
}
