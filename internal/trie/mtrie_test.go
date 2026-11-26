package trie

import "testing"

func mtrieGetlen(data []byte) int {
	return len(data)
}

func TestMtrieCreate(t *testing.T) {
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
}

func mtrieCount(pipe *int, count any) {
	*(count.(*int))++
}

func TestMtrieCheckEmptyMatchNonemptyData(t *testing.T) {
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testName := []byte("foo")

	count := 0
	mtrie.Match(testName[:mtrieGetlen(testName)], mtrieCount, &count)
	testAssertEqualInt(t, 0, count)
}

func TestMtrieCheckEmptyMatchEmptyData(t *testing.T) {
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()

	count := 0
	mtrie.Match(nil, mtrieCount, &count)
	testAssertEqualInt(t, 0, count)
}

func TestMtrieAddSingleEntryMatchExact(t *testing.T) {
	var pipe int

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testName := []byte("foo")

	res := mtrie.Add(testName[:mtrieGetlen(testName)], &pipe)
	testAssertTrue(t, res)

	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	count := 0
	mtrie.Match(testName[:mtrieGetlen(testName)], mtrieCount, &count)
	testAssertEqualInt(t, 1, count)
}

func TestMtrieAddSingleEntryTwiceMatchExact(t *testing.T) {
	var pipe int

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testName := []byte("foo")

	res := mtrie.Add(testName[:mtrieGetlen(testName)], &pipe)
	testAssertTrue(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	res = mtrie.Add(testName[:mtrieGetlen(testName)], &pipe)
	testAssertFalse(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	count := 0
	mtrie.Match(testName[:mtrieGetlen(testName)], mtrieCount, &count)
	testAssertEqualInt(t, 1, count)
}

func TestMtrieAddTwoEntriesWithSameNameMatchExact(t *testing.T) {
	var pipe1, pipe2 int

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testName := []byte("foo")

	res := mtrie.Add(testName[:mtrieGetlen(testName)], &pipe1)
	testAssertTrue(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	res = mtrie.Add(testName[:mtrieGetlen(testName)], &pipe2)
	testAssertFalse(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	count := 0
	mtrie.Match(testName[:mtrieGetlen(testName)], mtrieCount, &count)
	testAssertEqualInt(t, 2, count)
}

func TestMtrieAddTwoEntriesMatchPrefixAndExact(t *testing.T) {
	var pipe1, pipe2 int

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testNamePrefix := []byte("foo")
	testNameFull := []byte("foobar")

	res := mtrie.Add(testNamePrefix[:mtrieGetlen(testNamePrefix)], &pipe1)
	testAssertTrue(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	res = mtrie.Add(testNameFull[:mtrieGetlen(testNameFull)], &pipe2)
	testAssertTrue(t, res)
	testAssertEqualInt(t, 2, int(mtrie.NumPrefixes()))

	count := 0
	mtrie.Match(testNameFull[:mtrieGetlen(testNameFull)], mtrieCount, &count)
	testAssertEqualInt(t, 2, count)
}

func TestMtrieAddRmSingleEntryMatchExact(t *testing.T) {
	var pipe int
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testName := []byte("foo")

	mtrie.Add(testName[:mtrieGetlen(testName)], &pipe)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))
	res := mtrie.Rm(testName[:mtrieGetlen(testName)], &pipe)
	testAssertEqual(t, GenericMtrieLastValueRemoved, res)
	testAssertEqualInt(t, 0, int(mtrie.NumPrefixes()))

	count := 0
	mtrie.Match(testName[:mtrieGetlen(testName)], mtrieCount, &count)
	testAssertEqualInt(t, 0, count)
}

func TestMtrieRmNonexistent0SizeEmpty(t *testing.T) {
	var pipe int
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()

	res := mtrie.Rm(nil, &pipe)
	testAssertEqual(t, GenericMtrieNotFound, res)
	testAssertEqualInt(t, 0, int(mtrie.NumPrefixes()))
}

func TestMtrieRmNonexistentEmpty(t *testing.T) {
	var pipe int
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	testName := []byte("foo")

	res := mtrie.Rm(testName[:mtrieGetlen(testName)], &pipe)
	testAssertEqual(t, GenericMtrieNotFound, res)
	testAssertEqualInt(t, 0, int(mtrie.NumPrefixes()))

	count := 0
	mtrie.Match(testName[:mtrieGetlen(testName)], mtrieCount, &count)
	testAssertEqualInt(t, 0, count)
}

func mtrieTestAddAndRmOther(t *testing.T, addName string, rmName string) {
	var addpipe, rmpipe int
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	addNameData := []byte(addName)
	rmNameData := []byte(rmName)

	mtrie.Add(addNameData[:mtrieGetlen(addNameData)], &addpipe)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	res := mtrie.Rm(rmNameData[:mtrieGetlen(rmNameData)], &rmpipe)
	testAssertEqual(t, GenericMtrieNotFound, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))

	{
		count := 0
		mtrie.Match(addNameData[:mtrieGetlen(addNameData)], mtrieCount, &count)
		testAssertEqualInt(t, 1, count)
	}

	if mtrieStrncmp(addName, rmName, min(len(addName), len(rmName)+1)) != 0 {
		count := 0
		mtrie.Match(rmNameData[:mtrieGetlen(rmNameData)], mtrieCount, &count)
		testAssertEqualInt(t, 0, count)
	}
}

func TestMtrieRmNonexistentNonemptySamename(t *testing.T) {
	// TODO this triggers an assertion
	mtrieTestAddAndRmOther(t, "foo", "foo")
}

func TestMtrieRmNonexistentNonemptyDifferentname(t *testing.T) {
	mtrieTestAddAndRmOther(t, "foo", "bar")
}

func TestMtrieRmNonexistentNonemptyPrefix(t *testing.T) {
	// TODO here, a test assertion fails
	mtrieTestAddAndRmOther(t, "foobar", "foo")
}

func TestMtrieRmNonexistentNonemptyPrefixed(t *testing.T) {
	mtrieTestAddAndRmOther(t, "foo", "foobar")
}

func mtrieAddIndexedExpectUnique(t *testing.T, mtrie *GenericMtrie[int], pipes []int, names []string, i int) {
	nameData := []byte(names[i])

	res := mtrie.Add(nameData[:mtrieGetlen(nameData)], &pipes[i])
	//  Compare the enum with the bool as integers.
	resInt := 0
	if res {
		resInt = 1
	}
	testAssertEqual(t, int(GenericMtrieLastValueRemoved), resInt) // FIXME asserting equality between enum and bool? I think first arg for the assertion should be "true"
}

func TestMtrieRmNonexistentBetween(t *testing.T) {
	var pipes [3]int
	names := [...]string{"foo1", "foo2", "foo3"}

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	mtrieAddIndexedExpectUnique(t, &mtrie, pipes[:], names[:], 0)
	mtrieAddIndexedExpectUnique(t, &mtrie, pipes[:], names[:], 2)
	testAssertEqualInt(t, 2, int(mtrie.NumPrefixes()))

	nameData := []byte(names[1])

	res := mtrie.Rm(nameData[:mtrieGetlen(nameData)], &pipes[1])
	testAssertEqual(t, GenericMtrieNotFound, res)
	testAssertEqualInt(t, 2, int(mtrie.NumPrefixes()))
}

// mtrieAddEntries adds one entry per name, each expected to be unique.
func mtrieAddEntries(t *testing.T, mtrie *GenericMtrie[int], pipes []int, names []string) {
	for i := 0; i < len(names); i++ {
		mtrieAddIndexedExpectUnique(t, mtrie, pipes, names, i)
	}
	testAssertEqualInt(t, len(names), int(mtrie.NumPrefixes()))
}

func TestMtrieAddMultiple(t *testing.T) {
	var pipes [3]int
	names := [...]string{"foo1", "foo2", "foo3"}

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	mtrieAddEntries(t, &mtrie, pipes[:], names[:])

	for i := 0; i < len(names); i++ {
		nameData := []byte(names[i])
		count := 0
		mtrie.Match(nameData[:mtrieGetlen(nameData)], mtrieCount, &count)
		testAssertEqualInt(t, 1, count)
	}
}

func TestMtrieAddMultipleReverse(t *testing.T) {
	var pipes [3]int
	names := [...]string{"foo1", "foo2", "foo3"}

	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	for i := 2; i >= 0; i-- {
		mtrieAddIndexedExpectUnique(t, &mtrie, pipes[:], names[:], i)
	}
	testAssertEqualInt(t, 3, int(mtrie.NumPrefixes()))

	for i := 0; i < 3; i++ {
		nameData := []byte(names[i])
		count := 0
		mtrie.Match(nameData[:mtrieGetlen(nameData)], mtrieCount, &count)
		testAssertEqualInt(t, 1, count)
	}
}

// mtrieAddAndRmEntries adds one entry per name, then removes them in the
// same order.
func mtrieAddAndRmEntries(t *testing.T, names []string) {
	pipes := make([]int, len(names))
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	mtrieAddEntries(t, &mtrie, pipes, names)

	for i := 0; i < len(names); i++ {
		nameData := []byte(names[i])

		res := mtrie.Rm(nameData[:mtrieGetlen(nameData)], &pipes[i])
		testAssertEqual(t, GenericMtrieLastValueRemoved, res)
	}
	testAssertEqualInt(t, 0, int(mtrie.NumPrefixes()))
}

func TestMtrieRmMultipleInOrder(t *testing.T) {
	names := [...]string{"foo1", "foo2", "foo3"}
	mtrieAddAndRmEntries(t, names[:])
}

func TestMtrieRmMultipleReverseOrder(t *testing.T) {
	names := [...]string{"foo3", "foo2", "foo1"}
	mtrieAddAndRmEntries(t, names[:])
}

// mtrieCheckName returns a callback that checks that the removed prefix is
// the name passed as its argument.
func mtrieCheckName(t *testing.T) func(data []byte, name any) {
	return func(data []byte, name any) {
		testAssertEqualUint(t, uint(len(name.(string))), uint(len(data)))
		testAssertEqualStringLen(t, name.(string), data, len(data))
	}
}

// mtrieAddEntriesRmPipesUnique adds one entry per name, then removes each
// pipe with RmValue, checking the prefix passed to the callback.
func mtrieAddEntriesRmPipesUnique(t *testing.T, names []string) {
	pipes := make([]int, len(names))
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	mtrieAddEntries(t, &mtrie, pipes, names)

	for i := 0; i < len(names); i++ {
		mtrie.RmValue(&pipes[i], mtrieCheckName(t), names[i], false)
	}
}

func TestMtrieRmWithCallbackMultipleInOrder(t *testing.T) {
	names := [...]string{"foo1", "foo2", "foo3"}

	mtrieAddEntriesRmPipesUnique(t, names[:])
}

func TestMtrieRmWithCallbackMultipleReverseOrder(t *testing.T) {
	names := [...]string{"foo3", "foo2", "foo1"}

	mtrieAddEntriesRmPipesUnique(t, names[:])
}

// mtrieCheckCount returns a callback that decrements the *int argument and
// checks that it does not go below 0.
func mtrieCheckCount(t *testing.T) func(data []byte, count any) {
	return func(data []byte, count any) {
		*(count.(*int))--
		testAssertGreaterOrEqual(t, 0, *(count.(*int)))
	}
}

func mtrieAddDuplicateEntry(t *testing.T, mtrie *GenericMtrie[int], pipes *[2]int) {
	name := "foo"

	nameData := []byte(name)

	res := mtrie.Add(nameData[:mtrieGetlen(nameData)], &pipes[0])
	testAssertTrue(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))
	res = mtrie.Add(nameData[:mtrieGetlen(nameData)], &pipes[1])
	testAssertFalse(t, res)
	testAssertEqualInt(t, 1, int(mtrie.NumPrefixes()))
}

func TestMtrieRmWithCallbackDuplicate(t *testing.T) {
	var pipes [2]int
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	mtrieAddDuplicateEntry(t, &mtrie, &pipes)

	count := 1
	mtrie.RmValue(&pipes[0], mtrieCheckCount(t), &count, false)
	count = 1
	mtrie.RmValue(&pipes[1], mtrieCheckCount(t), &count, false)
}

func TestMtrieRmWithCallbackDuplicateUniqOnly(t *testing.T) {
	var pipes [2]int
	var mtrie GenericMtrie[int]
	mtrie.CtorGenericMtrie()
	defer mtrie.Delete()
	mtrieAddDuplicateEntry(t, &mtrie, &pipes)

	count := 0
	mtrie.RmValue(&pipes[0], mtrieCheckCount(t), &count, true)
	count = 1
	mtrie.RmValue(&pipes[1], mtrieCheckCount(t), &count, true)
}

// mtrieStrncmp compares at most n bytes of s1 and s2, stopping at a NUL
// byte; past its end a string reads as NUL.
func mtrieStrncmp(s1 string, s2 string, n int) int {
	for i := 0; i < n; i++ {
		var c1, c2 byte
		if i < len(s1) {
			c1 = s1[i]
		}
		if i < len(s2) {
			c2 = s2[i]
		}
		if c1 != c2 {
			return int(c1) - int(c2)
		}
		if c1 == 0 {
			return 0
		}
	}
	return 0
}

//  The assertions used by this test. A failed assertion ends the test.

// testAssertTrue fails the test unless condition is true.
func testAssertTrue(t *testing.T, condition bool) {
	t.Helper()
	if !condition {
		t.Fatalf("Expected TRUE Was FALSE")
	}
}

// testAssertFalse fails the test if condition is true.
func testAssertFalse(t *testing.T, condition bool) {
	t.Helper()
	if condition {
		t.Fatalf("Expected FALSE Was TRUE")
	}
}

// testAssertEqual fails the test unless expected equals actual.
func testAssertEqual[V comparable](t *testing.T, expected V, actual V) {
	t.Helper()
	if expected != actual {
		t.Fatalf("Expected %v Was %v", expected, actual)
	}
}

// testAssertEqualInt fails the test unless the ints are equal.
func testAssertEqualInt(t *testing.T, expected int, actual int) {
	t.Helper()
	if expected != actual {
		t.Fatalf("Expected %d Was %d", expected, actual)
	}
}

// testAssertEqualUint fails the test unless the uints are equal.
func testAssertEqualUint(t *testing.T, expected uint, actual uint) {
	t.Helper()
	if expected != actual {
		t.Fatalf("Expected %d Was %d", expected, actual)
	}
}

// testAssertEqualStringLen fails the test unless the first len_ bytes of
// expected and actual are equal.
func testAssertEqualStringLen(t *testing.T, expected string, actual []byte, len_ int) {
	t.Helper()
	if mtrieStrncmp(expected, string(actual), len_) != 0 {
		t.Fatalf("Expected '%s' Was '%s'", expected, actual)
	}
}

// testAssertGreaterOrEqual fails the test if actual is less than threshold.
func testAssertGreaterOrEqual(t *testing.T, threshold int, actual int) {
	t.Helper()
	if actual < threshold {
		t.Fatalf("Expected %d to be greater than or equal to %d", actual, threshold)
	}
}
