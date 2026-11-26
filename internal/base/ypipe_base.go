package base

// YpipeBase abstracts Ypipe so that alternative implementations of it may be
// used (YpipeConflate).
type YpipeBase[T any] interface {
	Write(value *T, incomplete bool)
	Unwrite(value *T) bool
	Flush() bool
	CheckRead() bool
	Read(value *T) bool
	Probe(fn func(*T) bool) bool
}
