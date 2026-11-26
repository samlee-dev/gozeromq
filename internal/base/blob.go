package base

// Blob holds dynamically allocated opaque binary data. A blob used as a map
// key is written string(blob.Data()).
type Blob struct {
	data []byte
}

// NewBlobSize creates a blob of a given size, with uninitialized content.
func NewBlobSize(size int) Blob {
	return Blob{data: make([]byte, size)}
}

// NewBlob creates a blob of a given size, an initializes content by copying
// from another buffer.
func NewBlob(data []byte) Blob {
	return Blob{data: append([]byte{}, data...)}
}

// NewBlobReference creates a blob for temporary use that only references a
// pre-allocated block of data.
func NewBlobReference(data []byte) Blob {
	return Blob{data: data}
}

// Size returns the size of the blob.
func (b *Blob) Size() int {
	return len(b.data)
}

// Data returns a pointer to the data of the blob.
func (b *Blob) Data() []byte {
	return b.data
}

// SetDeepCopy sets a blob to a deep copy of another blob.
func (b *Blob) SetDeepCopy(other *Blob) {
	b.data = append([]byte{}, other.data...)
}

// Set sets a blob to a copy of a given buffer.
func (b *Blob) Set(data []byte) {
	b.data = append([]byte{}, data...)
}

// Clear empties a blob.
func (b *Blob) Clear() {
	b.data = nil
}
