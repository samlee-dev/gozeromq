package base

//  Helper functions to convert different integer types to/from network
//  byte order.

func PutUint8(buffer []byte, value uint8) {
	buffer[0] = value
}

func GetUint8(buffer []byte) uint8 {
	return buffer[0]
}

func PutUint16(buffer []byte, value uint16) {
	buffer[0] = byte((value >> 8) & 0xff)
	buffer[1] = byte(value & 0xff)
}

func GetUint16(buffer []byte) uint16 {
	return (uint16(buffer[0]) << 8) |
		uint16(buffer[1])
}

func PutUint32(buffer []byte, value uint32) {
	buffer[0] = byte((value >> 24) & 0xff)
	buffer[1] = byte((value >> 16) & 0xff)
	buffer[2] = byte((value >> 8) & 0xff)
	buffer[3] = byte(value & 0xff)
}

func GetUint32(buffer []byte) uint32 {
	return (uint32(buffer[0]) << 24) |
		(uint32(buffer[1]) << 16) |
		(uint32(buffer[2]) << 8) |
		uint32(buffer[3])
}

func PutUint64(buffer []byte, value uint64) {
	buffer[0] = byte((value >> 56) & 0xff)
	buffer[1] = byte((value >> 48) & 0xff)
	buffer[2] = byte((value >> 40) & 0xff)
	buffer[3] = byte((value >> 32) & 0xff)
	buffer[4] = byte((value >> 24) & 0xff)
	buffer[5] = byte((value >> 16) & 0xff)
	buffer[6] = byte((value >> 8) & 0xff)
	buffer[7] = byte(value & 0xff)
}

func GetUint64(buffer []byte) uint64 {
	return (uint64(buffer[0]) << 56) |
		(uint64(buffer[1]) << 48) |
		(uint64(buffer[2]) << 40) |
		(uint64(buffer[3]) << 32) |
		(uint64(buffer[4]) << 24) |
		(uint64(buffer[5]) << 16) |
		(uint64(buffer[6]) << 8) |
		uint64(buffer[7])
}
