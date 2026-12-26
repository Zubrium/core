package storage

import "math"

func ValidRange(offset, length int64) bool {
	return offset >= 0 && length > 0 && offset <= math.MaxInt64-(length-1)
}
