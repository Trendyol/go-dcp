package helpers

import (
	"bytes"
	"reflect"
	"time"
)

var (
	prefixBytes    = []byte(Prefix)
	txnPrefixBytes = []byte(TxnPrefix)
)

func HasMetadataPrefix(key []byte) bool {
	return bytes.HasPrefix(key, prefixBytes) || bytes.HasPrefix(key, txnPrefixBytes)
}

func IsMetadata(data interface{}) bool {
	if data == nil {
		return false
	}

	rv := reflect.ValueOf(data)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}

	if rv.Kind() != reflect.Struct {
		return false
	}

	keyField, ok := findStructFieldSafely(rv, "Key")
	if !ok || keyField.Kind() != reflect.Slice || keyField.Type().Elem().Kind() != reflect.Uint8 {
		return false
	}

	return HasMetadataPrefix(keyField.Bytes())
}

func findStructFieldSafely(rv reflect.Value, name string) (reflect.Value, bool) {
	sf, ok := rv.Type().FieldByName(name)
	if !ok {
		return reflect.Value{}, false
	}

	cur := rv
	for _, idx := range sf.Index {
		if cur.Kind() == reflect.Pointer {
			if cur.IsNil() {
				return reflect.Value{}, false
			}
			cur = cur.Elem()
		}
		if cur.Kind() != reflect.Struct || idx < 0 || idx >= cur.NumField() {
			return reflect.Value{}, false
		}
		cur = cur.Field(idx)
	}

	return cur, cur.IsValid()
}

func ChunkSlice[T any](slice []T, chunks int) [][]T {
	if chunks <= 0 {
		return nil
	}
	if len(slice) == 0 {
		result := make([][]T, chunks)
		for i := range result {
			result[i] = slice[0:0]
		}
		return result
	}

	maxChunkSize := ((len(slice) - 1) / chunks) + 1
	numFullChunks := chunks - (maxChunkSize*chunks - len(slice))

	result := make([][]T, chunks)

	startIndex := 0

	for i := range chunks {
		endIndex := startIndex + maxChunkSize

		if i >= numFullChunks {
			endIndex--
		}

		result[i] = slice[startIndex:endIndex]

		startIndex = endIndex
	}

	return result
}

func ChunkSliceWithSize[T any](slice []T, chunkSize int) [][]T {
	if chunkSize <= 0 || len(slice) == 0 {
		return nil
	}

	var chunks [][]T
	for i := 0; i < len(slice); i += chunkSize {
		end := i + chunkSize

		if end > len(slice) {
			end = len(slice)
		}

		chunks = append(chunks, slice[i:end])
	}

	return chunks
}

func Retry(f func() error, attempts int, sleep time.Duration) (err error) {
	for i := range attempts {
		if i > 0 {
			time.Sleep(sleep)
		}

		err = f()
		if err == nil {
			return nil
		}
	}

	return err
}
