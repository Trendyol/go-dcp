package helpers

import (
	"errors"
	"testing"
	"time"
)

const key = "test"

func TestIsMetadata_ReturnsTrue_WhenStructHasKeyPrefix(t *testing.T) {
	type ts struct {
		Key []byte
	}

	testData := ts{
		Key: []byte(Prefix + key),
	}

	if !IsMetadata(testData) {
		t.Errorf("IsMetadata() = %v, want %v", IsMetadata(testData), true)
	}
}

func TestIsMetadata_ReturnsTrue_WhenKeyHasTxnPrefix(t *testing.T) {
	type ts struct {
		Key []byte
	}

	testData := ts{
		Key: []byte(TxnPrefix + key),
	}

	if !IsMetadata(testData) {
		t.Errorf("IsMetadata() = %v, want %v", IsMetadata(testData), true)
	}
}

func TestIsMetadata_ReturnsFalse_WhenKeyHasNoPrefix(t *testing.T) {
	type ts struct {
		Key []byte
	}

	testData := ts{
		Key: []byte(key),
	}

	if IsMetadata(testData) {
		t.Errorf("IsMetadata() = %v, want %v", IsMetadata(testData), false)
	}
}

func TestIsMetadata_ReturnsFalse_WhenStructHasNoKeyPrefix(t *testing.T) {
	type ts struct {
		X []byte
	}

	testData := ts{
		X: []byte(Prefix + "test"),
	}

	if IsMetadata(testData) {
		t.Errorf("IsMetadata() = %v, want %v", IsMetadata(testData), false)
	}
}

func TestChunkSlice(t *testing.T) {
	size := 1009
	slice := make([]int, size)
	for i := 0; i < size; i++ {
		slice[i] = 0
	}

	chunks := ChunkSlice[int](slice, 6)

	if len(chunks) != 6 {
		t.Errorf("ChunkSliceWithSize failed")
	}

	for idx, chunk := range chunks {
		if idx+1 == 1 && len(chunk) == 169 {
			continue
		}

		if len(chunk) == 168 {
			continue
		}

		t.Errorf("ChunkSliceWithSize failed")
	}
}

func TestChunkSliceWithSize(t *testing.T) {
	size := 1001
	slice := make([]int, size)
	for i := 0; i < size; i++ {
		slice[i] = 0
	}

	chunks := ChunkSliceWithSize[int](slice, 5)

	if len(chunks) != 201 {
		t.Errorf("ChunkSliceWithSize failed")
	}

	for idx, chunk := range chunks {
		if len(chunk) == 5 {
			continue
		}

		if idx+1 == 201 && len(chunk) == 1 {
			continue
		}

		t.Errorf("ChunkSliceWithSize failed")
	}

	chunks = ChunkSliceWithSize[int]([]int{0, 0, 0, 0}, 5)

	if len(chunks) != 1 {
		t.Errorf("ChunkSliceWithSize failed")
	}

	for _, chunk := range chunks {
		if len(chunk) == 4 {
			continue
		}

		t.Errorf("ChunkSliceWithSize failed")
	}

	chunks = ChunkSliceWithSize[int]([]int{0, 0, 0, 0, 0, 0, 0, 0, 0}, 5)

	if len(chunks) != 2 {
		t.Errorf("ChunkSliceWithSize failed")
	}

	for idx, chunk := range chunks {
		if len(chunk) == 5 {
			continue
		}

		if idx+1 == 2 && len(chunk) == 4 {
			continue
		}

		t.Errorf("ChunkSliceWithSize failed")
	}

	chunks = ChunkSliceWithSize[int]([]int{}, 5)

	if len(chunks) != 0 {
		t.Errorf("ChunkSliceWithSize failed")
	}
}

func TestRetry(t *testing.T) {
	t.Run("succeeds on first attempt", func(t *testing.T) {
		attempts := 0
		err := Retry(func() error {
			attempts++
			return nil
		}, 3, time.Millisecond)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts != 1 {
			t.Fatalf("expected 1 attempt, got %d", attempts)
		}
	})

	t.Run("succeeds after retries", func(t *testing.T) {
		attempts := 0
		err := Retry(func() error {
			attempts++
			if attempts < 3 {
				return errors.New("temporary failure")
			}
			return nil
		}, 4, time.Millisecond)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts != 3 {
			t.Fatalf("expected 3 attempts, got %d", attempts)
		}
	})

	t.Run("returns last error when attempts exhausted", func(t *testing.T) {
		wantErr := errors.New("persistent failure")
		attempts := 0
		err := Retry(func() error {
			attempts++
			return wantErr
		}, 3, time.Millisecond)
		if !errors.Is(err, wantErr) {
			t.Fatalf("expected %v, got %v", wantErr, err)
		}
		if attempts != 3 {
			t.Fatalf("expected 3 attempts, got %d", attempts)
		}
	})
}

func TestIsMetadata_EdgeCasesNoPanic(t *testing.T) {
	type inner struct{ Key []byte }
	type outer struct{ *inner }
	type wrongKeyType struct{ Key string }

	cases := []struct {
		name string
		val  any
		want bool
	}{
		{"nil", nil, false},
		{"typed nil ptr", (*inner)(nil), false},
		{"non-struct string", "hello", false},
		{"non-struct int", 42, false},
		{"wrong key type", wrongKeyType{Key: Prefix + "x"}, false},
		{"nil embedded struct", outer{inner: nil}, false},
		{"pointer to matching struct", &inner{Key: []byte(Prefix + "x")}, true},
		{"embedded matching struct", outer{inner: &inner{Key: []byte(TxnPrefix + "y")}}, true},
	}

	for _, tc := range cases {
		if got := IsMetadata(tc.val); got != tc.want {
			t.Errorf("%s: IsMetadata = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestChunkSlice_AndChunkSliceWithSize_InvalidInputs(t *testing.T) {
	if got := ChunkSlice([]int{1, 2, 3}, 0); got != nil {
		t.Fatalf("ChunkSlice(0) = %v, want nil", got)
	}
	if got := ChunkSlice([]int{1, 2, 3}, -2); got != nil {
		t.Fatalf("ChunkSlice(-2) = %v, want nil", got)
	}
	emptyChunks := ChunkSlice([]int{}, 3)
	if len(emptyChunks) != 3 || len(emptyChunks[0]) != 0 {
		t.Fatalf("ChunkSlice(empty, 3) = %v", emptyChunks)
	}
	overChunks := ChunkSlice([]int{1, 2}, 4)
	if len(overChunks) != 4 || len(overChunks[2]) != 0 || len(overChunks[3]) != 0 {
		t.Fatalf("ChunkSlice(2 items, 4 chunks) = %v", overChunks)
	}

	if got := ChunkSliceWithSize([]int{1, 2, 3}, 0); got != nil {
		t.Fatalf("ChunkSliceWithSize(0) = %v, want nil", got)
	}
	if got := ChunkSliceWithSize([]int{1, 2, 3}, -1); got != nil {
		t.Fatalf("ChunkSliceWithSize(-1) = %v, want nil", got)
	}
}
