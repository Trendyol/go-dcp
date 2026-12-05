package helpers

import (
	"math"
	"testing"
)

func TestDcp_ResolveConnectionBufferSize(t *testing.T) {
	tests := []struct {
		input any
		name  string
		want  int
	}{
		{
			name:  "When_Client_Gives_Int_Value",
			input: 20971520,
			want:  20971520,
		},
		{
			name:  "When_Client_Gives_UInt_Value",
			input: uint(10971520),
			want:  10971520,
		},
		{
			name:  "When_Client_Gives_StringInt_Value",
			input: "15971520",
			want:  15971520,
		},
		{
			name:  "When_Client_Gives_KB_Value",
			input: "500kb",
			want:  500 * 1024,
		},
		{
			name:  "When_Client_Gives_MB_Value",
			input: "10mb",
			want:  10 * 1024 * 1024,
		},
		{
			name:  "When_Client_Gives_B_Value",
			input: "512B",
			want:  512,
		},
		{
			name:  "When_Client_Gives_Int64_Value",
			input: int64(2048),
			want:  2048,
		},
		{
			name:  "When_Client_Gives_Uint64_Value",
			input: uint64(4096),
			want:  4096,
		},
		{
			name:  "When_Client_Gives_Float64_Value",
			input: float64(1024),
			want:  1024,
		},
		{
			name:  "When_Client_Gives_Unknown_Type",
			input: struct{}{},
			want:  0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ResolveUnionIntOrStringValue(tt.input); got != tt.want {
				t.Errorf("ResolveConnectionBufferSize() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestResolveUnionIntOrStringValue_PanicsOnInvalidInputs(t *testing.T) {
	badInputs := []any{
		"invalid-size",
		"-10mb",
		"-5",
		"NaN MB",
		"Inf GB",
		-1,
		int64(-1),
		float64(-1.5),
	}
	for _, in := range badInputs {
		func(val any) {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("expected panic for invalid input %v", val)
				}
			}()
			ResolveUnionIntOrStringValue(val)
		}(in)
	}
}

func TestParseUnionIntOrStringValue(t *testing.T) {
	got, err := ParseUnionIntOrStringValue("8mb")
	if err != nil || got != 8*1024*1024 {
		t.Fatalf("ParseUnionIntOrStringValue(\"8mb\") = (%d, %v), want (%d, nil)", got, err, 8*1024*1024)
	}

	got, err = ParseUnionIntOrStringValue(4096)
	if err != nil || got != 4096 {
		t.Fatalf("ParseUnionIntOrStringValue(4096) = (%d, %v), want (4096, nil)", got, err)
	}

	for _, bad := range []any{"invalid-size", "-10mb", -1, int64(-1), float64(-1.5)} {
		if _, err := ParseUnionIntOrStringValue(bad); err == nil {
			t.Errorf("expected error for invalid input %v", bad)
		}
	}

	if got, err := ParseUnionIntOrStringValue(" 16mb "); err != nil || got != 16*1024*1024 {
		t.Fatalf("ParseUnionIntOrStringValue(\" 16mb \") = %d, %v", got, err)
	}
	if got, err := ParseUnionIntOrStringValue(" 2048 "); err != nil || got != 2048 {
		t.Fatalf("ParseUnionIntOrStringValue(\" 2048 \") = %d, %v", got, err)
	}

	for _, overflow := range []any{uint(math.MaxUint), uint64(math.MaxUint64), "1e30 GB"} {
		if _, err := ParseUnionIntOrStringValue(overflow); err == nil {
			t.Errorf("expected overflow error for %v", overflow)
		}
	}

	// Additional integer and float widths are supported with range checks.
	for _, tc := range []struct {
		in   any
		want int
	}{
		{int8(16), 16},
		{int16(512), 512},
		{int32(65536), 65536},
		{uint8(8), 8},
		{uint16(1024), 1024},
		{uint32(1 << 20), 1 << 20},
		{float32(2048), 2048},
	} {
		got, err := ParseUnionIntOrStringValue(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ParseUnionIntOrStringValue(%T(%v)) = (%d, %v), want (%d, nil)", tc.in, tc.in, got, err, tc.want)
		}
	}
	for _, neg := range []any{int8(-1), int16(-1), int32(-1), float32(-1), float32(math.NaN()), float32(math.Inf(1))} {
		if _, err := ParseUnionIntOrStringValue(neg); err == nil {
			t.Errorf("expected error for invalid numeric input %T(%v)", neg, neg)
		}
	}
}

func TestConvertToBytes(t *testing.T) {
	testCases := []struct {
		input    string
		expected int
		err      bool
	}{
		{"1B", 1, false},
		{"100b", 100, false},
		{"100 B", 100, false},
		{"1kb", 1024, false},
		{"5mb", 5 * 1024 * 1024, false},
		{"5,5mb", 5.5 * 1024 * 1024, false},
		{"8.5mb", 8.5 * 1024 * 1024, false},
		{"10,25 mb", 10.25 * 1024 * 1024, false},
		{"10gb", 10 * 1024 * 1024 * 1024, false},
		{"1KB", 1024, false},
		{"5MB", 5 * 1024 * 1024, false},
		{"12 MB", 12 * 1024 * 1024, false},
		{"10GB", 10 * 1024 * 1024 * 1024, false},
		{"123", 0, true},
		{"15TB", 0, true},
		{"invalid", 0, true},
		{"", 0, true},
		{"B", 0, true},
		{"123  KB", 123 * 1024, false},
		{"1  MB", 1 * 1024 * 1024, false},
	}

	for _, tc := range testCases {
		result, err := convertSizeUnitToByte(tc.input)

		if tc.err && err == nil {
			t.Errorf("Expected an error for input %s, but got none", tc.input)
		}

		if !tc.err && err != nil {
			t.Errorf("Unexpected error for input %s: %v", tc.input, err)
		}

		if result != tc.expected {
			t.Errorf("For input %s, expected %d bytes, but got %d", tc.input, tc.expected, result)
		}
	}
}

func FuzzParseUnionIntOrStringValue(f *testing.F) {
	for _, seed := range []string{
		"", "0", "1B", "512kb", "1mb", "4mb", "5,5mb", "8.5MB", "10gb",
		"-4mb", "15TB", " 16mb ", "9999999999999999999999999", "NaN", "invalid",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		val, err := ParseUnionIntOrStringValue(input)
		if err != nil {
			return
		}
		if val < 0 {
			t.Fatalf("ParseUnionIntOrStringValue(%q) returned negative value %d", input, val)
		}
		if resolved := ResolveUnionIntOrStringValue(input); resolved != val {
			t.Fatalf("ResolveUnionIntOrStringValue(%q) = %d, want %d", input, resolved, val)
		}
	})
}
