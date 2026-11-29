package couchbase

import "testing"

func TestVersion_Comparisons(t *testing.T) {
	v720 := &Version{7, 2, 0, 0}
	if !v720.Equal(SrvVer720) {
		t.Fatal("expected Equal to return true")
	}
	if v720.Equal(SrvVer650) {
		t.Fatal("expected Equal to return false")
	}

	cases := []struct {
		name   string
		a, b   *Version
		higher bool
		lower  bool
	}{
		{"major higher", &Version{7, 0, 0, 0}, &Version{6, 9, 9, 9}, true, false},
		{"major lower", &Version{5, 9, 9, 9}, &Version{6, 0, 0, 0}, false, true},
		{"minor higher", &Version{7, 2, 0, 0}, &Version{7, 1, 9, 9}, true, false},
		{"minor lower", &Version{7, 1, 9, 9}, &Version{7, 2, 0, 0}, false, true},
		{"patch higher", &Version{7, 2, 5, 0}, &Version{7, 2, 4, 9}, true, false},
		{"patch lower", &Version{7, 2, 4, 9}, &Version{7, 2, 5, 0}, false, true},
		{"build higher", &Version{7, 2, 5, 10}, &Version{7, 2, 5, 2}, true, false},
		{"build lower", &Version{7, 2, 5, 2}, &Version{7, 2, 5, 10}, false, true},
		{"equal", &Version{7, 2, 5, 10}, &Version{7, 2, 5, 10}, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Higher(tc.b); got != tc.higher {
				t.Errorf("Higher = %v, want %v", got, tc.higher)
			}
			if got := tc.a.Lower(tc.b); got != tc.lower {
				t.Errorf("Lower = %v, want %v", got, tc.lower)
			}
		})
	}
}

func TestNodeVersionFromString(t *testing.T) {
	cases := []struct {
		in      string
		want    *Version
		wantErr bool
	}{
		{"7", &Version{7, 0, 0, 0}, false},
		{"7.2", &Version{7, 2, 0, 0}, false},
		{"7.2.5", &Version{7, 2, 5, 0}, false},
		{"7.2.5-1234", &Version{7, 2, 5, 1234}, false},
		{"7.2.5-1234-enterprise", &Version{7, 2, 5, 1234}, false},
		{"7.2.5-enterprise", &Version{7, 2, 5, 0}, false},
		{"abc", nil, true},
		{"7.abc", nil, true},
		{"7.2.abc", nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			got, err := nodeVersionFromString(tc.in)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if !tc.wantErr && !got.Equal(tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}
