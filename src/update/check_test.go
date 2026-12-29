package update

import "testing"

func TestIsNewerVersion(t *testing.T) {
	tests := []struct {
		latest, current string
		want            bool
	}{
		{"1.3.3", "1.3.2", true},
		{"1.3.2", "1.3.2", false},
		{"1.3.1", "1.3.2", false},
		{"1.4", "1.3.9", true},
		{"1.3", "1.3.0", false},
		{"latest", "1.3.2", false},
	}
	for _, tt := range tests {
		if got := isNewerVersion(tt.latest, tt.current); got != tt.want {
			t.Errorf("isNewerVersion(%q, %q) = %v, want %v", tt.latest, tt.current, got, tt.want)
		}
	}
}
