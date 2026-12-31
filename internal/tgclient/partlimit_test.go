package tgclient

import "testing"

func TestAlignPartLimit(t *testing.T) {
	cases := map[int]int{
		0:          512 * 1024,
		-1:         512 * 1024,
		1:          1024,
		1023:       1024,
		1024:       1024,
		270567:     271360, // tail remainder like the LIMIT_INVALID failures
		512 * 1024: 512 * 1024,
	}
	for in, want := range cases {
		if got := alignPartLimit(in); got != want || got%1024 != 0 {
			t.Errorf("alignPartLimit(%d)=%d want %d", in, got, want)
		}
	}
}
