package naming

import (
	"strings"
	"testing"
	"time"
)

func TestRenderDefaultOriginalName(t *testing.T) {
	got := Render("{原名}", Vars{Source: "频道A", OrigName: "movie.mp4", MessageID: 42})
	if got != "movie.mp4" {
		t.Fatalf("got %q", got)
	}
	got = Render("", Vars{OrigName: "a.mkv"})
	if got != "a.mkv" {
		t.Fatalf("empty template got %q", got)
	}
}

func TestRenderVariables(t *testing.T) {
	v := Vars{
		Source: "频道/A", Date: time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC),
		MessageID: 123, OrigName: "clip.mp4", Type: "video", Size: 1536 << 20,
	}
	got := Render("{来源}_{日期}_{消息ID}_{类型}_{大小}_{原名}", v)
	want := "频道_A_2026-12-31_123_video_1.5GB_clip.mp4"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	got = Render("{source}-{date}-{message_id}-{type}-{size}-{name}", v)
	if !strings.HasSuffix(got, "-clip.mp4") || !strings.Contains(got, "2026-12-31") {
		t.Fatalf("english vars got %q", got)
	}
}

func TestRenderAppendsExtension(t *testing.T) {
	got := Render("{来源}_{消息ID}", Vars{Source: "chan", MessageID: 7, OrigName: "x.mp4"})
	if got != "chan_7.mp4" {
		t.Fatalf("got %q", got)
	}
}

func TestSanitize(t *testing.T) {
	if got := Sanitize(`a/b\c:d*e?f"g<h>i|j.mp4`); strings.ContainsAny(got, `/\:*?"<>|`) {
		t.Fatalf("unsanitized %q", got)
	}
	if got := Sanitize("..."); got != "unnamed" {
		t.Fatalf("got %q", got)
	}
	long := Sanitize(strings.Repeat("长", 300) + ".mp4")
	if len(long) > 200 || !strings.HasSuffix(long, ".mp4") {
		t.Fatalf("long name len=%d %q", len(long), long)
	}
}

func TestUniquePathShortHash(t *testing.T) {
	exists := map[string]bool{"/d/a.mp4": true}
	got := UniquePath("/d/a.mp4", "seed1", func(p string) bool { return exists[p] })
	if got == "/d/a.mp4" || !strings.HasPrefix(got, "/d/a_") || !strings.HasSuffix(got, ".mp4") {
		t.Fatalf("got %q", got)
	}
	// Stable for same seed.
	again := UniquePath("/d/a.mp4", "seed1", func(p string) bool { return exists[p] })
	if got != again {
		t.Fatalf("unstable %q vs %q", got, again)
	}
	if free := UniquePath("/d/b.mp4", "s", func(p string) bool { return exists[p] }); free != "/d/b.mp4" {
		t.Fatalf("free path changed %q", free)
	}
}

func TestRelDir(t *testing.T) {
	if got := RelDir(true, true, "频道A", "video", ""); got != "频道A/视频" {
		t.Fatalf("got %q", got)
	}
	if got := RelDir(false, true, "频道A", "photo", ""); got != "图片" {
		t.Fatalf("got %q", got)
	}
	if got := RelDir(true, false, "频道A", "video", ""); got != "频道A" {
		t.Fatalf("got %q", got)
	}
	if got := RelDir(true, true, "频道A", "video", "../custom/dir"); got != "custom/dir" {
		t.Fatalf("save_dir escape got %q", got)
	}
}
