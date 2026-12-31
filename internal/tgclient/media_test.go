package tgclient

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestMarkUnmarkChannelID(t *testing.T) {
	if got := MarkChannelID(1234567890); got != -1001234567890 {
		t.Fatalf("mark %d", got)
	}
	if got := UnmarkChannelID(-1001234567890); got != 1234567890 {
		t.Fatalf("unmark %d", got)
	}
}

func TestParseUsername(t *testing.T) {
	cases := map[string]string{
		"https://t.me/some_channel": "some_channel",
		"t.me/some_channel/123":     "some_channel",
		"@some_channel":             "some_channel",
		"some_channel":              "some_channel",
		"https://t.me/+invitehash":  "",
		"https://t.me/joinchat/abc": "",
		"":                          "",
		"not a username!":           "",
	}
	for in, want := range cases {
		if got := ParseUsername(in); got != want {
			t.Fatalf("ParseUsername(%q)=%q want %q", in, got, want)
		}
	}
}

func TestExtractMediaDocumentAndPhoto(t *testing.T) {
	msg := &tg.Message{
		ID: 42,
		Media: &tg.MessageMediaDocument{Document: &tg.Document{
			ID: 9, AccessHash: 77, MimeType: "video/mp4", Size: 123456, DCID: 5,
			Attributes: []tg.DocumentAttributeClass{
				&tg.DocumentAttributeVideo{},
				&tg.DocumentAttributeFilename{FileName: "clip.mp4"},
			},
		}},
	}
	info, ok := ExtractMedia(msg)
	if !ok || info.FileKey != "doc:9" || info.OrigName != "clip.mp4" ||
		info.MediaType != "video" || info.Size != 123456 {
		t.Fatalf("info %+v ok=%v", info, ok)
	}
	photoMsg := &tg.Message{
		ID: 43,
		Media: &tg.MessageMediaPhoto{Photo: &tg.Photo{
			ID: 10, AccessHash: 88, DCID: 4,
			Sizes: []tg.PhotoSizeClass{
				&tg.PhotoSize{Type: "m", W: 320, H: 240, Size: 1000},
				&tg.PhotoSize{Type: "y", W: 1280, H: 960, Size: 90000},
			},
		}},
	}
	info, ok = ExtractMedia(photoMsg)
	if !ok || info.FileKey != "photo:10" || info.ThumbSize != "y" || info.Size != 90000 {
		t.Fatalf("photo info %+v ok=%v", info, ok)
	}
	if _, ok := ExtractMedia(&tg.Message{ID: 1, Message: "text only"}); ok {
		t.Fatal("text message yielded media")
	}
}

func TestForwardChannelPost(t *testing.T) {
	msg := &tg.Message{}
	msg.FwdFrom.ChannelPost = 4242
	if got := ForwardChannelPost(msg); got != 4242 {
		t.Fatalf("ForwardChannelPost=%d want 4242", got)
	}
	if got := ForwardChannelPost(&tg.Message{}); got != 0 {
		t.Fatalf("non-forward=%d want 0", got)
	}
}
