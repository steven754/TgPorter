package tgclient

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/tg"
)

// MediaInfo is the extracted downloadable media from a message.
type MediaInfo struct {
	FileKey       string // doc:<id> | photo:<id>
	OrigName      string
	MediaType     string // video|photo|audio|document|voice|animation|sticker
	MimeType      string
	Size          int64
	DocID         int64
	DocAccessHash int64
	FileRef       []byte
	DCID          int
	ThumbSize     string
}

var mimeExt = map[string]string{
	"video/mp4": ".mp4", "video/quicktime": ".mov", "video/x-matroska": ".mkv",
	"video/webm": ".webm", "image/jpeg": ".jpg", "image/png": ".png",
	"image/gif": ".gif", "image/webp": ".webp", "audio/mpeg": ".mp3",
	"audio/ogg": ".ogg", "audio/mp4": ".m4a", "audio/flac": ".flac",
	"application/pdf": ".pdf", "application/zip": ".zip",
}

func extFor(mime, fallback string) string {
	if e, ok := mimeExt[mime]; ok {
		return e
	}
	if i := strings.LastIndex(mime, "/"); i >= 0 {
		sub := mime[i+1:]
		if j := strings.IndexAny(sub, ";+"); j >= 0 {
			sub = sub[:j]
		}
		if sub != "" && len(sub) <= 10 {
			return "." + sub
		}
	}
	return fallback
}

// ExtractMedia pulls downloadable media out of a message, if present.
func ExtractMedia(msg *tg.Message) (*MediaInfo, bool) {
	if msg == nil || msg.Media == nil {
		return nil, false
	}
	switch media := msg.Media.(type) {
	case *tg.MessageMediaDocument:
		doc, ok := media.Document.(*tg.Document)
		if !ok {
			return nil, false
		}
		info := &MediaInfo{
			FileKey:       fmt.Sprintf("doc:%d", doc.ID),
			MimeType:      doc.MimeType,
			Size:          doc.Size,
			DocID:         doc.ID,
			DocAccessHash: doc.AccessHash,
			FileRef:       doc.FileReference,
			DCID:          doc.DCID,
			MediaType:     "document",
		}
		var filename string
		for _, attr := range doc.Attributes {
			switch a := attr.(type) {
			case *tg.DocumentAttributeFilename:
				filename = a.FileName
			case *tg.DocumentAttributeVideo:
				info.MediaType = "video"
			case *tg.DocumentAttributeAudio:
				if a.Voice {
					info.MediaType = "voice"
				} else {
					info.MediaType = "audio"
				}
			case *tg.DocumentAttributeAnimated:
				info.MediaType = "animation"
			case *tg.DocumentAttributeSticker:
				info.MediaType = "sticker"
			}
		}
		if media.Voice {
			info.MediaType = "voice"
		}
		if info.MediaType == "document" {
			switch {
			case strings.HasPrefix(doc.MimeType, "video/"):
				info.MediaType = "video"
			case strings.HasPrefix(doc.MimeType, "audio/"):
				info.MediaType = "audio"
			case strings.HasPrefix(doc.MimeType, "image/"):
				info.MediaType = "photo"
			}
		}
		if filename == "" {
			base := info.MediaType
			filename = fmt.Sprintf("%s_%d_%d%s", base, msg.ID, doc.ID, extFor(doc.MimeType, ".bin"))
		}
		info.OrigName = filepath.Base(filename)
		return info, true
	case *tg.MessageMediaPhoto:
		photo, ok := media.Photo.(*tg.Photo)
		if !ok {
			return nil, false
		}
		// Pick the largest size.
		var bestType string
		var bestSize int64
		for _, s := range photo.Sizes {
			switch sz := s.(type) {
			case *tg.PhotoSize:
				if int64(sz.Size) >= bestSize {
					bestSize = int64(sz.Size)
					bestType = sz.Type
				}
			case *tg.PhotoSizeProgressive:
				if len(sz.Sizes) > 0 {
					last := int64(sz.Sizes[len(sz.Sizes)-1])
					if last >= bestSize {
						bestSize = last
						bestType = sz.Type
					}
				}
			}
		}
		if bestType == "" {
			return nil, false
		}
		return &MediaInfo{
			FileKey:       fmt.Sprintf("photo:%d", photo.ID),
			OrigName:      fmt.Sprintf("photo_%d_%d.jpg", msg.ID, photo.ID),
			MediaType:     "photo",
			MimeType:      "image/jpeg",
			Size:          bestSize,
			DocID:         photo.ID,
			DocAccessHash: photo.AccessHash,
			FileRef:       photo.FileReference,
			DCID:          photo.DCID,
			ThumbSize:     bestType,
		}, true
	}
	return nil, false
}

// PeerInfo identifies a chat in Telethon marked-ID convention:
// user = id, basic group = -id, channel/supergroup = -100<id>.
// Using marked IDs keeps dedup keys compatible with an imported
// tg-saver downloaded.json (Telethon uses the same convention).
type PeerInfo struct {
	ChatID     int64 // marked
	RawID      int64
	PeerType   string // channel|chat|user|self
	Kind       string // channel|supergroup|group|saved
	AccessHash int64
	Title      string
	Username   string
}

func MarkChannelID(id int64) int64 {
	n, _ := strconv.ParseInt("-100"+strconv.FormatInt(id, 10), 10, 64)
	return n
}

func UnmarkChannelID(marked int64) int64 {
	s := strconv.FormatInt(marked, 10)
	s = strings.TrimPrefix(s, "-100")
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// PeerFromMessage resolves msg.PeerID against update entities.
func PeerFromMessage(msg *tg.Message, e tg.Entities) (PeerInfo, bool) {
	switch p := msg.PeerID.(type) {
	case *tg.PeerChannel:
		info := PeerInfo{ChatID: MarkChannelID(p.ChannelID), RawID: p.ChannelID, PeerType: "channel", Kind: "channel"}
		if ch, ok := e.Channels[p.ChannelID]; ok {
			info.AccessHash = ch.AccessHash
			info.Title = ch.Title
			info.Username = ch.Username
			if ch.Megagroup || ch.Gigagroup {
				info.Kind = "supergroup"
			}
		}
		return info, true
	case *tg.PeerChat:
		info := PeerInfo{ChatID: -p.ChatID, RawID: p.ChatID, PeerType: "chat", Kind: "group"}
		if ch, ok := e.Chats[p.ChatID]; ok {
			info.Title = ch.Title
		}
		return info, true
	case *tg.PeerUser:
		info := PeerInfo{ChatID: p.UserID, RawID: p.UserID, PeerType: "user"}
		if u, ok := e.Users[p.UserID]; ok {
			info.AccessHash = u.AccessHash
			info.Title = strings.TrimSpace(u.FirstName + " " + u.LastName)
			info.Username = u.Username
		}
		return info, true
	}
	return PeerInfo{}, false
}

// ForwardChannelPost returns the original channel message ID of a
// forwarded channel post (0 if not a channel forward). The Bot DM copy
// has its own message ID; using it against the channel (the old bug)
// makes channels.getMessages return messageEmpty on refresh.
func ForwardChannelPost(msg *tg.Message) int {
	if msg == nil {
		return 0
	}
	return msg.FwdFrom.ChannelPost
}

// ForwardOrigin extracts the original channel/user of a forwarded message.
func ForwardOrigin(msg *tg.Message, e tg.Entities) (PeerInfo, bool) {
	fwd := msg.FwdFrom
	if fwd.FromID == nil {
		return PeerInfo{}, false
	}
	probe := &tg.Message{PeerID: fwd.FromID}
	return PeerFromMessage(probe, e)
}

func MessageDate(msg *tg.Message) time.Time {
	if msg.Date > 0 {
		return time.Unix(int64(msg.Date), 0)
	}
	return time.Now()
}

// InputPeer builds an InputPeer from stored source/task fields.
func InputPeer(peerType string, markedChatID, accessHash int64) tg.InputPeerClass {
	switch peerType {
	case "self":
		return &tg.InputPeerSelf{}
	case "channel":
		return &tg.InputPeerChannel{ChannelID: UnmarkChannelID(markedChatID), AccessHash: accessHash}
	case "chat":
		id := markedChatID
		if id < 0 {
			id = -id
		}
		return &tg.InputPeerChat{ChatID: id}
	default:
		return &tg.InputPeerUser{UserID: markedChatID, AccessHash: accessHash}
	}
}
