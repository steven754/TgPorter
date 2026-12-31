// Package naming renders download file names from a configurable template
// and builds the grouped directory layout (by source / by type).
package naming

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Vars are the values available to the filename template.
type Vars struct {
	Source    string    // 来源 (channel/group title)
	Date      time.Time // 日期 (message date)
	MessageID int       // 消息ID
	OrigName  string    // 原名 (original file name, with extension)
	Type      string    // 类型 (video/photo/...)
	Size      int64     // 大小 (bytes)
}

// TypeDir maps a media type to its grouping directory name.
func TypeDir(mediaType string) string {
	switch mediaType {
	case "video":
		return "视频"
	case "photo":
		return "图片"
	case "audio":
		return "音频"
	case "voice":
		return "语音"
	case "animation":
		return "动图"
	case "sticker":
		return "贴纸"
	default:
		return "文件"
	}
}

// Sanitize makes a string safe as a single path component.
func Sanitize(name string) string {
	name = strings.TrimSpace(name)
	var b strings.Builder
	for _, r := range name {
		switch {
		case r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' ||
			r == '"' || r == '<' || r == '>' || r == '|' || r == 0:
			b.WriteRune('_')
		case unicode.IsControl(r):
			// drop
		default:
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), " .")
	if out == "" {
		out = "unnamed"
	}
	// Cap component length (bytes) while preserving extension.
	if len(out) > 200 {
		ext := filepath.Ext(out)
		base := strings.TrimSuffix(out, ext)
		for len(base)+len(ext) > 200 && len(base) > 0 {
			_, size := decodeLastRune(base)
			base = base[:len(base)-size]
		}
		out = base + ext
	}
	return out
}

func decodeLastRune(s string) (rune, int) {
	r := []rune(s)
	if len(r) == 0 {
		return 0, 0
	}
	return r[len(r)-1], len(string(r[len(r)-1]))
}

func humanSize(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1fGB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1fMB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1fKB", float64(n)/(1<<10))
	default:
		return strconv.FormatInt(n, 10) + "B"
	}
}

// Render applies the template. Supported variables (Chinese and English):
//
//	{来源} {source}   {日期} {date}   {消息ID} {message_id}
//	{原名} {name}     {类型} {type}   {大小} {size}
//
// {日期} renders as 2006-01-02. If the rendered name has no extension but
// the original does, the original extension is appended.
func Render(template string, v Vars) string {
	if strings.TrimSpace(template) == "" {
		template = "{原名}"
	}
	orig := v.OrigName
	if orig == "" {
		orig = "file"
	}
	repl := strings.NewReplacer(
		"{来源}", v.Source, "{source}", v.Source,
		"{日期}", v.Date.Format("2006-01-02"), "{date}", v.Date.Format("2006-01-02"),
		"{消息ID}", strconv.Itoa(v.MessageID), "{message_id}", strconv.Itoa(v.MessageID),
		"{原名}", orig, "{name}", orig,
		"{类型}", v.Type, "{type}", v.Type,
		"{大小}", humanSize(v.Size), "{size}", humanSize(v.Size),
	)
	out := Sanitize(repl.Replace(template))
	if filepath.Ext(out) == "" {
		if ext := filepath.Ext(orig); ext != "" {
			out += ext
		}
	}
	return out
}

// ShortHash returns a short stable hash suffix used to disambiguate
// colliding file names, e.g. "a1b2c3".
func ShortHash(parts ...string) string {
	h := sha1.Sum([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(h[:])[:6]
}

// UniquePath returns path unchanged if free, otherwise inserts
// "_<shorthash>" before the extension (hash derived from seed, then a
// counter if still colliding). exists reports whether a path is taken.
func UniquePath(path, seed string, exists func(string) bool) string {
	if !exists(path) {
		return path
	}
	ext := filepath.Ext(path)
	base := strings.TrimSuffix(path, ext)
	candidate := base + "_" + ShortHash(seed, path) + ext
	if !exists(candidate) {
		return candidate
	}
	for i := 2; ; i++ {
		candidate = fmt.Sprintf("%s_%s_%d%s", base, ShortHash(seed, path), i, ext)
		if !exists(candidate) {
			return candidate
		}
	}
}

// RelDir builds the grouping directory (relative to download root).
// sourceSaveDir, when set on the source, overrides grouping entirely.
func RelDir(groupBySource, groupByType bool, sourceTitle, mediaType, sourceSaveDir string) string {
	if strings.TrimSpace(sourceSaveDir) != "" {
		// Keep it relative and sanitized component-wise.
		parts := strings.FieldsFunc(sourceSaveDir, func(r rune) bool { return r == '/' || r == '\\' })
		clean := make([]string, 0, len(parts))
		for _, p := range parts {
			if p == "." || p == ".." || p == "" {
				continue
			}
			clean = append(clean, Sanitize(p))
		}
		return filepath.Join(clean...)
	}
	var parts []string
	if groupBySource {
		parts = append(parts, Sanitize(sourceTitle))
	}
	if groupByType {
		parts = append(parts, TypeDir(mediaType))
	}
	return filepath.Join(parts...)
}
