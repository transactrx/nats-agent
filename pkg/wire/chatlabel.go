package wire

import (
	"strings"
	"unicode"
)

// Chat metadata keys. A caller may set them in ChatRequest.Metadata (or
// ToolRunRequest.Metadata) to label the chat it starts.
//
//   - Applied only on the chat's first turn (no stored messages yet);
//     later turns ignore them.
//   - Applied only when the caller's token is verified; unverified
//     callers' values are dropped.
//   - Values are normalized with NormalizeChatLabel; an empty result
//     means "none".
//   - Each tool fixes its own pattern for the values it sends.
const (
	// MetaChatCategory names the category the new chat belongs to.
	MetaChatCategory = "chatCategory"
	// MetaChatTitle names the title of the new chat.
	MetaChatTitle = "chatTitle"
)

// MaxChatLabelRunes is the longest chat label (category or title) in runes.
const MaxChatLabelRunes = 60

// NormalizeChatLabel applies the chat label standard: drop control (Cc) and
// format (Cf) runes, collapse whitespace runs to one space, trim, cut to
// MaxChatLabelRunes runes, trim again. An empty result means "none".
func NormalizeChatLabel(s string) string {
	clean := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			// Tab/newline are control but must separate words.
			if unicode.IsSpace(r) {
				return ' '
			}
			return -1
		}
		return r
	}, s)
	clean = strings.Join(strings.Fields(clean), " ")
	if r := []rune(clean); len(r) > MaxChatLabelRunes {
		clean = strings.TrimSpace(string(r[:MaxChatLabelRunes]))
	}
	return clean
}
