package wire

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestNormalizeChatLabel(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"collapse", "  Daily  claims\treport \n", "Daily claims report"},
		{"bidi control", "a\u202eb", "ab"},
		{"zero width only", "\u200b", ""},
		{"cut to 60 runes", strings.Repeat("界", 61), strings.Repeat("界", 60)},
		{"cut then trim", strings.Repeat("a", 59) + " b", strings.Repeat("a", 59)},
		{"emoji kept", "📅 Runs", "📅 Runs"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := NormalizeChatLabel(c.in); got != c.want {
				t.Fatalf("got %q want %q", got, c.want)
			}
		})
	}
}

func TestSessionMetaCategoryOmitEmpty(t *testing.T) {
	b, err := json.Marshal(SessionMeta{SessionID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), `"category"`) {
		t.Fatalf("category present: %s", b)
	}
}
