package viz

import (
	"bytes"
	"strings"
	"testing"
)

func TestPageEmbedsTrace(t *testing.T) {
	raw := []byte(`{"seed":7,"nodes":[1,2,3],"events":[{"t":10,"k":"violation","check":"election-safety","detail":"</script>alert(1)"}],"result":{"ok":false,"seed":7,"fingerprint":"abc"}}`)
	page, err := Page(raw)
	if err != nil {
		t.Fatal(err)
	}
	text := string(page)
	if !strings.Contains(text, `"seed":7`) && !strings.Contains(text, `"seed": 7`) {
		t.Fatal("seed missing")
	}
	if !strings.Contains(text, `\u003c/script\u003ealert(1)`) && !strings.Contains(text, `\u003c/script>alert(1)`) {
		t.Fatal("trace was not escaped")
	}
	if bytes.Contains(page, []byte(`"detail":"</script>`)) {
		t.Fatal("raw closing script tag left in the trace")
	}
	if !strings.Contains(text, "faultline") {
		t.Fatal("viewer shell missing")
	}
}

func TestPageRejectsBadInput(t *testing.T) {
	for _, raw := range []string{``, `[]`, `{"seed":1}`, `{"events":[]`, `{"events":[]}{"events":[]}`} {
		if _, err := Page([]byte(raw)); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}
