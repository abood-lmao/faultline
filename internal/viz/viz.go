// Package viz renders a simulator trace as a self-contained HTML page.
package viz

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
)

//go:embed viewer.html
var viewer []byte

// Page returns an HTML document with trace embedded. trace must be a JSON object.
func Page(trace []byte) ([]byte, error) {
	trace = bytes.TrimSpace(trace)
	dec := json.NewDecoder(bytes.NewReader(trace))
	var obj map[string]json.RawMessage
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("viz: trace is not a JSON object: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("viz: trace has trailing data")
	}
	if _, ok := obj["events"]; !ok {
		return nil, fmt.Errorf("viz: trace has no events")
	}
	var esc bytes.Buffer
	json.HTMLEscape(&esc, trace)
	const slot = "__TRACE__"
	if !bytes.Contains(viewer, []byte(slot)) {
		return nil, fmt.Errorf("viz: viewer template is missing its trace slot")
	}
	return bytes.Replace(viewer, []byte(slot), esc.Bytes(), 1), nil
}
