package demo

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestSocatDemoEngine(t *testing.T) {
	eng := NewEngine()
	raw := eng.DispatchJSON(`{"left_spec":"STDIO","right_spec":"UNIX-CONNECT:/tmp/app.sock","direction":"bi","payload":"ping","hex_trace":true}`)
	var res Response
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if res.LeftParsed.Kind != "STDIO" || res.RightParsed.Kind != "UNIX-CONNECT" {
		t.Fatalf("unexpected parsed endpoints: %+v / %+v", res.LeftParsed, res.RightParsed)
	}
	if res.Stats.LeftToRightBytes != 4 || !strings.Contains(res.HexTrace, "length=4") {
		t.Fatalf("unexpected relay stats or trace: %+v trace=%q", res.Stats, res.HexTrace)
	}

	var out bytes.Buffer
	if err := RunCLI(&out); err != nil {
		t.Fatalf("RunCLI: %v", err)
	}
	if !strings.Contains(out.String(), "audit_event=socat_pipe_ok") {
		t.Fatalf("expected FILE append demo output")
	}
}
