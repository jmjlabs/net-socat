package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jmjlabs/net-socat/internal/relay"
	"github.com/jmjlabs/net-socat/internal/spec"
)

// Request describes a dual-address socat bridge configuration to evaluate.
type Request struct {
	LeftSpec  string `json:"left_spec"`
	RightSpec string `json:"right_spec"`
	Direction string `json:"direction"`
	Payload   string `json:"payload"`
	HexTrace  bool   `json:"hex_trace"`
}

// Response reports parsed address descriptors, spliced payload results, hex trace, and stats.
type Response struct {
	LeftParsed  spec.Endpoint `json:"left_parsed"`
	RightParsed spec.Endpoint `json:"right_parsed"`
	PeerOutput  string        `json:"peer_output"`
	HexTrace    string        `json:"hex_trace"`
	Stats       relay.Stats   `json:"stats"`
	Error       string        `json:"error,omitempty"`
}

type netPipeChannel struct {
	net.Conn
}

func (p netPipeChannel) CloseWrite() error {
	return p.Conn.Close()
}

// Engine evaluates socat address specifications and runs real relay.Splice sessions over virtual channels.
type Engine struct {
	virtualFiles map[string]string
}

// NewEngine initializes a virtualized socat multiprotocol bridge playground.
func NewEngine() *Engine {
	return &Engine{
		virtualFiles: make(map[string]string),
	}
}

// DispatchJSON parses a JSON Request and returns a JSON Response for WASM execution.
func (e *Engine) DispatchJSON(raw string) string {
	var req Request
	_ = json.Unmarshal([]byte(raw), &req)
	res := e.Execute(req)
	out, _ := json.Marshal(res)
	return string(out)
}

// Execute parses both socat endpoint specs and splices traffic across virtualized channels.
func (e *Engine) Execute(req Request) Response {
	leftEp, err := spec.Parse(req.LeftSpec)
	if err != nil {
		return Response{Error: "left address error: " + err.Error()}
	}
	rightEp, err := spec.Parse(req.RightSpec)
	if err != nil {
		return Response{Error: "right address error: " + err.Error()}
	}

	dir := relay.Bidirectional
	switch strings.TrimSpace(req.Direction) {
	case "-u", "left-to-right":
		dir = relay.LeftToRight
	case "-U", "right-to-left":
		dir = relay.RightToLeft
	}

	var leftOut bytes.Buffer
	leftCh := relay.WrapReadWriter(strings.NewReader(req.Payload), &leftOut, nil)

	cSide, sSide := net.Pipe()
	rightDone := make(chan string, 1)
	go func() {
		defer sSide.Close()
		inbound := make([]byte, len(req.Payload))
		if len(inbound) > 0 {
			n, _ := io.ReadFull(sSide, inbound)
			inbound = inbound[:n]
		}
		var summary string
		switch rightEp.Kind {
		case spec.KindFile:
			if rightEp.Append {
				e.virtualFiles[rightEp.Path] += string(inbound)
			} else {
				e.virtualFiles[rightEp.Path] = string(inbound)
			}
			summary = fmt.Sprintf("[FILE:%s] persisted %d total bytes:\n%s", rightEp.Path, len(e.virtualFiles[rightEp.Path]), e.virtualFiles[rightEp.Path])
		case spec.KindUnixConnect, spec.KindUnixListen:
			reply := fmt.Sprintf(`{"socket":%q,"status":"ok","rx_bytes":%d}`, rightEp.Path, len(inbound))
			if dir != relay.LeftToRight {
				_, _ = io.WriteString(sSide, reply)
			}
			summary = fmt.Sprintf("[UNIX:%s] received %d bytes -> replied %s", rightEp.Path, len(inbound), reply)
		default:
			reply := fmt.Sprintf("HTTP/1.1 200 OK\r\nX-Socat-Target: %s\r\n\r\nbridged %d bytes", rightEp.Raw, len(inbound))
			if dir != relay.LeftToRight {
				_, _ = io.WriteString(sSide, reply)
			}
			summary = fmt.Sprintf("[%s] upstream received %d bytes", rightEp.Raw, len(inbound))
		}
		rightDone <- summary
	}()

	var traceBuf bytes.Buffer
	var traceWriter io.Writer
	if req.HexTrace {
		traceWriter = &traceBuf
	}

	rightCh := relay.WrapReadWriter(cSide, cSide, cSide.Close)
	stats := relay.Splice(context.Background(), leftCh, rightCh, relay.BridgeOptions{
		Direction:   dir,
		IdleTimeout: 2 * time.Second,
		HexTrace:    traceWriter,
	})
	_ = cSide.Close()
	peerSummary := <-rightDone

	combinedOut := peerSummary
	if leftOut.Len() > 0 {
		combinedOut += "\n\n--- Returned to Left Endpoint (" + leftEp.Raw + ") ---\n" + leftOut.String()
	}

	return Response{
		LeftParsed:  leftEp,
		RightParsed: rightEp,
		PeerOutput:  combinedOut,
		HexTrace:    traceBuf.String(),
		Stats:       stats,
	}
}

// RunCLI runs a scripted demonstration of TCP-LISTEN->TCP, STDIO->UNIX, and unidirectional STDIO->FILE bridges.
func RunCLI(w io.Writer) error {
	eng := NewEngine()
	_, _ = fmt.Fprintln(w, "=== net-socat Bidirectional Multiprotocol Byte-Stream Relay Demonstration ===")

	cases := []struct {
		title string
		req   Request
	}{
		{
			title: "1. TCP-LISTEN,fork,reuseaddr -> TCP Upstream Relay (-x)",
			req: Request{
				LeftSpec:  "TCP-LISTEN:8080,fork,reuseaddr",
				RightSpec: "TCP:10.0.4.12:9000",
				Direction: "bi",
				Payload:   "GET /metrics HTTP/1.1\r\nHost: internal\r\n\r\n",
				HexTrace:  true,
			},
		},
		{
			title: "2. STDIO -> UNIX-CONNECT:/var/run/docker.sock Bridge",
			req: Request{
				LeftSpec:  "STDIO",
				RightSpec: "UNIX-CONNECT:/var/run/docker.sock",
				Direction: "bi",
				Payload:   "GET /v1.45/version HTTP/1.0\r\n\r\n",
				HexTrace:  false,
			},
		},
		{
			title: "3. Unidirectional (-u) STDIO -> FILE:/var/log/audit.log,create,append",
			req: Request{
				LeftSpec:  "-",
				RightSpec: "FILE:/var/log/audit.log,create,append",
				Direction: "-u",
				Payload:   "2026-12-22T09:54:00Z audit_event=socat_pipe_ok\n",
				HexTrace:  false,
			},
		},
	}

	for _, c := range cases {
		res := eng.Execute(c.req)
		_, _ = fmt.Fprintf(w, "\n--- %s ---\n%s\n", c.title, res.PeerOutput)
		if res.HexTrace != "" {
			_, _ = fmt.Fprintf(w, "\nHex Trace:\n%s", res.HexTrace)
		}
	}
	return nil
}
