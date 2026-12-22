package relay_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jmjlabs/net-socat/internal/relay"
	"github.com/jmjlabs/net-socat/internal/spec"
)

func TestSpecParsingVariants(t *testing.T) {
	ep, err := spec.Parse("TCP-LISTEN:8080,fork,reuseaddr,bind=127.0.0.1")
	if err != nil {
		t.Fatalf("Parse TCP-LISTEN: %v", err)
	}
	if ep.Kind != spec.KindTCPListen || !ep.Fork || !ep.ReuseAddr || ep.AddressString() != "127.0.0.1:8080" {
		t.Fatalf("unexpected parsed endpoint: %+v", ep)
	}

	fEp, err := spec.Parse("FILE:/tmp/capture.bin,create,append")
	if err != nil || fEp.Kind != spec.KindFile || !fEp.Create || !fEp.Append {
		t.Fatalf("unexpected FILE endpoint: %+v err=%v", fEp, err)
	}

	sEp, err := spec.Parse("-")
	if err != nil || sEp.Kind != spec.KindStdio {
		t.Fatalf("expected STDIO for '-', got %+v err=%v", sEp, err)
	}
}

func TestTCPListenForkToTCPOriginRelay(t *testing.T) {
	// Start upstream echo origin
	originLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("origin listen: %v", err)
	}
	defer originLn.Close()

	go func() {
		for {
			c, aErr := originLn.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				data, _ := io.ReadAll(conn)
				_, _ = conn.Write(append([]byte("UPSTREAM:"), data...))
			}(c)
		}
	}()

	// Reserve a free port for socat TCP-LISTEN
	probeLn, _ := net.Listen("tcp", "127.0.0.1:0")
	_, freePortStr, _ := net.SplitHostPort(probeLn.Addr().String())
	_ = probeLn.Close()

	left, err := spec.Parse("TCP-LISTEN:" + freePortStr + ",fork,bind=127.0.0.1")
	if err != nil {
		t.Fatalf("parse left: %v", err)
	}
	right, err := spec.Parse("TCP:" + originLn.Addr().String())
	if err != nil {
		t.Fatalf("parse right: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var traceBuf bytes.Buffer
	doneCh := make(chan relay.Stats, 1)
	go func() {
		st, _ := relay.Run(ctx, left, right, nil, nil, relay.BridgeOptions{
			Direction:   relay.Bidirectional,
			IdleTimeout: 2 * time.Second,
			HexTrace:    &traceBuf,
		})
		doneCh <- st
	}()

	// Wait until listener comes up
	relayAddr := "127.0.0.1:" + freePortStr
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		c, dErr := net.Dial("tcp", relayAddr)
		if dErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Fire 4 concurrent clients to confirm fork handling
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, dErr := net.Dial("tcp", relayAddr)
			if dErr != nil {
				t.Errorf("dial relay: %v", dErr)
				return
			}
			defer c.Close()
			msg := "msg-" + strconv.Itoa(idx)
			_, _ = c.Write([]byte(msg))
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
			}
			got, _ := io.ReadAll(c)
			if string(got) != "UPSTREAM:"+msg {
				t.Errorf("relay mismatch: got %q", string(got))
			}
		}(i)
	}
	wg.Wait()
	cancel()
	st := <-doneCh
	if st.SessionsHandled < 4 {
		t.Fatalf("expected >= 4 forked sessions, got %d", st.SessionsHandled)
	}
}

func TestUnixDomainSocketAndUnidirectionalFilePipe(t *testing.T) {
	tmpDir := t.TempDir()
	sockDir, err := os.MkdirTemp("", "socat-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "b.sock")
	outFile := filepath.Join(tmpDir, "sink.txt")

	left, _ := spec.Parse("STDIO")
	right, _ := spec.Parse("FILE:" + outFile + ",create,trunc")

	st, err := relay.Run(
		context.Background(),
		left,
		right,
		strings.NewReader("socat-file-sink-payload"),
		io.Discard,
		relay.BridgeOptions{Direction: relay.LeftToRight},
	)
	if err != nil {
		t.Fatalf("STDIO->FILE Run: %v", err)
	}
	saved, err := os.ReadFile(outFile)
	if err != nil || string(saved) != "socat-file-sink-payload" || st.LeftToRightBytes != 23 {
		t.Fatalf("unexpected file sink output: %q stats=%+v err=%v", string(saved), st, err)
	}

	// Single-shot UNIX-LISTEN -> STDIO bridge
	uListen, _ := spec.Parse("UNIX-LISTEN:" + sockPath)
	var unixStdout bytes.Buffer
	errCh := make(chan error, 1)
	go func() {
		_, rErr := relay.Run(
			context.Background(),
			uListen,
			left,
			strings.NewReader("unix-reply"),
			&unixStdout,
			relay.BridgeOptions{Direction: relay.Bidirectional},
		)
		errCh <- rErr
	}()

	deadline := time.Now().Add(time.Second)
	var uClient net.Conn
	for time.Now().Before(deadline) {
		c, dErr := net.Dial("unix", sockPath)
		if dErr == nil {
			uClient = c
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if uClient == nil {
		t.Fatal("failed to connect to UNIX-LISTEN socket")
	}
	_, _ = uClient.Write([]byte("hello-unix"))
	if uc, ok := uClient.(*net.UnixConn); ok {
		_ = uc.CloseWrite()
	}
	reply, _ := io.ReadAll(uClient)
	_ = uClient.Close()
	<-errCh

	if unixStdout.String() != "hello-unix" || string(reply) != "unix-reply" {
		t.Fatalf("UNIX relay mismatch: stdout=%q reply=%q", unixStdout.String(), string(reply))
	}
}
