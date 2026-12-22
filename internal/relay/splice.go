package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/jmjlabs/net-socat/internal/spec"
)

// Direction models bidirectional or unidirectional socat transfer semantics.
type Direction int

// Supported transfer direction modes.
const (
	Bidirectional Direction = iota
	LeftToRight
	RightToLeft
)

// Stats captures cumulative bytes bridged in both directions.
type Stats struct {
	LeftToRightBytes uint64 `json:"left_to_right_bytes"`
	RightToLeftBytes uint64 `json:"right_to_left_bytes"`
	SessionsHandled  uint64 `json:"sessions_handled"`
}

// Channel abstracts a full-duplex endpoint supporting independent half-close on writes.
type Channel interface {
	io.ReadWriteCloser
	CloseWrite() error
}

type netConnChannel struct {
	net.Conn
}

func (n netConnChannel) CloseWrite() error {
	if tc, ok := n.Conn.(*net.TCPConn); ok {
		return tc.CloseWrite()
	}
	if uc, ok := n.Conn.(*net.UnixConn); ok {
		return uc.CloseWrite()
	}
	if cw, ok := n.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

type rwChannel struct {
	r       io.Reader
	w       io.Writer
	closeFn func() error
}

// WrapReadWriter adapts an arbitrary Reader/Writer pair into a relay Channel.
func WrapReadWriter(r io.Reader, w io.Writer, closeFn func() error) Channel {
	return &rwChannel{r: r, w: w, closeFn: closeFn}
}

func (c *rwChannel) Read(p []byte) (int, error) {
	if c.r == nil {
		return 0, io.EOF
	}
	return c.r.Read(p)
}

func (c *rwChannel) Write(p []byte) (int, error) {
	if c.w == nil {
		return len(p), nil
	}
	return c.w.Write(p)
}

func (c *rwChannel) CloseWrite() error {
	if wc, ok := c.w.(interface{ CloseWrite() error }); ok {
		return wc.CloseWrite()
	}
	return nil
}

func (c *rwChannel) Close() error {
	if c.closeFn != nil {
		return c.closeFn()
	}
	return nil
}

// BridgeOptions configures timeouts, directional mode, and hex/ASCII trace logging.
type BridgeOptions struct {
	Direction   Direction
	IdleTimeout time.Duration
	HexTrace    io.Writer
}

// Splice pumps bytes between left and right channels with asymmetric half-close semantics.
func Splice(ctx context.Context, left Channel, right Channel, opts BridgeOptions) Stats {
	var lrBytes uint64
	var rlBytes uint64
	var traceMu sync.Mutex

	logChunk := func(tag string, data []byte) {
		if opts.HexTrace == nil || len(data) == 0 {
			return
		}
		traceMu.Lock()
		_, _ = io.WriteString(opts.HexTrace, FormatTraceBlock(tag, data))
		traceMu.Unlock()
	}

	pump := func(dst Channel, src Channel, tag string, counter *uint64) {
		buf := make([]byte, 32*1024)
		for {
			if dConn, ok := src.(netConnChannel); ok && opts.IdleTimeout > 0 {
				_ = dConn.SetReadDeadline(time.Now().Add(opts.IdleTimeout))
			}
			n, rErr := src.Read(buf)
			if n > 0 {
				if dConn, ok := dst.(netConnChannel); ok && opts.IdleTimeout > 0 {
					_ = dConn.SetWriteDeadline(time.Now().Add(opts.IdleTimeout))
				}
				w, wErr := dst.Write(buf[:n])
				if w > 0 {
					*counter += uint64(w)
					logChunk(tag, buf[:w])
				}
				if wErr != nil {
					break
				}
			}
			if rErr != nil {
				break
			}
		}
		_ = dst.CloseWrite()
	}

	done := make(chan struct{})
	var wg sync.WaitGroup

	switch opts.Direction {
	case LeftToRight:
		wg.Add(1)
		go func() {
			defer wg.Done()
			pump(right, left, ">", &lrBytes)
		}()
	case RightToLeft:
		wg.Add(1)
		go func() {
			defer wg.Done()
			pump(left, right, "<", &rlBytes)
		}()
	default:
		wg.Add(2)
		go func() {
			defer wg.Done()
			pump(right, left, ">", &lrBytes)
		}()
		go func() {
			defer wg.Done()
			pump(left, right, "<", &rlBytes)
		}()
	}

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		_ = left.Close()
		_ = right.Close()
		<-done
	}

	return Stats{
		LeftToRightBytes: lrBytes,
		RightToLeftBytes: rlBytes,
		SessionsHandled:  1,
	}
}

// OpenEndpoint opens an active client/stdio/file Channel for a non-listening Endpoint.
func OpenEndpoint(ctx context.Context, ep spec.Endpoint, stdin io.Reader, stdout io.Writer, dialTimeout time.Duration) (Channel, error) {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	dialer := &net.Dialer{Timeout: dialTimeout}

	switch ep.Kind {
	case spec.KindStdio:
		return WrapReadWriter(stdin, stdout, nil), nil
	case spec.KindTCPConnect:
		c, err := dialer.DialContext(ctx, "tcp", ep.AddressString())
		if err != nil {
			return nil, err
		}
		return netConnChannel{Conn: c}, nil
	case spec.KindUDPConnect:
		c, err := dialer.DialContext(ctx, "udp", ep.AddressString())
		if err != nil {
			return nil, err
		}
		return netConnChannel{Conn: c}, nil
	case spec.KindUnixConnect:
		c, err := dialer.DialContext(ctx, "unix", ep.Path)
		if err != nil {
			return nil, err
		}
		return netConnChannel{Conn: c}, nil
	case spec.KindFile:
		flags := os.O_RDWR
		if ep.Create {
			flags |= os.O_CREATE
		}
		if ep.Append {
			flags |= os.O_APPEND
		}
		if ep.Truncate {
			flags |= os.O_TRUNC
		}
		f, err := os.OpenFile(ep.Path, flags, 0o644)
		if err != nil {
			return nil, err
		}
		return WrapReadWriter(f, f, f.Close), nil
	default:
		return nil, errors.New("endpoint requires listener orchestration: " + string(ep.Kind))
	}
}

// Run executes a complete socat relay between leftSpec and rightSpec, supporting listener fork loops.
func Run(ctx context.Context, leftEp spec.Endpoint, rightEp spec.Endpoint, stdin io.Reader, stdout io.Writer, opts BridgeOptions) (Stats, error) {
	if isListener(leftEp.Kind) {
		return runWithListener(ctx, leftEp, rightEp, stdin, stdout, opts)
	}
	if isListener(rightEp.Kind) {
		flipped := opts
		if opts.Direction == LeftToRight {
			flipped.Direction = RightToLeft
		} else if opts.Direction == RightToLeft {
			flipped.Direction = LeftToRight
		}
		st, err := runWithListener(ctx, rightEp, leftEp, stdin, stdout, flipped)
		return Stats{
			LeftToRightBytes: st.RightToLeftBytes,
			RightToLeftBytes: st.LeftToRightBytes,
			SessionsHandled:  st.SessionsHandled,
		}, err
	}

	leftCh, err := OpenEndpoint(ctx, leftEp, stdin, stdout, 5*time.Second)
	if err != nil {
		return Stats{}, err
	}
	defer leftCh.Close()

	rightCh, err := OpenEndpoint(ctx, rightEp, stdin, stdout, 5*time.Second)
	if err != nil {
		return Stats{}, err
	}
	defer rightCh.Close()

	return Splice(ctx, leftCh, rightCh, opts), nil
}

func isListener(k spec.Kind) bool {
	return k == spec.KindTCPListen || k == spec.KindUnixListen || k == spec.KindUDPListen
}

type syncTraceWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncTraceWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func runWithListener(ctx context.Context, listenEp spec.Endpoint, peerEp spec.Endpoint, stdin io.Reader, stdout io.Writer, opts BridgeOptions) (Stats, error) {
	if opts.HexTrace != nil {
		if _, ok := opts.HexTrace.(*syncTraceWriter); !ok {
			opts.HexTrace = &syncTraceWriter{w: opts.HexTrace}
		}
	}
	if listenEp.Kind == spec.KindUDPListen {
		return runUDPListener(ctx, listenEp, peerEp, stdin, stdout, opts)
	}

	network := "tcp"
	address := listenEp.AddressString()
	if listenEp.Kind == spec.KindUnixListen {
		network = "unix"
		address = listenEp.Path
		_ = os.Remove(address)
	}

	ln, err := net.Listen(network, address)
	if err != nil {
		return Stats{}, err
	}
	defer func() {
		_ = ln.Close()
		if listenEp.Kind == spec.KindUnixListen {
			_ = os.Remove(address)
		}
	}()

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	var total Stats
	var statsMu sync.Mutex
	var wg sync.WaitGroup

	for {
		conn, aErr := ln.Accept()
		if aErr != nil {
			if ctx.Err() != nil || errors.Is(aErr, net.ErrClosed) {
				break
			}
			return total, aErr
		}

		handleOne := func(c net.Conn) {
			defer c.Close()
			peerCh, oErr := OpenEndpoint(ctx, peerEp, stdin, stdout, 5*time.Second)
			if oErr != nil {
				return
			}
			defer peerCh.Close()

			s := Splice(ctx, netConnChannel{Conn: c}, peerCh, opts)
			statsMu.Lock()
			total.LeftToRightBytes += s.LeftToRightBytes
			total.RightToLeftBytes += s.RightToLeftBytes
			total.SessionsHandled++
			statsMu.Unlock()
		}

		if listenEp.Fork {
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				handleOne(c)
			}(conn)
			continue
		}

		handleOne(conn)
		break
	}

	wg.Wait()
	return total, nil
}

func runUDPListener(ctx context.Context, listenEp spec.Endpoint, peerEp spec.Endpoint, stdin io.Reader, stdout io.Writer, opts BridgeOptions) (Stats, error) {
	pc, err := net.ListenPacket("udp", listenEp.AddressString())
	if err != nil {
		return Stats{}, err
	}
	defer pc.Close()
	go func() {
		<-ctx.Done()
		_ = pc.Close()
	}()

	buf := make([]byte, 65535)
	var total Stats
	for {
		n, clientAddr, rErr := pc.ReadFrom(buf)
		if rErr != nil {
			return total, nil
		}
		peerCh, oErr := OpenEndpoint(ctx, peerEp, stdin, stdout, 3*time.Second)
		if oErr != nil {
			return total, oErr
		}
		w, _ := peerCh.Write(buf[:n])
		total.LeftToRightBytes += uint64(w)
		total.SessionsHandled++

		_ = peerCh.CloseWrite()
		replyBuf := make([]byte, 65535)
		rn, _ := peerCh.Read(replyBuf)
		if rn > 0 {
			_, _ = pc.WriteTo(replyBuf[:rn], clientAddr)
			total.RightToLeftBytes += uint64(rn)
		}
		_ = peerCh.Close()
		if !listenEp.Fork {
			return total, nil
		}
	}
}

// FormatTraceBlock formats a socat -x style directional hex + ASCII frame header and rows.
func FormatTraceBlock(tag string, data []byte) string {
	var out bytes.Buffer
	fmt.Fprintf(&out, "%s %s length=%d\n", tag, time.Now().UTC().Format("15:04:05.000"), len(data))
	for off := 0; off < len(data); off += 16 {
		end := off + 16
		if end > len(data) {
			end = len(data)
		}
		row := data[off:end]
		fmt.Fprintf(&out, " %04x  ", off)
		for i := 0; i < 16; i++ {
			if i < len(row) {
				fmt.Fprintf(&out, "%02x ", row[i])
			} else {
				out.WriteString("   ")
			}
		}
		out.WriteString(" ")
		for _, b := range row {
			if b >= 32 && b <= 126 {
				out.WriteByte(b)
			} else {
				out.WriteByte('.')
			}
		}
		out.WriteByte('\n')
	}
	return out.String()
}
