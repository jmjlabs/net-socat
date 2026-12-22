package spec

import (
	"errors"
	"net"
	"strconv"
	"strings"
)

// Kind enumerates supported socat endpoint address types.
type Kind string

// Supported socat address kinds.
const (
	KindStdio         Kind = "STDIO"
	KindTCPConnect    Kind = "TCP"
	KindTCPListen     Kind = "TCP-LISTEN"
	KindUDPConnect    Kind = "UDP"
	KindUDPListen     Kind = "UDP-LISTEN"
	KindUnixConnect   Kind = "UNIX-CONNECT"
	KindUnixListen    Kind = "UNIX-LISTEN"
	KindFile          Kind = "FILE"
)

// Endpoint describes a parsed socat address descriptor and comma-separated options.
type Endpoint struct {
	Raw       string            `json:"raw"`
	Kind      Kind              `json:"kind"`
	Host      string            `json:"host,omitempty"`
	Port      int               `json:"port,omitempty"`
	Path      string            `json:"path,omitempty"`
	Fork      bool              `json:"fork"`
	ReuseAddr bool              `json:"reuseaddr"`
	Create    bool              `json:"create"`
	Append    bool              `json:"append"`
	Truncate  bool              `json:"truncate"`
	BindHost  string            `json:"bind_host,omitempty"`
	Options   map[string]string `json:"options,omitempty"`
}

// AddressString returns the host:port network address for TCP/UDP endpoints.
func (e Endpoint) AddressString() string {
	host := e.Host
	if e.BindHost != "" {
		host = e.BindHost
	}
	if host == "" {
		host = "0.0.0.0"
	}
	return net.JoinHostPort(host, strconv.Itoa(e.Port))
}

// Parse parses a socat address specification such as "TCP-LISTEN:8080,fork,reuseaddr"
// or "TCP:127.0.0.1:9000" or "FILE:/tmp/out.log,create,append".
func Parse(raw string) (Endpoint, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return Endpoint{}, errors.New("empty endpoint specification")
	}
	if trimmed == "-" || strings.EqualFold(trimmed, "STDIO") || strings.EqualFold(trimmed, "STDIN") || strings.EqualFold(trimmed, "STDOUT") {
		return Endpoint{Raw: trimmed, Kind: KindStdio, Options: make(map[string]string)}, nil
	}

	segments := strings.Split(trimmed, ",")
	head := strings.TrimSpace(segments[0])
	opts := make(map[string]string)

	ep := Endpoint{
		Raw:     trimmed,
		Options: opts,
	}

	for _, seg := range segments[1:] {
		item := strings.TrimSpace(seg)
		if item == "" {
			continue
		}
		k := strings.ToLower(item)
		v := "true"
		if eq := strings.IndexByte(item, '='); eq > 0 {
			k = strings.ToLower(strings.TrimSpace(item[:eq]))
			v = strings.TrimSpace(item[eq+1:])
		}
		opts[k] = v
		switch k {
		case "fork":
			ep.Fork = v != "false" && v != "0"
		case "reuseaddr":
			ep.ReuseAddr = v != "false" && v != "0"
		case "creat", "create":
			ep.Create = v != "false" && v != "0"
		case "append":
			ep.Append = v != "false" && v != "0"
		case "trunc", "truncate":
			ep.Truncate = v != "false" && v != "0"
		case "bind":
			ep.BindHost = v
		}
	}

	colon := strings.IndexByte(head, ':')
	if colon <= 0 {
		return Endpoint{}, errors.New("address specification requires TYPE:TARGET format: " + head)
	}

	prefix := strings.ToUpper(strings.TrimSpace(head[:colon]))
	rest := strings.TrimSpace(head[colon+1:])
	if rest == "" {
		return Endpoint{}, errors.New("missing target in endpoint specification: " + head)
	}

	switch prefix {
	case "TCP", "TCP4", "TCP6", "TCP-CONNECT":
		host, port, err := parseHostAndPort(rest)
		if err != nil {
			return Endpoint{}, err
		}
		ep.Kind = KindTCPConnect
		ep.Host = host
		ep.Port = port
	case "TCP-LISTEN", "TCP4-LISTEN", "TCP6-LISTEN":
		port, err := parsePort(rest)
		if err != nil {
			return Endpoint{}, err
		}
		ep.Kind = KindTCPListen
		ep.Port = port
	case "UDP", "UDP4", "UDP6", "UDP-CONNECT", "UDP-SENDTO":
		host, port, err := parseHostAndPort(rest)
		if err != nil {
			return Endpoint{}, err
		}
		ep.Kind = KindUDPConnect
		ep.Host = host
		ep.Port = port
	case "UDP-LISTEN", "UDP4-LISTEN", "UDP-RECVFROM":
		port, err := parsePort(rest)
		if err != nil {
			return Endpoint{}, err
		}
		ep.Kind = KindUDPListen
		ep.Port = port
	case "UNIX", "UNIX-CONNECT", "UNIX-CLIENT":
		ep.Kind = KindUnixConnect
		ep.Path = rest
	case "UNIX-LISTEN":
		ep.Kind = KindUnixListen
		ep.Path = rest
	case "FILE", "OPEN", "GOPEN":
		ep.Kind = KindFile
		ep.Path = rest
	default:
		return Endpoint{}, errors.New("unsupported socat address type: " + prefix)
	}

	return ep, nil
}

func parseHostAndPort(s string) (string, int, error) {
	host, portStr, err := net.SplitHostPort(s)
	if err != nil {
		return "", 0, errors.New("expected host:port target, got " + s)
	}
	if host == "" {
		return "", 0, errors.New("target host must not be empty")
	}
	p, err := parsePort(portStr)
	if err != nil {
		return "", 0, err
	}
	return host, p, nil
}

func parsePort(s string) (int, error) {
	p, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil || p < 0 || p > 65535 {
		return 0, errors.New("invalid port number: " + s)
	}
	return p, nil
}
