package proxy

import (
	"encoding/base64"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	proxyDialer "golang.org/x/net/proxy"
	"h12.io/socks"
)

// dialUpstream opens a CONNECT tunnel to host through the given proxy.
// It is the single protocol implementation shared by request routing,
// pool chains, and tests: HTTP/HTTPS proxies, SOCKS4/4a, and SOCKS5 all
// live behind this one interface.
func dialUpstream(p *models.Proxy, host string, timeout time.Duration) (net.Conn, error) {
	if timeout <= 0 {
		timeout = 90 * time.Second
	}
	if timeout < 30*time.Second {
		timeout = 30 * time.Second
	}

	switch p.Protocol {
	case "socks5":
		return connectViaSocks5(p, host)
	case "socks4", "socks4a":
		return connectViaSocks4(p, host)
	case "http", "https":
		return connectViaHTTPProxy(p, host, timeout)
	default:
		return nil, fmt.Errorf("unsupported proxy protocol for CONNECT: %s", p.Protocol)
	}
}

// proxyCredentials returns a proxy's optional username and password.
func proxyCredentials(p *models.Proxy) (username, password string) {
	if p.Username != nil {
		username = *p.Username
	}
	if p.Password != nil {
		password = *p.Password
	}
	return username, password
}

// socks5DialerFor builds the SOCKS5 dialer shared by HTTP transports and
// CONNECT tunnels.
func socks5DialerFor(p *models.Proxy) (proxyDialer.Dialer, error) {
	username, password := proxyCredentials(p)
	var auth *proxyDialer.Auth
	if username != "" {
		auth = &proxyDialer.Auth{User: username, Password: password}
	}
	return proxyDialer.SOCKS5("tcp", p.Address, auth, proxyDialer.Direct)
}

// socks4ProxyURL builds the URI understood by h12.io/socks. That package's
// parser rejects a URI that has a username without a password, and its SOCKS4
// handshake ignores credentials — so only emit credentials when both are set.
func socks4ProxyURL(p *models.Proxy) string {
	username, password := proxyCredentials(p)
	if username != "" && password != "" {
		return fmt.Sprintf("%s://%s@%s", p.Protocol, url.UserPassword(username, password).String(), p.Address)
	}
	return p.Protocol + "://" + p.Address
}

// connectViaSocks5 dials host through a SOCKS5 proxy.
func connectViaSocks5(p *models.Proxy, host string) (net.Conn, error) {
	dialer, err := socks5DialerFor(p)
	if err != nil {
		return nil, fmt.Errorf("socks5 dialer: %w", err)
	}
	conn, err := dialer.Dial("tcp", host)
	if err != nil {
		return nil, fmt.Errorf("socks5 dial %s via %s: %w", host, p.Address, err)
	}
	return conn, nil
}

// connectViaSocks4 dials host through a SOCKS4/SOCKS4A proxy using the
// h12.io/socks package (the same dialer the HTTP transport path uses).
// Routing socks4 through the x/net SOCKS5 dialer speaks the wrong protocol (AUD-2).
func connectViaSocks4(p *models.Proxy, host string) (net.Conn, error) {
	conn, err := socks.Dial(socks4ProxyURL(p))("tcp", host)
	if err != nil {
		return nil, fmt.Errorf("socks4 dial %s via %s: %w", host, p.Address, err)
	}
	return conn, nil
}

// connectViaHTTPProxy sends a CONNECT request to an HTTP proxy.
func connectViaHTTPProxy(p *models.Proxy, host string, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", p.Address, timeout)
	if err != nil {
		return nil, fmt.Errorf("dial proxy %s: %w", p.Address, err)
	}

	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		conn.Close()
		return nil, fmt.Errorf("set proxy deadline %s: %w", p.Address, err)
	}

	req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n", host, host)
	if username, password := proxyCredentials(p); username != "" {
		encoded := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
		req += "Proxy-Authorization: Basic " + encoded + "\r\n"
	}
	req += "User-Agent: Rota-Proxy/1.0\r\nProxy-Connection: Keep-Alive\r\n\r\n"

	if _, err := conn.Write([]byte(req)); err != nil {
		conn.Close()
		return nil, fmt.Errorf("send CONNECT to %s: %w", p.Address, err)
	}

	line, err := readCONNECTResponse(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("read CONNECT response from %s: %w", p.Address, err)
	}
	if !isConnectSuccess(line) {
		conn.Close()
		return nil, fmt.Errorf("CONNECT to %s rejected: %s", p.Address, strings.TrimSpace(line))
	}

	if err := conn.SetDeadline(time.Time{}); err != nil {
		conn.Close()
		return nil, fmt.Errorf("clear proxy deadline %s: %w", p.Address, err)
	}
	return conn, nil
}

// isConnectSuccess parses a CONNECT status line and requires HTTP 200.
func isConnectSuccess(statusLine string) bool {
	parts := strings.SplitN(strings.TrimSpace(statusLine), " ", 3)
	return len(parts) >= 2 && parts[1] == "200"
}

// readCONNECTResponse reads the upstream proxy's CONNECT reply up to the end of
// the header block (\r\n\r\n) WITHOUT consuming any bytes that belong to the
// tunnelled stream, and returns the status line.
//
// Reading into a large buffer (or via a bufio.Reader) can swallow the first
// bytes of the target server's TLS ServerHello when the proxy pipelines them
// right after the "200 Connection established" response — those bytes then
// never reach the client and the TLS handshake fails (issue #19). Since a
// CONNECT response has no body, the header terminator is a hard boundary, so we
// read one byte at a time until \r\n\r\n and stop exactly there. The response
// is tiny, so the extra syscalls are negligible.
func readCONNECTResponse(conn net.Conn) (string, error) {
	var buf []byte
	b := make([]byte, 1)
	for {
		n, err := conn.Read(b)
		if n > 0 {
			buf = append(buf, b[0])
			if l := len(buf); l >= 4 &&
				buf[l-4] == '\r' && buf[l-3] == '\n' &&
				buf[l-2] == '\r' && buf[l-1] == '\n' {
				break
			}
			if len(buf) > 8192 {
				return "", fmt.Errorf("CONNECT response headers too large")
			}
		}
		if err != nil {
			if len(buf) > 0 {
				break // return what we have; caller validates the status line
			}
			return "", err
		}
	}
	statusLine := string(buf)
	if idx := strings.Index(statusLine, "\r\n"); idx >= 0 {
		statusLine = statusLine[:idx]
	}
	return statusLine, nil
}
