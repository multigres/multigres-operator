//go:build e2e

// Command postgresproxy relays PostgreSQL TLS through a fixed backend for the
// operator E2E tests. It can also run the certificate-verifying SQL probe.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"os"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Exit status 75 (temporary failure) tells the test the probe never reached TLS.
const probeUnavailableExitCode = 75

var errProbeUnavailable = errors.New("probe did not reach gateway TLS startup")

func main() {
	listen := flag.String("listen", "", "proxy listen address")
	backend := flag.String("backend", "", "PostgreSQL Service address to forward to")
	var options queryOptions
	flag.StringVar(&options.address, "address", "", "proxy or gateway address for the SQL probe")
	flag.StringVar(
		&options.hostname,
		"hostname",
		"",
		"gateway certificate hostname for the SQL probe",
	)
	flag.StringVar(&options.alpn, "alpn", "", "ALPN protocol offered by the probe")
	flag.BoolVar(&options.direct, "direct", false, "start TLS without sending an SSLRequest")
	flag.BoolVar(&options.write, "write", false, "write a row before reading it")
	flag.BoolVar(
		&options.reject,
		"reject",
		false,
		"require the connection to be rejected at startup",
	)
	flag.Parse()

	var err error
	if *backend != "" {
		err = serve(*listen, *backend)
	} else {
		err = query(options)
	}
	if errors.Is(err, errProbeUnavailable) {
		log.Print(err)
		os.Exit(probeUnavailableExitCode)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func serve(listen, backend string) error {
	addr, err := net.ResolveTCPAddr("tcp4", listen)
	if err != nil {
		return err
	}
	server, err := net.ListenTCP("tcp4", addr)
	if err != nil {
		return err
	}
	defer func() { _ = server.Close() }()
	for {
		client, err := server.AcceptTCP()
		if err != nil {
			return err
		}
		go func() {
			defer func() { _ = client.Close() }()
			if err := relay(client, backend); err != nil {
				log.Printf("proxy relay: %v", err)
			}
		}()
	}
}

func relay(client *net.TCPConn, backend string) error {
	deadline := time.Now().Add(30 * time.Second)
	if err := client.SetDeadline(deadline); err != nil {
		return err
	}
	var request [8]byte
	if _, err := io.ReadFull(client, request[:]); err != nil {
		return err
	}
	const sslRequest = 80877103
	if binary.BigEndian.Uint32(request[:4]) != 8 ||
		binary.BigEndian.Uint32(request[4:]) != sslRequest {
		return errors.New("expected a PostgreSQL SSLRequest")
	}
	conn, err := net.DialTimeout("tcp4", backend, 5*time.Second)
	if err != nil {
		return err
	}
	upstream := conn.(*net.TCPConn)
	defer func() { _ = upstream.Close() }()
	if err := upstream.SetDeadline(deadline); err != nil {
		return err
	}

	// PROXY v2 signature, PROXY/TCP4 command and 12-byte address block.
	header := []byte("\r\n\r\n\x00\r\nQUIT\n\x21\x11\x00\x0c")
	src := client.RemoteAddr().(*net.TCPAddr).AddrPort()
	dst := client.LocalAddr().(*net.TCPAddr).AddrPort()
	srcAddr, dstAddr := src.Addr().Unmap(), dst.Addr().Unmap()
	if !srcAddr.Is4() || !dstAddr.Is4() {
		return fmt.Errorf("test relay requires IPv4 addresses, got %s and %s", src, dst)
	}
	srcIP, dstIP := srcAddr.As4(), dstAddr.As4()
	header = append(header, srcIP[:]...)
	header = append(header, dstIP[:]...)
	header = binary.BigEndian.AppendUint16(header, src.Port())
	header = binary.BigEndian.AppendUint16(header, dst.Port())
	if _, err := upstream.Write(header); err != nil {
		return err
	}
	// Acknowledge only after reaching the gateway and sending the header.
	if _, err := client.Write([]byte{'S'}); err != nil {
		return err
	}

	// The deadline covers relay setup. The TLS stream and SQL session can
	// continue after it expires.
	if err := client.SetDeadline(time.Time{}); err != nil {
		return err
	}
	if err := upstream.SetDeadline(time.Time{}); err != nil {
		return err
	}
	forwarded := make(chan struct{})
	go func() {
		defer close(forwarded)
		_, _ = io.Copy(upstream, client)
		_ = upstream.CloseWrite()
	}()
	_, err = io.Copy(client, upstream)
	_ = client.Close()
	<-forwarded
	return err
}

type queryOptions struct {
	address, hostname, alpn string
	direct, write, reject   bool
}

func query(options queryOptions) error {
	ca, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return errors.New("gateway certificate CA is missing")
	}
	uri := url.URL{
		Scheme: "postgresql", Host: options.address, Path: "/postgres",
		User:     url.UserPassword("postgres", os.Getenv("PGPASSWORD")),
		RawQuery: "sslmode=verify-full&sslnegotiation=postgres",
	}
	cfg, err := pgx.ParseConfig(uri.String())
	if err != nil {
		return err
	}
	cfg.TLSConfig.ServerName = options.hostname
	cfg.TLSConfig.RootCAs = roots
	cfg.TLSConfig.NextProtos = nil
	if options.direct {
		cfg.SSLNegotiation = "direct"
	}
	if options.alpn != "" {
		cfg.TLSConfig.NextProtos = []string{options.alpn}
	}
	cfg.Fallbacks = nil
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	// pgx calls this after TCP connect and, for relayed probes, after the
	// relay acknowledges SSLRequest. Earlier failures do not prove rejection.
	// Return the connection on error so pgx can close it.
	var reachedTLS bool
	cfg.AfterNetConnect = func(ctx context.Context, _ *pgconn.Config, conn net.Conn) (net.Conn, error) {
		secured, ok := conn.(*tls.Conn)
		if !ok {
			return conn, errors.New("expected a TLS connection")
		}
		reachedTLS = true
		if err := secured.HandshakeContext(ctx); err != nil {
			return conn, err
		}
		state := secured.ConnectionState()
		if len(state.VerifiedChains) == 0 || state.NegotiatedProtocol != options.alpn {
			return conn, fmt.Errorf(
				"expected verified TLS with ALPN %q, got %q",
				options.alpn,
				state.NegotiatedProtocol,
			)
		}
		return secured, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		if options.reject && !reachedTLS {
			return fmt.Errorf("%w: %w", errProbeUnavailable, err)
		}
		if options.reject && startupRejected(err, options.direct) {
			fmt.Printf("connection rejected during startup: %v\n", err)
			return nil
		}
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	if options.reject {
		return errors.New("gateway accepted a connection that should be rejected")
	}

	if options.write {
		if _, err := conn.Exec(
			ctx,
			"CREATE TABLE IF NOT EXISTS proxy_probe (id integer PRIMARY KEY, marker text NOT NULL)",
		); err != nil {
			return err
		}
		if _, err := conn.Exec(
			ctx,
			"INSERT INTO proxy_probe VALUES (1, 'through-proxy') ON CONFLICT (id) DO NOTHING",
		); err != nil {
			return err
		}
	}
	var marker, version string
	if err := conn.QueryRow(ctx, "SELECT marker, multigres.version() FROM proxy_probe WHERE id = 1").
		Scan(&marker, &version); err != nil {
		return err
	}
	if marker != "through-proxy" {
		return fmt.Errorf("unexpected marker %q", marker)
	}
	fmt.Printf("verified TLS with ALPN %q and SQL (%s)\n", options.alpn, version)
	return nil
}

// Direct TLS without ALPN returns protocol_violation. Untrusted PROXY
// headers are rejected before TLS, so the relay can only see a close.
func startupRejected(err error, direct bool) bool {
	var diagnostic *pgconn.PgError
	if direct {
		return errors.As(err, &diagnostic) && diagnostic.Code == "08P01"
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}
