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
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	listen := flag.String("listen", "", "proxy listen address")
	backend := flag.String("backend", "", "PostgreSQL Service address to forward to")
	address := flag.String("address", "", "proxy address for the SQL probe")
	hostname := flag.String("hostname", "", "gateway certificate hostname for the SQL probe")
	write := flag.Bool("write", false, "write a row before reading it")
	flag.Parse()

	var err error
	if *backend != "" {
		err = serve(*listen, *backend)
	} else {
		err = query(*address, *hostname, *write)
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
	if _, err := client.Write([]byte{'S'}); err != nil {
		return err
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
	srcIP, dstIP := src.Addr().Unmap().As4(), dst.Addr().Unmap().As4()
	header = append(header, srcIP[:]...)
	header = append(header, dstIP[:]...)
	header = binary.BigEndian.AppendUint16(header, src.Port())
	header = binary.BigEndian.AppendUint16(header, dst.Port())
	if _, err := upstream.Write(header); err != nil {
		return err
	}
	// Forward the original TLS stream after answering SSLRequest locally.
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

func query(address, hostname string, write bool) error {
	ca, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return errors.New("gateway certificate CA is missing")
	}
	uri := url.URL{
		Scheme: "postgresql", Host: address, Path: "/postgres",
		User:     url.UserPassword("postgres", os.Getenv("PGPASSWORD")),
		RawQuery: "sslmode=verify-full&sslnegotiation=postgres",
	}
	cfg, err := pgx.ParseConfig(uri.String())
	if err != nil {
		return err
	}
	cfg.TLSConfig.ServerName = hostname
	cfg.TLSConfig.RootCAs = roots
	cfg.TLSConfig.NextProtos = nil
	cfg.Fallbacks = nil
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	secured, ok := conn.PgConn().Conn().(*tls.Conn)
	if !ok {
		return errors.New("expected a TLS connection")
	}
	state := secured.ConnectionState()
	if len(state.VerifiedChains) == 0 || state.NegotiatedProtocol != "" {
		return errors.New("expected verified TLS without ALPN")
	}

	if write {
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
	fmt.Printf("verified TLS without ALPN and SQL through PROXY v2 (%s)\n", version)
	return nil
}
