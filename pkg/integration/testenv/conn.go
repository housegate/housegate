package testenv

import (
	"context"
	"strings"
	"testing"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate/pkg/auth"
)

// OpenConn opens a clickhouse-go native connection to a proxy, or directly to
// a ClickHouse container, with the credentials and the default database every
// testenv container is started with.
func OpenConn(t *testing.T, proxyAddr string) clickhouse.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{proxyAddr},
		Auth: clickhouse.Auth{
			Database: chDatabase,
			Username: chUser,
			Password: chPassword,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// OpenConnNoDB connects directly to a CH address (not through the proxy)
// without binding a database — used for test setup that creates the
// databases the proxy then routes against. The connection closes at test
// cleanup; cleanups registered after this call (e.g. DROPs on it) run first.
func OpenConnNoDB(t *testing.T, chAddr string) clickhouse.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{chAddr},
		Auth: clickhouse.Auth{
			Username: chUser,
			Password: chPassword,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open (no DB): %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// OpenSignedConn opens a clickhouse-go connection whose every query is
// JWS-signed by the given signer. SignedConn signs the query text and
// sends the token in the query setting the auth plugin reads.
func OpenSignedConn(t *testing.T, proxyAddr string, signer *auth.RelaySigner) clickhouse.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{proxyAddr},
		Auth: clickhouse.Auth{
			Database: chDatabase,
			Username: chUser,
			Password: chPassword,
		},
		Protocol: clickhouse.Native,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open (signed): %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return SignedConn(conn, signer.SignToken)
}

// OpenSignedConnPinnedDB is OpenSignedConn held to a single backing
// connection, so session state (USE/SET) persists across statements, with an
// explicit hello.Database — useful for tests that need the proxy to see a
// specific database in the hello (forward.Plugin's OnHello pivot,
// session-state physical-database rewrite tests).
func OpenSignedConnPinnedDB(t *testing.T, proxyAddr string, signer *auth.RelaySigner, database string) clickhouse.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{proxyAddr},
		Auth: clickhouse.Auth{
			Database: database,
			Username: chUser,
			Password: chPassword,
		},
		Protocol:     clickhouse.Native,
		MaxOpenConns: 1,
	})
	if err != nil {
		t.Fatalf("clickhouse.Open (signed + pinned): %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return SignedConn(conn, signer.SignToken)
}

// MustExec runs sql on conn and fails the test on an error.
func MustExec(t *testing.T, conn clickhouse.Conn, sql string) {
	t.Helper()
	if err := conn.Exec(context.Background(), sql); err != nil {
		t.Fatalf("Exec %q: %v", sql, err)
	}
}

// UniqueTable returns a ClickHouse table name derived from the test's name.
func UniqueTable(t *testing.T) string {
	t.Helper()
	// t.Name() may include `/` for subtests; ClickHouse identifiers
	// don't like that. Just strip non-alphanumerics — the result is
	// still unique per test because Name() is.
	r := strings.NewReplacer("/", "_", ".", "_", "-", "_")
	return "t_" + r.Replace(t.Name())
}
