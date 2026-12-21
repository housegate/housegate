package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate/pkg/integration/testenv"
)

// nativeTypesColumns are column types whose Native layout the proxy has to
// walk to find the end of a Data block, in both directions: values with
// lengths, offsets, dictionaries, discriminators and a structure of their
// own.
const nativeTypesColumns = `
	id UInt32,
	s String,
	fs FixedString(4),
	n Nullable(String),
	a Array(String),
	aa Array(Array(UInt8)),
	m Map(String, UInt64),
	t Tuple(a String, b UInt8),
	lc LowCardinality(String),
	lcn LowCardinality(Nullable(String)),
	alc Array(LowCardinality(String)),
	d Decimal(38, 10),
	dt DateTime64(3, 'UTC'),
	u UUID,
	ip IPv6,
	e Enum8('x' = 1, 'y' = 2),
	v Variant(String, UInt64),
	dy Dynamic,
	j JSON,
	jt JSON(a.b UInt32, SKIP c)`

// TestProxyFramesNativeTypesBothWays inserts a compressed block of every such
// type through the proxy with the Go driver and reads the rows back, on one
// session: the temporary table is gone if the proxy gave up framing a packet
// and closed, or relayed a result opaquely and refused the next query.
func TestProxyFramesNativeTypesBothWays(t *testing.T) {
	proxy := testenv.StartServerProxy(t, chEnv.Addr)
	for _, method := range []clickhouse.CompressionMethod{clickhouse.CompressionNone, clickhouse.CompressionLZ4, clickhouse.CompressionZSTD} {
		t.Run(method.String(), func(t *testing.T) {
			options := &clickhouse.Options{
				Addr:         []string{proxy.Addr},
				Auth:         clickhouse.Auth{Database: chEnv.Database, Username: chEnv.User, Password: chEnv.Password},
				Protocol:     clickhouse.Native,
				MaxOpenConns: 1,
				MaxIdleConns: 1,
			}
			if method != clickhouse.CompressionNone {
				options.Compression = &clickhouse.Compression{Method: method}
			}
			conn, err := clickhouse.Open(options)
			if err != nil {
				t.Fatalf("clickhouse.Open: %v", err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			if err := conn.Exec(ctx, "CREATE TEMPORARY TABLE hg_native_types ("+nativeTypesColumns+")"); err != nil {
				t.Fatalf("create: %v", err)
			}
			const rows = 500
			batch, err := conn.PrepareBatch(ctx, "INSERT INTO hg_native_types")
			if err != nil {
				t.Fatalf("prepare batch: %v", err)
			}
			for i := 0; i < rows; i++ {
				var nullable *string
				arrays := [][]uint8{}
				variant := any(uint64(i))
				dynamic := any(fmt.Sprintf("row %d", i))
				if i%3 == 0 {
					text := strings.Repeat("n", i%50)
					nullable, arrays, variant, dynamic = &text, [][]uint8{{1, 2}, {}}, "text", int64(i)
				}
				err := batch.Append(
					uint32(i), strings.Repeat("s", i%200), "abcd", nullable,
					[]string{"a", fmt.Sprint(i)}, arrays, map[string]uint64{"k": uint64(i)},
					[]any{"t", uint8(i % 7)}, fmt.Sprint("lc", i%5), nullable, []string{"x", "y"}[:i%3],
					"1.25", time.Unix(int64(1700000000+i), 0).UTC(), "123e4567-e89b-12d3-a456-426614174000",
					"2001:db8::1", "x", variant, dynamic,
					map[string]any{"a": int64(i), "b": map[string]any{"c": []string{"z"}}},
					map[string]any{"a": map[string]any{"b": uint32(i)}, "free": fmt.Sprint(i)},
				)
				if err != nil {
					t.Fatalf("append row %d: %v", i, err)
				}
			}
			if err := batch.Send(); err != nil {
				t.Fatalf("send batch: %v", err)
			}

			result, err := conn.Query(ctx, "SELECT * FROM hg_native_types ORDER BY id")
			if err != nil {
				t.Fatalf("select: %v", err)
			}
			got := 0
			for result.Next() {
				got++
			}
			if err := result.Err(); err != nil {
				t.Fatalf("read rows: %v", err)
			}
			_ = result.Close()
			if got != rows {
				t.Fatalf("read %d rows, want %d", got, rows)
			}

			// Types only a server writes, on the same session.
			for _, query := range []string{
				"SELECT [(toUInt8(1), 'a')]::Nested(x UInt8, y String), (1.5, 2.5)::Point, [(1., 2.), (3., 4.)]::Ring, [[(1., 2.)]]::Polygon, [[[(1., 2.)]]]::MultiPolygon",
				"SELECT NULL, [], [NULL], toIntervalDay(number), toDecimal32(1, 2), toDecimal64(1, 2), toDecimal256(1, 2) FROM numbers(3)",
				"SELECT sumSimpleState(number), toLowCardinality(toString(number % 3)), CAST(number AS Variant(UInt64, String)), CAST(toString(number) AS Dynamic) FROM numbers(1000) GROUP BY number",
				"SELECT emptyArrayString()::Array(LowCardinality(String)) FROM numbers(10)",
			} {
				rows, err := conn.Query(ctx, query)
				if err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				for rows.Next() {
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				_ = rows.Close()
			}

			var count uint64
			if err := conn.QueryRow(ctx, "SELECT count() FROM hg_native_types").Scan(&count); err != nil {
				t.Fatalf("the session did not survive: %v", err)
			}
			if count != rows {
				t.Fatalf("count = %d, want %d", count, rows)
			}
		})
	}
}

// TestCLI_NativeTypesRoundtrip does the same with the official client, whose
// layout of Variant, Dynamic and JSON values is its own.
func TestCLI_NativeTypesRoundtrip(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	out, err := testenv.RunCLICompressedMultiquery(t, bin, proxy.Addr, chEnv.Database,
		"CREATE TEMPORARY TABLE hg_cli_types (id UInt32, a Array(String), m Map(String, UInt64), lc LowCardinality(Nullable(String)), t Tuple(a String, b Array(UInt8)), v Variant(String, UInt64), d Dynamic, j JSON);"+
			` INSERT INTO hg_cli_types VALUES (1, ['a', 'b'], {'k': 1}, 'x', ('t', [1, 2]), 'text', [1, 2], '{"a": 1, "b": {"c": "x"}}'), (2, [], {}, NULL, ('', []), 7, NULL, '{}');`+
			" SELECT * FROM hg_cli_types ORDER BY id FORMAT Null;"+
			" SELECT count() FROM hg_cli_types")
	if err != nil {
		t.Fatalf("typed round trip via CLI: %v\nout: %q", err, out)
	}
	if !strings.HasSuffix(out, "2") {
		t.Fatalf("typed round trip via CLI: out = %q, want the count 2 from the same session", out)
	}
}
