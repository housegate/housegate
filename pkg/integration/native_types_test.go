package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/housegate/housegate/pkg/chproto"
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
	v Variant(String, UInt64)`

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
				if i%3 == 0 {
					text := strings.Repeat("n", i%50)
					nullable, arrays, variant = &text, [][]uint8{{1, 2}, {}}, "text"
				}
				err := batch.Append(
					uint32(i), strings.Repeat("s", i%200), "abcd", nullable,
					[]string{"a", fmt.Sprint(i)}, arrays, map[string]uint64{"k": uint64(i)},
					[]any{"t", uint8(i % 7)}, fmt.Sprint("lc", i%5), nullable, []string{"x", "y"}[:i%3],
					"1.25", time.Unix(int64(1700000000+i), 0).UTC(), "123e4567-e89b-12d3-a456-426614174000",
					"2001:db8::1", "x", variant,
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
				"SELECT sumSimpleState(number), toLowCardinality(toString(number % 3)), CAST(number AS Variant(UInt64, String)) FROM numbers(1000) GROUP BY number",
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

// TestCLI_NativeTypesRoundtrip does the same with the official client.
func TestCLI_NativeTypesRoundtrip(t *testing.T) {
	bin := testenv.ClickHouseCLI(t)
	proxy := testenv.StartServerProxy(t, chEnv.Addr)

	out, err := testenv.RunCLICompressedMultiquery(t, bin, proxy.Addr, chEnv.Database,
		"CREATE TEMPORARY TABLE hg_cli_types (id UInt32, a Array(String), m Map(String, UInt64), lc LowCardinality(Nullable(String)), t Tuple(a String, b Array(UInt8)), v Variant(String, UInt64));"+
			" INSERT INTO hg_cli_types VALUES (1, ['a', 'b'], {'k': 1}, 'x', ('t', [1, 2]), 'text'), (2, [], {}, NULL, ('', []), 7);"+
			" SELECT * FROM hg_cli_types ORDER BY id FORMAT Null;"+
			" SELECT count() FROM hg_cli_types")
	if err != nil {
		t.Fatalf("typed round trip via CLI: %v\nout: %q", err, out)
	}
	if !strings.HasSuffix(out, "2") {
		t.Fatalf("typed round trip via CLI: out = %q, want the count 2 from the same session", out)
	}
}

// printedTypes are type names as a ClickHouse server prints them, one for
// every form whose values the proxy walks.
var printedTypes = []string{
	"UInt8", "UInt64", "UInt256", "Int8", "Int128", "Float32", "Float64", "Bool", "String", "UUID", "IPv4", "IPv6",
	"Date", "Date32", "Nothing", "DateTime", "DateTime('UTC')", "DateTime('America/Argentina/Buenos_Aires')",
	"DateTime64(0)", "DateTime64(3)", "DateTime64(9, 'Asia/Tokyo')",
	"Decimal(9, 2)", "Decimal(18, 0)", "Decimal(38, 38)", "Decimal(76, 20)", "FixedString(1)", "FixedString(4096)",
	"Enum8('a' = 1)", "Enum8('a' = -1, 'b, (c)' = 2, 'd\\'e' = 3)", "Enum16('x y' = 1000, '\u65e5\u672c' = 2000)",
	"IntervalSecond", "IntervalDay", "Point", "Ring", "LineString", "Polygon", "MultiLineString", "MultiPolygon",
	"Nullable(String)", "Nullable(Nothing)", "Array(Nullable(UInt8))", "Array(Array(String))", "Array(Nothing)",
	"LowCardinality(String)", "LowCardinality(Nullable(String))", "LowCardinality(FixedString(3))", "Array(LowCardinality(String))",
	"Map(String, UInt64)", "Map(LowCardinality(String), Array(Nullable(Int32)))",
	"Tuple(UInt8, String)", "Tuple(a UInt8, b String)", "Tuple(`a b` UInt8, `c\\`d` String)", "Tuple(a Tuple(b UInt8, c Array(String)), d Date)",
	"Nested(a UInt8, b String)",
	"SimpleAggregateFunction(sum, UInt64)", "SimpleAggregateFunction(anyLast, Nullable(String))",
	"Variant(String, UInt64)", "Variant(Array(String), Date, UInt8)", "Array(Variant(Int8, UInt8))", "Map(String, Variant(Float64, String))",
	"Variant(DateTime, DateTime64(3), Decimal(9, 2), FixedString(4), Tuple(String, UInt8))", "Tuple(a Variant(Int8, UInt8), b Enum8('x' = 1))",
}

// describeType asks the server how it reads and prints a type name; ok is
// false when the server refuses the name.
func describeType(ctx context.Context, conn clickhouse.Conn, name string) (printed string, ok bool) {
	structure := "c " + name
	quoted := "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(structure) + "'"
	rows, err := conn.Query(ctx, "DESCRIBE TABLE null("+quoted+")")
	if err != nil {
		return "", false
	}
	defer rows.Close()
	var types []string
	for rows.Next() {
		var column, typeName, a, b, c, d, e string
		if err := rows.Scan(&column, &typeName, &a, &b, &c, &d, &e); err != nil || column != "c" {
			return "", false
		}
		types = append(types, typeName)
	}
	if rows.Err() != nil || len(types) != 1 {
		return "", false
	}
	return types[0], true
}

// TestProxyWalksTypeNamesAsTheServerReadsThem holds the names the proxy walks
// to the server's own reading. The proxy forwards a block as the bytes it
// framed, so it may walk a column only under a name that the server reads as
// a type of the same layout. Every listed name must be printed back by the
// server as it is written; and for every name one edit away from a listed
// name that the proxy would still walk, the name the server prints for it
// must be walked too, in the same layout. A name the server refuses is no
// concern: it refuses the block as well.
func TestProxyWalksTypeNamesAsTheServerReadsThem(t *testing.T) {
	conn := testenv.OpenConnNoDB(t, chEnv.Addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"allow_suspicious_low_cardinality_types": 1,
		"allow_suspicious_fixed_string_types":    1,
		"allow_experimental_variant_type":        1,
		"allow_suspicious_variant_types":         1,
		"flatten_nested":                         0,
		"print_pretty_type_names":                0,
	}))

	for _, name := range printedTypes {
		if _, walked := chproto.NativeTypeLayout(name); !walked {
			t.Errorf("%q is not walked", name)
		}
		if printed, ok := describeType(ctx, conn, name); !ok || printed != name {
			t.Errorf("%q: the server prints %q (accepted: %v)", name, printed, ok)
		}
	}

	insertions := []string{" ", "\t", "(", ")", ",", "'", "\"", "`", "/", "*", "-", "#", "\\", "0", "1", "a", "Z", "_", "\u00a0"}
	checked := 0
	for _, name := range printedTypes {
		seen := map[string]bool{name: true}
		try := func(mutant string) {
			layout, walked := chproto.NativeTypeLayout(mutant)
			if seen[mutant] || !walked {
				return
			}
			seen[mutant] = true
			checked++
			printed, ok := describeType(ctx, conn, mutant)
			if !ok {
				return
			}
			if serverLayout, walked := chproto.NativeTypeLayout(printed); !walked || serverLayout != layout {
				t.Errorf("the proxy walks %q as %s; the server reads it as %q (%s, walked: %v)", mutant, layout, printed, serverLayout, walked)
			}
		}
		for i := 0; i <= len(name); i++ {
			for _, piece := range insertions {
				try(name[:i] + piece + name[i:])
				if i < len(name) {
					try(name[:i] + piece + name[i+1:])
				}
			}
			if i < len(name) {
				try(name[:i] + name[i+1:])
			}
			// Two elements of a list, the other way round.
			if rest, found := strings.CutPrefix(name[i:], ", "); found && i > 0 {
				if open := strings.LastIndexByte(name[:i], '('); open >= 0 {
					if end := strings.IndexAny(rest, ",)"); end > 0 {
						try(name[:open+1] + rest[:end] + ", " + name[open+1:i] + rest[end:])
					}
				}
			}
		}
	}
	t.Logf("%d names one edit away from a printed name are walked; the server reads each in the same layout or refuses it", checked)
}
