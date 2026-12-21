// Package querysettings refuses, before forwarding, the native-protocol
// Query-packet settings that the rewriter engines refuse in SQL (spec
// 2026-09-26 §9.7, R5 and §13 round 2). Query-packet settings never pass
// through the rewriter, so without this check a client could send
// enable_analyzer = 0 or enable_global_with_statement = 0 and change what a
// name the rewriter already trusted binds to.
//
// The check has no observe mode (plan D6). A refusal is an ordinary plugin
// error: the relay answers it with an Exception (code 403) and drains the
// rejected query's input, so the session stays usable for the next query.
// Every refusal is logged at warn level with the setting, connection, account
// and user, and counted in clickhouse_proxy_query_settings_rejections_total.
//
// A pre-54429 Query packet carries its settings in the old UInt64 format.
// Its decoding is not proven against a hostile client, so any old-format
// setting is refused on a governed session, whatever its name or value; only
// very old clients use that format.
//
// The plugin is wired with the table-reference guard on every server that
// forwards to ClickHouse, rewriter or not. A router-only server given a
// host-injected rewriter wires neither: its sessions are forwarded to a peer
// whose own chain runs this check (accepted gap).
package querysettings

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/housegate/housegate/pkg/chproto"
	"github.com/housegate/housegate/pkg/log"
	"github.com/housegate/housegate/pkg/plugin"
)

// Counter labels beyond the fixed refused names, which keep the label set
// bounded: a refused name outside the fixed list can only be a _dialect
// suffix or a dynamic_disk_allow_ prefix match, and an old-format setting can
// carry any name.
const (
	labelOtherDialect = "other_dialect"
	labelDynamicDisk  = "dynamic_disk_allow"
	labelOldFormat    = "old_format"
	dynamicDiskPrefix = "dynamic_disk_allow_"
)

// Log reasons.
const (
	reasonRefusedSetting = "refused_setting"
	reasonOldFormat      = "old_format_settings"
)

var rejections = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "clickhouse_proxy_query_settings_rejections_total",
	Help: "Queries refused for a setting in the native-protocol Query packet, by setting (fixed refused names, other_dialect, dynamic_disk_allow, old_format).",
}, []string{"setting"})

func init() { prometheus.MustRegister(rejections) }

// rejectionLabel maps a refused setting name to its bounded counter label:
// the lowercased name when it is a fixed refused name, dynamic_disk_allow for
// the dynamic_disk_allow_ prefix rule, otherwise other_dialect (the only other
// way a name is refused).
func rejectionLabel(name string) string {
	lower := strings.ToLower(name)
	if refusedWhateverTheValue[lower] || analyzerSettings[lower] {
		return lower
	}
	if strings.HasPrefix(lower, dynamicDiskPrefix) {
		return labelDynamicDisk
	}
	return labelOtherDialect
}

// refusedWhateverTheValue mirrors rewriter-go v0.16.0
// internal/engine/settings.go:46-66 (sqlBearingSettings) and rewriter-grpc
// v0.16.0 src/handlers/table_reference.cc:1332-1354 (sqlBearingSetting):
// settings whose value is SQL evaluated against tables, the dialect switches,
// the name-binding settings, the old analyzer's name resolution, and the
// settings a ClickHouse 26.8 server honours (rewriter-go and
// rewriter-grpc after their ClickHouse 26.8 hardening). Keep the three lists equal; the
// integration suite checks them against the engine.
// allow_deprecated_syntax_for_merge_tree is deliberately absent (spec §13).
var refusedWhateverTheValue = map[string]bool{
	"additional_table_filters":            true,
	"additional_result_filter":            true,
	"parallel_replicas_custom_key":        true,
	"dialect":                             true,
	"polyglot_dialect":                    true,
	"allow_experimental_polyglot_dialect": true,
	"allow_experimental_prql_dialect":     true,
	"allow_experimental_kusto_dialect":    true,
	"enable_global_with_statement":        true,
	"compatibility":                       true,
	"implicit_table_at_top_level":         true,
	"promql_table":                        true,
	"promql_database":                     true,
	"legacy_column_name_of_tuple_literal": true,
	"profile":                             true,
	// ClickHouse 26.8. select / filter / order / sort are SQL text the server
	// parses and wraps around the query, outside the rewriter's view;
	// database sets the current database like USE; the format overrides
	// change how an INSERT's inline data or the result is read or written;
	// asterisk_include_virtual_columns puts the physical _database into
	// SELECT *; the cloud-credential and dynamic-disk switches (the
	// dynamic_disk_allow_ prefix, Refused) hand the server's own credentials
	// to s3() / disk(); url_base / s3_base relocate a relative url() / s3()
	// target; the analyzer compatibility switches and view inlining change
	// what a name binds; enable_streaming_queries admits the STREAM table
	// expression; the AI functions' default credentials name a server named
	// collection.
	"select":                           true,
	"filter":                           true,
	"order":                            true,
	"sort":                             true,
	"database":                         true,
	"format":                           true,
	"input_format":                     true,
	"output_format":                    true,
	"default_format":                   true,
	"asterisk_include_virtual_columns": true,
	"s3_allow_server_credentials_in_user_queries": true,
	"url_base": true,
	"s3_base":  true,
	"analyzer_compatibility_allow_cte_redefinition":              true,
	"analyzer_compatibility_prefer_alias_over_subcolumn":         true,
	"analyzer_compatibility_multiple_joins_qualify_column_names": true,
	"analyzer_inline_views":                                      true,
	"enable_streaming_queries":                                   true,
	// Makes the server parse a statement-level SETTINGS clause after an
	// INSERT's FORMAT name, where the engines read inline data.
	"allow_settings_after_format_in_insert":     true,
	"ai_function_text_default_credentials":      true,
	"ai_function_embedding_default_credentials": true,
}

// analyzerSettings mirrors rewriter-go internal/engine/settings.go:71-74 and
// rewriter-grpc table_reference.cc:1358-1361 (isAnalyzerSetting): the
// analyzer switch and its alias, refused unless the value keeps the new
// analyzer on.
var analyzerSettings = map[string]bool{
	"enable_analyzer":             true,
	"allow_experimental_analyzer": true,
}

// Refused reports whether a Query-packet setting is refused: a listed name,
// any name ending in _dialect or starting with dynamic_disk_allow_, whatever
// the value (names compared
// case-insensitively, a deliberate over-match like the engines', rewriter-go
// settings.go:122-125); or an analyzer switch whose value is not a closed true
// spelling (settings.go:98-100, SettingRefused). Names arrive decoded from the
// packet, so R5's escaped-spelling rule has nothing to apply to here.
func Refused(name, value string) bool {
	lower := strings.ToLower(name)
	if refusedWhateverTheValue[lower] || strings.HasSuffix(lower, "_dialect") || strings.HasPrefix(lower, dynamicDiskPrefix) {
		return true
	}
	return analyzerSettings[lower] && !trueSpelling(value)
}

// trueSpelling mirrors rewriter-go TrueLiteralSpelling
// (internal/engine/settings.go:87-93): 1, true, '1', 'true', any case. Every
// other spelling ClickHouse also reads as true is refused, and the value is
// compared verbatim (no trimming, no unquoting).
//
// Measured 2026-10-01 against ClickHouse 25.8.28 and 26.7.5 (raw capture of
// the Query packet): clickhouse-go v2.47 sends a non-custom value with the
// Important flag as fmt.Sprint (1, true, false) and a CustomSetting with the
// Custom flag as a quoted Field dump ('1'); clickhouse-client 26.7 sends
// --enable_analyzer=TRUE (and a SETTINGS clause it parsed) under the alias
// allow_experimental_analyzer, Important, normalised to 1 / 0, and expands
// --compatibility=21.1 into compatibility, enable_global_with_statement = 0,
// legacy_column_name_of_tuple_literal = 1 and allow_experimental_analyzer = 0.
// Every admitted spelling either sets the analyzer on or fails the query
// (code 467 for a quoted non-custom value); none turns it off.
func trueSpelling(value string) bool {
	switch strings.ToLower(value) {
	case "1", "true", "'1'", "'true'":
		return true
	}
	return false
}

// RefusedNames returns the fixed refused names, analyzer switches included,
// sorted. The _dialect suffix and dynamic_disk_allow_ prefix rules are not
// enumerable and are not listed.
func RefusedNames() []string {
	out := make([]string, 0, len(refusedWhateverTheValue)+len(analyzerSettings))
	for name := range refusedWhateverTheValue {
		out = append(out, name)
	}
	for name := range analyzerSettings {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Plugin refuses a query whose Query packet carries a refused setting.
type Plugin struct{}

// OnQuery checks every Query-packet setting and names the first refused one;
// any pre-54429 (old-format) setting is refused. Maintenance and
// platform-operator sessions bypass the rewriter and therefore this check;
// every other session the chain hands it (ordinary, driver, origin-side
// forwarding, forwarded-from-peer) is checked.
//
// The one exception is a database setting naming the session's current
// logical database: it is removed and the query goes on (see
// namesSessionDatabase).
func (*Plugin) OnQuery(ctx context.Context, qctx *plugin.QueryContext) error {
	if qctx == nil || qctx.Query == nil {
		return nil
	}
	logical := ""
	if qctx.Session != nil {
		snap := qctx.Session.State().Snapshot()
		if snap.Maintenance || snap.PlatformOperator {
			return nil
		}
		logical = snap.LogicalDatabase
	}
	var kept []chproto.Setting
	dropped := false
	for _, s := range qctx.Query.Settings {
		if namesSessionDatabase(s, logical) {
			dropped = true
			continue
		}
		if Refused(s.Key, s.Value) {
			return refuse(ctx, qctx, s.Key, rejectionLabel(s.Key), reasonRefusedSetting)
		}
		kept = append(kept, s)
	}
	if len(qctx.Query.OldSettings) > 0 {
		return refuse(ctx, qctx, qctx.Query.OldSettings[0].Key, labelOldFormat, reasonOldFormat)
	}
	if dropped {
		qctx.Query.Settings = kept
	}
	return nil
}

// namesSessionDatabase reports whether s is the database setting with the
// session's current logical database as its value. clickhouse-client 26.8
// copies --database (or a configured database) into that setting on every
// query and follows each interactive USE, so it names the database HouseGate
// already holds the session in: the upstream session's current database is
// that name's mapping (set at Hello, moved by the rewritten USE). Forwarding
// the logical name would point a 26.8 backend at it unmapped, so the setting
// is removed; any other value would move the session where the rewriter does
// not look and is refused. The name is matched exactly (ClickHouse setting
// names are case-sensitive, so another spelling is refused by Refused), and
// the value is the plain string a known setting is sent as, or the quoted
// Field dump of a custom one.
func namesSessionDatabase(s chproto.Setting, logical string) bool {
	if s.Key != "database" || logical == "" {
		return false
	}
	if s.Value == logical {
		return true
	}
	return s.Custom && !strings.ContainsAny(logical, `'\`) && s.Value == "'"+logical+"'"
}

// refuse counts and logs a refusal and returns the client-facing error.
func refuse(ctx context.Context, qctx *plugin.QueryContext, name, label, reason string) error {
	rejections.WithLabelValues(label).Inc()
	kv := []any{"setting", name, "reason", reason, "query_id", qctx.Query.ID}
	if qctx.Session != nil {
		snap := qctx.Session.State().Snapshot()
		kv = append(kv, "conn", qctx.Session.ID(), "account", snap.Identity.UserID, "user", snap.AuthenticatedUser)
	}
	_, logger := log.FromContext(ctx)
	logger.Warnw("query refused: native-protocol query setting is not accepted", kv...)
	return fmt.Errorf("table setting %s is not accepted (native-protocol query setting)", name)
}

// RunOnPeerTrust skips remote() loopback peer sessions, whose SQL the origin
// rewrote; the chain's IsForwardedFromPeer override still runs the check on
// forwarded-from-peer sessions, whose SQL this host's engine governs.
func (*Plugin) RunOnPeerTrust() bool { return false }

// RunOnForward checks at the origin too, before a session pivots to a peer,
// so an older receiving host cannot let a refused setting through.
func (*Plugin) RunOnForward() bool { return true }

// RejectUndecodableQuery fails closed: undecodable settings cannot be checked.
func (*Plugin) RejectUndecodableQuery() bool { return true }

var (
	_ plugin.QueryPlugin             = (*Plugin)(nil)
	_ plugin.StrictQueryDecodePlugin = (*Plugin)(nil)
	_ plugin.ForwardAware            = (*Plugin)(nil)
	_ plugin.PeerTrustAware          = (*Plugin)(nil)
)
