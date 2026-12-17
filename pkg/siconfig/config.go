package siconfig

import (
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/housegate/housegate/pkg/config"
	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/rewriter"
)

const (
	defaultStorageIntegrityMaxPayloadBytes     uint64 = 64 << 20
	defaultStorageIntegrityInlineValuesTimeout        = 10 * time.Second
	defaultStorageIntegrityInlineValuesMaxRows uint64 = 65536

	defaultStorageIntegrityQuotaStatementsPerSecond float64 = 20
	defaultStorageIntegrityQuotaStatementBurst      uint64  = 200
	defaultStorageIntegrityQuotaBytesPerSecond      uint64  = 8 << 20
	defaultStorageIntegrityQuotaByteBurst           uint64  = 256 << 20

	// Physical homes of storage-integrity tables (Spec C D2 naming freeze).
	// pkg/reservedns owns the names.
	StorageIntegrityUnsafeDatabase  = reservedns.UnsafeDatabase
	StorageIntegritySafeDatabase    = reservedns.SafeDatabase
	StorageIntegrityPromoteDatabase = reservedns.PromoteDatabase
)

// StorageIntegrityPhysicalTable maps a logical table id "<db>.<table>" to
// the physical table name used under hg_unsafe / hg_safe / hg_promote --
// the same rule as arbiter-core's snode.CHTableName (Spec C D2). Kept here
// (one line) so housegate does not import arbiter-core.
func StorageIntegrityPhysicalTable(tableID string) string {
	return strings.ReplaceAll(tableID, ".", "__")
}

// SplitStorageIntegrityTableID validates and splits a logical table id using
// the same simple-identifier grammar as the storage-integrity v1 rewriter:
// exactly one dot and [A-Za-z_][A-Za-z0-9_]* on both sides.
func SplitStorageIntegrityTableID(id string) (string, string, bool) {
	parts := strings.Split(id, ".")
	if len(parts) != 2 || !storageIntegritySimpleIdentifier(parts[0]) || !storageIntegritySimpleIdentifier(parts[1]) {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func storageIntegritySimpleIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		alpha := c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
		digit := c >= '0' && c <= '9'
		if !alpha && !(i > 0 && digit) {
			return false
		}
	}
	return true
}

// StorageIntegrityConfig owns HouseGate-local storage-integrity toggles.
type StorageIntegrityConfig struct {
	// Enabled is the explicit storage-integrity switch (spec 2026-09-24 §6).
	// Nil defaults to len(Tables) > 0, so every existing config keeps its
	// meaning. A host that injects simodule.Options.TableState sets it to
	// true explicitly. Read it through IsEnabled.
	Enabled *bool `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	// Tables is the explicit SI membership (Spec G D4): logical
	// "<database>.<table>" ids. Shared by the merge guard (which guards
	// hg_safe.<phys> and hg_unsafe.<phys>), the ingress, and the read
	// rewrite. Renamed from runtime.merge_guard.tables.
	Tables     []string                         `json:"tables"      yaml:"tables"`
	Read       StorageIntegrityReadConfig       `json:"read"        yaml:"read"`
	Ingress    StorageIntegrityIngressConfig    `json:"ingress"     yaml:"ingress"`
	Runtime    StorageIntegrityRuntimeConfig    `json:"runtime"     yaml:"runtime"`
	SafeMerges StorageIntegritySafeMergesConfig `json:"safe_merges" yaml:"safe_merges"`
	Agent      StorageIntegrityAgentConfig      `json:"agent"       yaml:"agent"`
}

// StorageIntegrityReadConfig is the read-surface policy (Spec G D1).
type StorageIntegrityReadConfig struct {
	// DefaultMode is "safe" (default when empty) or "unsafe_latest"; a
	// query may override it with the SQL_x_read_mode setting.
	DefaultMode string `json:"default_mode" yaml:"default_mode"`
}

// StorageIntegrityAgentConfig turns on the agent-mode statement plugin
// (pkg/plugins/sistatement): the agent answers the INSERT sample block from
// the network-state table schema, buffers and hashes the payload, and signs
// the envelope-v2 statement token before forwarding.
type StorageIntegrityAgentConfig struct {
	Enabled bool `json:"enabled" yaml:"enabled"`
	// NetworkID is the Arbiter genesis network id signed into every token.
	// Optional with an RPC network state (or a host-injected one): the agent
	// then discovers it from the indexer hosting each INSERT's database, and a
	// configured value is the fallback when that discovery fails (spec
	// 2026-10-09 §6.4, plan decision P7).
	NetworkID string `json:"network_id" yaml:"network_id"`
	// KeeperShardID must be 0 in v1.
	KeeperShardID uint32 `json:"keeper_shard_id" yaml:"keeper_shard_id"`
	// StateDir holds <account>.seq, the durable client_seq counter, for every
	// network. Optional: empty uses the per-OS default base
	// (config.DefaultAgentStateBase) with one counter per network under
	// <base>/si/<network_id>/<account>/ (plan decision P4). Client lanes
	// live in <state_dir>/<network_id>/<account>/lanes/, or in the
	// per-network default directory's lanes/.
	StateDir string `json:"state_dir" yaml:"state_dir"`
	// Lanes selects client_seq lanes (spec 2026-10-09 D15): "auto" (default)
	// uses a client lane whenever the hosting indexer reports
	// client_lanes_enabled, "off" keeps legacy lane-less ids (the driver
	// sidecar, HOUSEGATE_SI_LANES=off).
	Lanes string `json:"lanes" yaml:"lanes"`
	// MaxInflightPerLane bounds SI statements between reservation and
	// outcome on one client lane (default 16); the legacy lane is unbounded.
	MaxInflightPerLane int `json:"max_inflight_per_lane" yaml:"max_inflight_per_lane"`
	// ReadMode, when set, injects SQL_x_read_mode on SELECTs ("safe" or
	// "unsafe_latest"); empty keeps the server default.
	ReadMode string `json:"read_mode" yaml:"read_mode"`
	// MaxPayloadBytes bounds one buffered INSERT payload (default 64 MiB).
	MaxPayloadBytes uint64 `json:"max_payload_bytes" yaml:"max_payload_bytes"`
	// RequireNetworkState (default true) makes Validate insist on
	// network_state.source; hosts that inject Options.NetworkState set false.
	RequireNetworkState bool `json:"require_network_state" yaml:"require_network_state"`
	// InlineValues turns on the signed inline INSERT ... VALUES lane
	// (spec 2026-09-23). Default off; it requires materialize.enabled.
	InlineValues StorageIntegrityInlineValuesConfig `json:"inline_values" yaml:"inline_values"`
}

// StorageIntegrityInlineValuesConfig is the agent-mode signed inline
// INSERT ... VALUES lane: the agent closes the rows lexically, evaluates them
// once through its own ClickHouse, encodes Native blocks and signs them.
// storage_integrity.agent.max_payload_bytes bounds the encoded payload.
type StorageIntegrityInlineValuesConfig struct {
	Enabled bool `json:"enabled" yaml:"enabled"`
	// EvaluationTimeout caps the helper evaluation query (default 10s, min 1s).
	EvaluationTimeout config.Duration `json:"evaluation_timeout" yaml:"evaluation_timeout"`
	// MaxRows bounds the evaluated row count (default 65536, must be > 0).
	MaxRows uint64 `json:"max_rows" yaml:"max_rows"`
}

// StorageIntegritySafeMergesConfig governs the P1e runtime's merge guard, which
// keeps native merges off the guarded tables through the pinned
// max_bytes_to_merge_at_max_space_in_pool = 0 setting (and no longer through
// SYSTEM STOP MERGES, which also blocks outdated-part cleanup) so the integrity
// layer owns the active part inventory. AllowNativeBackgroundMerges is
// a fail-closed escape hatch: it defaults false, and enabling it is rejected in
// v1 because native background merges would mutate the guarded inventory out
// from under the integrity layer.
type StorageIntegritySafeMergesConfig struct {
	AllowNativeBackgroundMerges bool `json:"allow_native_background_merges" yaml:"allow_native_background_merges"`
}

// StorageIntegrityIngressConfig is the server-side signed admission surface.
// Writes are open to every database writer (spec 2026-10-09 D1/D2):
// AllowedAddresses is optional (empty admits any signer the writer predicate
// admits) and DeniedAddresses refuses a statement whose signer or resolved
// owner is listed. Both are static; a change needs a restart.
type StorageIntegrityIngressConfig struct {
	Enabled          bool            `json:"enabled"           yaml:"enabled"`
	NetworkID        string          `json:"network_id"        yaml:"network_id"`
	AllowedAddresses []string        `json:"allowed_addresses" yaml:"allowed_addresses"`
	DeniedAddresses  []string        `json:"denied_addresses"  yaml:"denied_addresses"`
	MaxTokenAge      config.Duration `json:"max_token_age"     yaml:"max_token_age"`
	RequestTimeout   config.Duration `json:"request_timeout"  yaml:"request_timeout"`
	MaxPayloadBytes  uint64          `json:"max_payload_bytes" yaml:"max_payload_bytes"`
	// AccountQuota bounds the signed writes one account may push through
	// this ingress (default off).
	AccountQuota StorageIntegrityAccountQuotaConfig `json:"account_quota" yaml:"account_quota"`
	// AccountBudgetRetryAfter is the retry hint of the 201 QUOTA_EXCEEDED
	// answering the arbiter's consensus write budget refusal
	// (ACCOUNT_BUDGET_EXCEEDED). The budget refills
	// on L2 blocks of the arbiter's table-registry cursor, which this node
	// cannot convert to seconds, so the hint is fixed. Default 60s; 0 also
	// means 60s.
	AccountBudgetRetryAfter config.Duration `json:"account_budget_retry_after" yaml:"account_budget_retry_after"`
}

// StorageIntegrityAccountQuotaConfig is the ingress's per-account write
// budget: two token buckets per principal (the validated owner, else the
// signer), one of statements and one of payload bytes. Admission reserves
// max_payload_bytes, settled to the real length once input is complete, so
// concurrent statements cannot share a balance. Counters are local to
// this ingress and reset on restart. Mode is off (default), dry_run (count
// would-be refusals in storage_integrity_ingress_account_quota_total, admit
// everything) or enforce (refuse with 201 QUOTA_EXCEEDED, retryable, before
// the payload is read; the client_seq stays unspent).
type StorageIntegrityAccountQuotaConfig struct {
	Mode                string  `json:"mode"                  yaml:"mode"`
	StatementsPerSecond float64 `json:"statements_per_second" yaml:"statements_per_second"`
	StatementBurst      uint64  `json:"statement_burst"       yaml:"statement_burst"`
	BytesPerSecond      uint64  `json:"bytes_per_second"      yaml:"bytes_per_second"`
	// ByteBurst must hold at least one max_payload_bytes statement.
	ByteBurst uint64 `json:"byte_burst" yaml:"byte_burst"`
}

// StorageIntegrityRuntimeConfig turns on HouseGate's built-in P1e runtime
// consumer. It still depends on host-injected ports for the real companion
// topology; the YAML owns only the fail-fast protocol intent.
type StorageIntegrityRuntimeConfig struct {
	Enabled         bool                                      `json:"enabled"           yaml:"enabled"`
	ExpectedSource  string                                    `json:"expected_source"   yaml:"expected_source"`
	JournalDir      string                                    `json:"journal_dir"       yaml:"journal_dir"`
	PayloadSpoolDir string                                    `json:"payload_spool_dir" yaml:"payload_spool_dir"`
	PayloadLease    StorageIntegrityRuntimePayloadLeaseConfig `json:"payload_lease"     yaml:"payload_lease"`
	MergeGuard      StorageIntegrityRuntimeMergeGuardConfig   `json:"merge_guard"       yaml:"merge_guard"`
	Backpressure    StorageIntegrityRuntimeBackpressureConfig `json:"backpressure"      yaml:"backpressure"`
}

type StorageIntegrityRuntimePayloadLeaseConfig struct {
	RefreshInterval config.Duration `json:"refresh_interval" yaml:"refresh_interval"`
	RefreshBefore   config.Duration `json:"refresh_before"   yaml:"refresh_before"`
}

// StorageIntegrityRuntimeMergeGuardConfig tunes the merge guard's reassert
// cadence; the guarded table set is StorageIntegrityConfig.Tables.
type StorageIntegrityRuntimeMergeGuardConfig struct {
	ReassertInterval config.Duration `json:"reassert_interval" yaml:"reassert_interval"`
	// LegacyTables only exists to catch the pre-Spec-G key and turn it into
	// a pointed rename error instead of a silently unguarded deployment.
	LegacyTables []StorageIntegrityRuntimeMergeTableConfig `json:"tables" yaml:"tables"`
}

// StorageIntegrityRuntimeMergeTableConfig identifies one ClickHouse table whose
// active-part inventory is owned by the storage-integrity runtime.
type StorageIntegrityRuntimeMergeTableConfig struct {
	Database string `json:"database" yaml:"database"`
	Table    string `json:"table"    yaml:"table"`
}

// StorageIntegrityRuntimeBackpressureConfig governs the ingress part-count
// throttle. The runtime polls system.parts of the co-located ClickHouse and
// refuses inserts at the soft limit; the hard limit is mirrored by the SNode.
// Both limits stay below the protocol-pinned parts_to_throw_insert setting.
type StorageIntegrityRuntimeBackpressureConfig struct {
	Enabled               bool            `json:"enabled"                  yaml:"enabled"`
	UnsafeDatabase        string          `json:"unsafe_database"          yaml:"unsafe_database"`
	SafeDatabase          string          `json:"safe_database"            yaml:"safe_database"`
	PollInterval          config.Duration `json:"poll_interval"            yaml:"poll_interval"`
	RefreshTimeout        config.Duration `json:"refresh_timeout"          yaml:"refresh_timeout"`
	SnapshotTTL           config.Duration `json:"snapshot_ttl"             yaml:"snapshot_ttl"`
	SoftPartsPerPartition int             `json:"soft_parts_per_partition" yaml:"soft_parts_per_partition"`
	HardPartsPerPartition int             `json:"hard_parts_per_partition" yaml:"hard_parts_per_partition"`
}

const pinnedPartsToThrowInsert = 3000

// Default returns the section of a config.Default().
func Default() StorageIntegrityConfig {
	return StorageIntegrityConfig{
		Ingress: StorageIntegrityIngressConfig{
			Enabled:                 false,
			MaxTokenAge:             config.Duration{Duration: time.Minute},
			RequestTimeout:          config.Duration{Duration: 5 * time.Second},
			MaxPayloadBytes:         defaultStorageIntegrityMaxPayloadBytes,
			AccountBudgetRetryAfter: config.Duration{Duration: time.Minute},
			AccountQuota: StorageIntegrityAccountQuotaConfig{
				Mode:                "off",
				StatementsPerSecond: defaultStorageIntegrityQuotaStatementsPerSecond,
				StatementBurst:      defaultStorageIntegrityQuotaStatementBurst,
				BytesPerSecond:      defaultStorageIntegrityQuotaBytesPerSecond,
				ByteBurst:           defaultStorageIntegrityQuotaByteBurst,
			},
		},
		Runtime: StorageIntegrityRuntimeConfig{
			PayloadLease: StorageIntegrityRuntimePayloadLeaseConfig{
				RefreshInterval: config.Duration{Duration: time.Second},
				RefreshBefore:   config.Duration{Duration: 30 * time.Second},
			},
			MergeGuard: StorageIntegrityRuntimeMergeGuardConfig{
				ReassertInterval: config.Duration{Duration: 30 * time.Second},
			},
			Backpressure: StorageIntegrityRuntimeBackpressureConfig{
				Enabled:               true,
				UnsafeDatabase:        StorageIntegrityUnsafeDatabase,
				SafeDatabase:          StorageIntegritySafeDatabase,
				PollInterval:          config.Duration{Duration: 2 * time.Second},
				RefreshTimeout:        config.Duration{Duration: 2 * time.Second},
				SnapshotTTL:           config.Duration{Duration: 6 * time.Second},
				SoftPartsPerPartition: 2400,
				HardPartsPerPartition: 2950,
			},
		},
		Agent: StorageIntegrityAgentConfig{
			MaxPayloadBytes:     defaultStorageIntegrityMaxPayloadBytes,
			RequireNetworkState: true,
			InlineValues: StorageIntegrityInlineValuesConfig{
				EvaluationTimeout: config.Duration{Duration: defaultStorageIntegrityInlineValuesTimeout},
				MaxRows:           defaultStorageIntegrityInlineValuesMaxRows,
			},
		},
	}
}

// IsEnabled reports the effective storage-integrity switch: the explicit
// value when set, otherwise len(Tables) > 0.
func (c StorageIntegrityConfig) IsEnabled() bool {
	if c.Enabled != nil {
		return *c.Enabled
	}
	return len(c.Tables) > 0
}

func (c StorageIntegrityConfig) validate(mode config.Mode) error {
	var errs []error
	if c.Enabled != nil && !*c.Enabled && len(c.Tables) > 0 {
		errs = append(errs, errors.New("storage_integrity.tables requires storage_integrity.enabled (it is explicitly false)"))
	}
	if c.IsEnabled() && len(c.Tables) == 0 && mode != config.ModeServer {
		errs = append(errs, errors.New("storage_integrity.enabled is server mode only"))
	}
	if c.Agent.Enabled && mode != config.ModeAgent {
		errs = append(errs, errors.New("storage_integrity.agent is agent mode only"))
	}
	if len(c.Runtime.MergeGuard.LegacyTables) > 0 {
		errs = append(errs, errors.New("storage_integrity.runtime.merge_guard.tables was renamed to storage_integrity.tables (list of logical <database>.<table> ids; hg_unsafe/hg_safe physical names are derived)"))
	}
	if len(c.Tables) > 0 && mode != config.ModeServer {
		errs = append(errs, errors.New("storage_integrity.tables is server mode only"))
	}
	seen := make(map[string]bool, len(c.Tables))
	physicalOwners := make(map[string]string, len(c.Tables))
	for i, id := range c.Tables {
		_, _, valid := SplitStorageIntegrityTableID(id)
		if !valid {
			errs = append(errs, fmt.Errorf("storage_integrity.tables[%d] %q must be a logical <database>.<table> id", i, id))
		}
		if seen[id] {
			errs = append(errs, fmt.Errorf("storage_integrity.tables[%d] duplicates %q", i, id))
		}
		seen[id] = true
		if valid {
			physical := StorageIntegrityPhysicalTable(id)
			if previous, ok := physicalOwners[physical]; ok && previous != id {
				errs = append(errs, fmt.Errorf("storage_integrity.tables[%d] %q collides with %q at physical table %q", i, id, previous, physical))
			} else {
				physicalOwners[physical] = id
			}
		}
	}
	errs = append(errs, c.validateDatabaseNames()...)
	if c.Read.DefaultMode != "" {
		mode, err := rewriter.ParseReadMode(c.Read.DefaultMode)
		if err != nil || string(mode) != c.Read.DefaultMode {
			errs = append(errs, fmt.Errorf("storage_integrity.read.default_mode %q must be safe or unsafe_latest", c.Read.DefaultMode))
		}
	}
	if c.Read.DefaultMode != "" && !c.IsEnabled() {
		errs = append(errs, errors.New("storage_integrity.read.default_mode requires storage_integrity.enabled"))
	}
	quotaMode := strings.TrimSpace(c.Ingress.AccountQuota.Mode)
	quotaOn := quotaMode != "" && quotaMode != "off"
	if quotaMode != "" && quotaMode != "off" && quotaMode != "dry_run" && quotaMode != "enforce" {
		errs = append(errs, fmt.Errorf("storage_integrity.ingress.account_quota.mode %q must be off, dry_run or enforce", c.Ingress.AccountQuota.Mode))
		quotaOn = false
	}
	if !c.Ingress.Enabled {
		if quotaOn {
			errs = append(errs, errors.New("storage_integrity.ingress.account_quota.mode requires storage_integrity.ingress.enabled"))
		}
		if c.Runtime.Enabled {
			errs = append(errs, errors.New("storage_integrity.runtime.enabled requires storage_integrity.ingress.enabled"))
		}
		return joinStorageIntegrityErrs(errs)
	}
	if mode != config.ModeServer {
		errs = append(errs, errors.New("storage_integrity.ingress is server mode only"))
	}
	if c.SafeMerges.AllowNativeBackgroundMerges {
		errs = append(errs, errors.New("storage_integrity.safe_merges.allow_native_background_merges is not supported in v1: native background merges would mutate the guarded part inventory"))
	}
	errs = append(errs, validateDeniedAddresses(c.Ingress.DeniedAddresses)...)
	if strings.TrimSpace(c.Ingress.NetworkID) == "" {
		errs = append(errs, errors.New("storage_integrity.ingress.network_id is required when storage_integrity.ingress.enabled"))
	}
	if c.Ingress.MaxTokenAge.Duration <= 0 {
		errs = append(errs, errors.New("storage_integrity.ingress.max_token_age must be > 0 when storage_integrity.ingress.enabled"))
	}
	if c.Ingress.RequestTimeout.Duration <= 0 {
		errs = append(errs, errors.New("storage_integrity.ingress.request_timeout must be > 0 when storage_integrity.ingress.enabled"))
	}
	if c.Ingress.MaxPayloadBytes == 0 {
		errs = append(errs, errors.New("storage_integrity.ingress.max_payload_bytes must be > 0 when storage_integrity.ingress.enabled"))
	}
	if c.Ingress.AccountBudgetRetryAfter.Duration < 0 {
		errs = append(errs, errors.New("storage_integrity.ingress.account_budget_retry_after must not be negative"))
	}
	if quotaOn {
		errs = append(errs, c.Ingress.AccountQuota.validate(c.Ingress.MaxPayloadBytes)...)
	}
	if c.Runtime.Enabled {
		if strings.TrimSpace(c.Runtime.ExpectedSource) == "" {
			errs = append(errs, errors.New("storage_integrity.runtime.expected_source is required when storage_integrity.runtime.enabled"))
		}
		if strings.TrimSpace(c.Runtime.JournalDir) == "" {
			errs = append(errs, errors.New("storage_integrity.runtime.journal_dir is required when storage_integrity.runtime.enabled"))
		}
		if strings.TrimSpace(c.Runtime.PayloadSpoolDir) == "" {
			errs = append(errs, errors.New("storage_integrity.runtime.payload_spool_dir is required when storage_integrity.runtime.enabled"))
		}
		if c.Runtime.PayloadLease.RefreshInterval.Duration <= 0 {
			errs = append(errs, errors.New("storage_integrity.runtime.payload_lease.refresh_interval must be > 0 when storage_integrity.runtime.enabled"))
		}
		if c.Runtime.PayloadLease.RefreshBefore.Duration <= 0 {
			errs = append(errs, errors.New("storage_integrity.runtime.payload_lease.refresh_before must be > 0 when storage_integrity.runtime.enabled"))
		}
		if c.Runtime.MergeGuard.ReassertInterval.Duration <= 0 {
			errs = append(errs, errors.New("storage_integrity.runtime.merge_guard.reassert_interval must be > 0 when storage_integrity.runtime.enabled"))
		}
		if !c.IsEnabled() {
			errs = append(errs, errors.New("storage_integrity.enabled is required when storage_integrity.runtime.enabled"))
		}
		if bp := c.Runtime.Backpressure; bp.Enabled {
			if bp.PollInterval.Duration <= 0 {
				errs = append(errs, errors.New("storage_integrity.runtime.backpressure.poll_interval must be > 0"))
			}
			if bp.RefreshTimeout.Duration <= 0 {
				errs = append(errs, errors.New("storage_integrity.runtime.backpressure.refresh_timeout must be > 0"))
			}
			if bp.SnapshotTTL.Duration <= 0 {
				errs = append(errs, errors.New("storage_integrity.runtime.backpressure.snapshot_ttl must be > 0"))
			} else if bp.RefreshTimeout.Duration > 0 && bp.SnapshotTTL.Duration <= bp.RefreshTimeout.Duration {
				errs = append(errs, errors.New("storage_integrity.runtime.backpressure.snapshot_ttl must be greater than refresh_timeout"))
			}
			if bp.SoftPartsPerPartition <= 0 {
				errs = append(errs, errors.New("storage_integrity.runtime.backpressure.soft_parts_per_partition must be > 0"))
			}
			if bp.HardPartsPerPartition <= bp.SoftPartsPerPartition || bp.HardPartsPerPartition >= pinnedPartsToThrowInsert {
				errs = append(errs, fmt.Errorf("storage_integrity.runtime.backpressure.hard_parts_per_partition must be > soft_parts_per_partition and < the pinned parts_to_throw_insert (%d)", pinnedPartsToThrowInsert))
			}
		}
	}
	return joinStorageIntegrityErrs(errs)
}

// validateDatabaseNames pins the physical storage-integrity database names.
// This must run independently of the runtime, ingress, and back-pressure
// enable switches: hosts share these names across Housegate and arbiter-core,
// and a partial feature configuration must not admit a divergent topology.
func (c StorageIntegrityConfig) validateDatabaseNames() []error {
	bp := c.Runtime.Backpressure
	unsafeDatabase := strings.TrimSpace(bp.UnsafeDatabase)
	safeDatabase := strings.TrimSpace(bp.SafeDatabase)
	var errs []error
	if bp.Enabled {
		if unsafeDatabase == "" {
			errs = append(errs, errors.New("storage_integrity.runtime.backpressure.unsafe_database is required when backpressure is enabled"))
		}
		if safeDatabase == "" {
			errs = append(errs, errors.New("storage_integrity.runtime.backpressure.safe_database is required when backpressure is enabled"))
		}
	}
	if unsafeDatabase != "" && unsafeDatabase != StorageIntegrityUnsafeDatabase {
		errs = append(errs, fmt.Errorf("storage_integrity.runtime.backpressure.unsafe_database must be %q", StorageIntegrityUnsafeDatabase))
	}
	if safeDatabase != "" && safeDatabase != StorageIntegritySafeDatabase {
		errs = append(errs, fmt.Errorf("storage_integrity.runtime.backpressure.safe_database must be %q", StorageIntegritySafeDatabase))
	}
	if unsafeDatabase != "" && unsafeDatabase == safeDatabase {
		errs = append(errs, errors.New("storage_integrity.runtime.backpressure.safe_database must differ from unsafe_database"))
	}
	return errs
}

func joinStorageIntegrityErrs(errs []error) error {
	if joined := errors.Join(errs...); joined != nil {
		return fmt.Errorf("storage_integrity: %w", joined)
	}
	return nil
}

// validateAgent checks the agent-mode statement plugin block. Called from
// Config.Validate in config.ModeAgent only.
func (c StorageIntegrityConfig) validateAgent(root *config.Config) error {
	a := c.Agent
	var errs []error
	if iv := a.InlineValues; iv.Enabled {
		// Spec D2: the lane is fail-closed on materialization, so a disabled
		// materialize block would reject every inline statement at query time
		// instead of at startup.
		errs = append(errs, a.InlineValuesPrerequisiteErrors(root.Materialize.Enabled)...)
		if iv.EvaluationTimeout.Duration < time.Second {
			errs = append(errs, fmt.Errorf("storage_integrity.agent.inline_values.evaluation_timeout must be at least 1s, got %s", iv.EvaluationTimeout.Duration))
		}
		if iv.MaxRows == 0 {
			errs = append(errs, errors.New("storage_integrity.agent.inline_values.max_rows must be > 0"))
		}
	}
	// Checked before the enabled gate: the read-mode injector runs without
	// the SI statement plugin.
	switch a.Lanes {
	case "", "auto", "off":
	default:
		errs = append(errs, fmt.Errorf("storage_integrity.agent.lanes %q is invalid (want auto or off)", a.Lanes))
	}
	if a.MaxInflightPerLane < 0 {
		errs = append(errs, fmt.Errorf("storage_integrity.agent.max_inflight_per_lane %d must not be negative", a.MaxInflightPerLane))
	}
	switch a.ReadMode {
	case "", "safe", "unsafe_latest":
	default:
		errs = append(errs, fmt.Errorf("storage_integrity.agent.read_mode %q is invalid (want safe or unsafe_latest)", a.ReadMode))
	}
	if !a.Enabled {
		if joined := errors.Join(errs...); joined != nil {
			return fmt.Errorf("storage_integrity.agent: %w", joined)
		}
		return nil
	}
	// An RPC network state answers discovery; a host-injected one may.
	discoverable := root.NetworkState.IsRpcSource() || !a.RequireNetworkState
	if strings.TrimSpace(a.NetworkID) == "" && !discoverable {
		errs = append(errs, errors.New("storage_integrity.agent.network_id is required unless network_state.source is an RPC URL (the agent then discovers it from the hosting indexer)"))
	}
	if a.KeeperShardID != 0 {
		errs = append(errs, fmt.Errorf("storage_integrity.agent.keeper_shard_id must be 0 in v1, got %d", a.KeeperShardID))
	}
	if strings.TrimSpace(a.StateDir) == "" {
		home, _ := os.UserHomeDir()
		if _, ok := config.DefaultAgentStateBase(runtime.GOOS, os.Getenv, home); !ok {
			errs = append(errs, fmt.Errorf("storage_integrity.agent.state_dir is required on %s (no default state directory)", runtime.GOOS))
		}
	}
	if a.MaxPayloadBytes == 0 {
		errs = append(errs, errors.New("storage_integrity.agent.max_payload_bytes must be > 0 when storage_integrity.agent.enabled"))
	}
	if root.Agent.PrivateKeyHex == "" {
		errs = append(errs, errors.New("storage_integrity.agent requires agent.private_key_hex"))
	}
	if a.RequireNetworkState &&
		!root.NetworkState.IsYAMLSource() &&
		!root.NetworkState.IsRpcSource() &&
		root.ResolveRedisAddr(root.NetworkState.Source) == "" {
		errs = append(errs, errors.New("storage_integrity.agent requires network_state.source (or set storage_integrity.agent.require_network_state: false when the host injects Options.NetworkState)"))
	}
	if joined := errors.Join(errs...); joined != nil {
		return fmt.Errorf("storage_integrity.agent: %w", joined)
	}
	return nil
}

// DefaultMaxInflightPerLane is storage_integrity.agent.max_inflight_per_lane
// when unset (spec 2026-10-09 §6.5).
const DefaultMaxInflightPerLane = 16

// EffectiveMaxInflightPerLane is MaxInflightPerLane with 0 mapped to
// DefaultMaxInflightPerLane.
func (a StorageIntegrityAgentConfig) EffectiveMaxInflightPerLane() int {
	if a.MaxInflightPerLane == 0 {
		return DefaultMaxInflightPerLane
	}
	return a.MaxInflightPerLane
}

// InlineValuesPrerequisiteErrors returns the startup rules the signed inline
// VALUES lane shares between config.Config.Validate and the agent build: the lane needs
// the agent statement lane and materialization (spec 2026-09-23 D2, D10).
// It returns nil when the lane is disabled.
func (a StorageIntegrityAgentConfig) InlineValuesPrerequisiteErrors(materializeEnabled bool) []error {
	if !a.InlineValues.Enabled {
		return nil
	}
	var errs []error
	if !materializeEnabled {
		errs = append(errs, errors.New("storage_integrity.agent.inline_values requires materialize.enabled"))
	}
	if !a.Enabled {
		errs = append(errs, errors.New("storage_integrity.agent.inline_values requires storage_integrity.agent.enabled"))
	}
	return errs
}

var lowercaseAddressPattern = regexp.MustCompile(`^0x[0-9a-f]{40}$`)

// validateDeniedAddresses requires canonical lowercase addresses: the
// ingress compares them byte-for-byte with recovered signers and normalized
// owners, so a checksum-cased entry would silently never match.
func validateDeniedAddresses(addresses []string) []error {
	var errs []error
	seen := make(map[string]bool, len(addresses))
	for _, address := range addresses {
		if !lowercaseAddressPattern.MatchString(address) {
			errs = append(errs, fmt.Errorf("storage_integrity.ingress.denied_addresses entry %q must be a lowercase 0x-prefixed 20-byte hex address", address))
			continue
		}
		if seen[address] {
			errs = append(errs, fmt.Errorf("storage_integrity.ingress.denied_addresses lists %s twice (duplicate)", address))
		}
		seen[address] = true
	}
	return errs
}

func (q StorageIntegrityAccountQuotaConfig) validate(maxPayloadBytes uint64) []error {
	var errs []error
	if !(q.StatementsPerSecond > 0) || math.IsInf(q.StatementsPerSecond, 0) {
		errs = append(errs, errors.New("storage_integrity.ingress.account_quota.statements_per_second must be > 0"))
	}
	if q.StatementBurst == 0 {
		errs = append(errs, errors.New("storage_integrity.ingress.account_quota.statement_burst must be > 0"))
	}
	if q.BytesPerSecond == 0 {
		errs = append(errs, errors.New("storage_integrity.ingress.account_quota.bytes_per_second must be > 0"))
	}
	if q.ByteBurst < maxPayloadBytes {
		errs = append(errs, fmt.Errorf("storage_integrity.ingress.account_quota.byte_burst %d must be >= storage_integrity.ingress.max_payload_bytes %d", q.ByteBurst, maxPayloadBytes))
	}
	return errs
}
