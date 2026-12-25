package rewriter

import (
	"slices"
	"strings"

	pb "github.com/housegate/rewriter-proto/gen/pb"

	"github.com/housegate/housegate/pkg/reservedns"
	"github.com/housegate/housegate/pkg/sqlmeta"
	"github.com/housegate/housegate/pkg/sqlsurface"
)

// SafeInsertSelectPolicy is an optional part of an individual rewrite pass.
// Implement it only with a table-state gate that also rechecks the source
// and destination before execution. Existing passes keep the lane refusal.
type SafeInsertSelectPolicy interface {
	AllowSafeInsertSelect(sqlmeta.SafeInsertSelect) bool
}

// Only direct projections from one table have a proof. An unrecognized
// INSERT keeps the normal SI checks, including when the lane is disabled.
func proveSafeInsertSelect(input string, dyn *pb.RewriteTableDynamicArgs, resp *pb.RewriteSQLResponse) *sqlmeta.SafeInsertSelect {
	args, sessionDB := dyn.GetStorageIntegrity(), dyn.GetUpstreamLogicalDatabaseInContext()
	if args.GetContractVersion() != StorageIntegrityContractV2 || args.GetReservedRowIdColumn() != DefaultReservedRowIDColumn || args.GetReadMode() != pb.StorageIntegrityArgs_READ_MODE_SAFE || resp.GetStorageIntegrityContractVersion() != StorageIntegrityContractV2 ||
		resp.GetStatementType() != pb.StatementType_STATEMENT_TYPE_INSERT || resp.GetCode() != pb.RewriteCode_Success || len(resp.GetOriginalAccessedTables()) != 2 {
		return nil
	}
	before, ok := parseCopy(input, false)
	if !ok {
		return nil
	}
	after, ok := parseCopy(resp.GetSqlAfterRewrite(), true)
	if !ok || !slices.Equal(before.columns, after.columns) || !slices.Equal(before.projection, after.projection) {
		return nil
	}
	db, ok := before.localDatabase(sessionDB)
	if !ok {
		return nil
	}
	targetKey, sourceKey := db+"."+before.target, db+"."+before.source
	safe := args.GetTables()[sourceKey].GetSafeTable()
	if dyn.GetDatabaseMap()[db] != after.targetDB || dyn.GetLogicalDatabaseToRemoteUpstreamIndex()[db] != "" || args.GetTables()[targetKey] != nil || safe == "" || after.sourceDB != reservedns.SafeDatabase || after.sourceDB+"."+after.source != safe || after.targetDB == "" || after.target != targetKey {
		return nil
	}
	if after.alias != "" && after.alias != sourceKey && after.alias != before.source {
		return nil
	}
	var foundTarget, foundSource bool
	for _, ref := range resp.GetOriginalAccessedTables() {
		if ref.GetLogicalDatabase() != db || ref.GetOriginalDatabase() != "" && ref.GetOriginalDatabase() != db || ref.GetIsRemote() {
			return nil
		}
		key := ref.GetOriginalTable()
		if ref.GetOriginalDatabase() != "" {
			key = db + "." + key
		}
		mapped := resp.GetTableRewrites()[key]
		switch ref.GetOriginalTable() {
		case before.target:
			if ref.GetIsStorageIntegrity() || ref.GetPhysicalDatabase() != after.targetDB || mapped != after.targetDB+"."+after.target {
				return nil
			}
			foundTarget = true
		case before.source:
			if !ref.GetIsStorageIntegrity() || ref.GetPhysicalDatabase() != after.targetDB || mapped != safe {
				return nil
			}
			foundSource = true
		default:
			return nil
		}
	}
	if !foundTarget || !foundSource {
		return nil
	}
	return &sqlmeta.SafeInsertSelect{Database: db, Target: before.target, Source: before.source, PhysicalDatabase: after.targetDB, PhysicalTarget: after.target, SafeTable: safe, OriginalSQL: input, ExecutedSQL: resp.GetSqlAfterRewrite()}
}

type copyShape struct {
	targetDB, target, sourceDB, source, alias string
	columns, projection                       []string
}

type copyTokens []sqlsurface.Token

func (p *copyTokens) take(kind sqlsurface.TokenKind, text string) bool {
	if len(*p) == 0 || (*p)[0].Kind != kind || !strings.EqualFold((*p)[0].Text, text) {
		return false
	}
	*p = (*p)[1:]
	return true
}
func (p *copyTokens) word(s string) bool  { return p.take(sqlsurface.TokenWord, s) }
func (p *copyTokens) punct(s string) bool { return p.take(sqlsurface.TokenPunct, s) }
func (p *copyTokens) id() string {
	if len(*p) == 0 {
		return ""
	}
	t := (*p)[0]
	if t.Kind != sqlsurface.TokenWord && t.Kind != sqlsurface.TokenQuoted {
		return ""
	}
	*p = (*p)[1:]
	return t.Text
}
func (p *copyTokens) table() (string, string) {
	name := p.id()
	if name != "" && p.punct(".") {
		return name, p.id()
	}
	return "", name
}
func (p *copyTokens) names() []string {
	var result []string
	for {
		name := p.id()
		if name == "" || name == "*" {
			return nil
		}
		result = append(result, name)
		if !p.punct(",") {
			return result
		}
	}
}

// The supported grammar deliberately excludes CTEs, sinks, table functions,
// expression evaluation, inline settings and INSERT payloads. Match the
// engine's safe projection as tokens so native and gRPC quoting both work.
func parseCopy(sql string, physical bool) (copyShape, bool) {
	var c copyShape
	s, err := sqlsurface.Scan(sql)
	if err != nil {
		return c, false
	}
	p := copyTokens(s.Tokens)
	if !p.word("INSERT") || !p.word("INTO") {
		return c, false
	}
	c.targetDB, c.target = p.table()
	if c.target == "" {
		return c, false
	}
	if p.punct("(") {
		c.columns = p.names()
		if len(c.columns) == 0 || !p.punct(")") {
			return c, false
		}
	}
	if !p.word("SELECT") {
		return c, false
	}
	if p.punct("*") {
		c.projection = []string{"*"}
	} else {
		c.projection = p.names()
	}
	if len(c.projection) == 0 || !p.word("FROM") {
		return c, false
	}
	if physical && (!p.punct("(") || !p.word("SELECT") || !p.punct("*") || !p.word("EXCEPT") || !p.punct("(") || p.id() != DefaultReservedRowIDColumn || !p.punct(")") || !p.word("FROM")) {
		return c, false
	}
	c.sourceDB, c.source = p.table()
	if c.source == "" {
		return c, false
	}
	if physical {
		if !p.punct(")") {
			return c, false
		}
		if p.word("AS") {
			c.alias = p.id()
			if c.alias == "" {
				return c, false
			}
		}
	}
	p.punct(";")
	return c, len(p) == 0
}

// Both ends must resolve to distinct tables in the same logical database.
func (s copyShape) localDatabase(sessionDB string) (string, bool) {
	if s.targetDB == "" {
		s.targetDB = sessionDB
	}
	if s.sourceDB == "" {
		s.sourceDB = sessionDB
	}
	if s.targetDB == "" || s.targetDB != s.sourceDB || s.target == s.source || strings.ContainsAny(s.targetDB+s.target+s.source, ".") {
		return "", false
	}
	return s.targetDB, true
}

// DirectInsertSelectTarget identifies a candidate for the agent's read
// setting. It conveys no server-side permission or storage mode.
func DirectInsertSelectTarget(sql, sessionDB string) (database, table string, ok bool) {
	shape, ok := parseCopy(sql, false)
	if !ok {
		return "", "", false
	}
	database, ok = shape.localDatabase(sessionDB)
	if !ok {
		return "", "", false
	}
	return database, shape.target, true
}
