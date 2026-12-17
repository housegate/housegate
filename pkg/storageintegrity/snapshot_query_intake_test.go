package storageintegrity

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/housegate/housegate/pkg/auth"
	"github.com/housegate/housegate/pkg/replay"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
	"github.com/housegate/housegate/pkg/siauth"
)

type snapshotQueryMemoryJournal struct {
	records   map[string]SnapshotQueryJournalRecord
	events    *[]string
	failStage SnapshotQueryJournalStage
}

func (j *snapshotQueryMemoryJournal) Load(_ context.Context, id string) (SnapshotQueryJournalRecord, bool, error) {
	r, ok := j.records[id]
	return r, ok, nil
}
func (j *snapshotQueryMemoryJournal) List(_ context.Context) ([]SnapshotQueryJournalRecord, error) {
	out := make([]SnapshotQueryJournalRecord, 0, len(j.records))
	for _, r := range j.records {
		out = append(out, r)
	}
	return out, nil
}
func (j *snapshotQueryMemoryJournal) Save(_ context.Context, r SnapshotQueryJournalRecord) error {
	if j.events != nil {
		*j.events = append(*j.events, "persist_"+string(r.Stage))
	}
	if r.Stage == j.failStage {
		return errors.New("injected fsync failure")
	}
	j.records[r.StatementID] = r
	return nil
}

type snapshotQueryFakeGate struct {
	events *[]string
	win    bool
}

func (g snapshotQueryFakeGate) TryStart() bool {
	if g.events != nil {
		*g.events = append(*g.events, "TryStart")
	}
	return g.win
}

type snapshotQueryFakeValidator struct {
	events *[]string
	reject bool
}

func (v snapshotQueryFakeValidator) ValidateStatementV3(_ string, want siauth.JWSStatementPayloadV3) (string, error) {
	if v.events != nil {
		*v.events = append(*v.events, "validate")
	}
	if want.Purpose != siauth.StatementPurposeV3 {
		return "", errors.New("missing snapshot query statement purpose")
	}
	if v.reject {
		return "", errors.New("invalid signature")
	}
	return "0xabc", nil
}

type snapshotQueryFakeSequencer struct {
	events    *[]string
	submit    int
	lookup    int
	status    replay.SnapshotQueryStatus
	submitErr error
	result    *replay.SnapshotQuerySubmitResult
}

func (s *snapshotQueryFakeSequencer) SubmitSnapshotQuery(_ context.Context, env replay.SnapshotQueryEnvelope) (replay.SnapshotQuerySubmitResult, error) {
	if s.events != nil {
		*s.events = append(*s.events, "submit")
	}
	s.submit++
	if s.submitErr != nil {
		return replay.SnapshotQuerySubmitResult{}, s.submitErr
	}
	if s.result != nil {
		return *s.result, nil
	}
	return snapshotQueryAcceptedResult(env), nil
}
func (s *snapshotQueryFakeSequencer) LookupSnapshotQuery(_ context.Context, _, _, _ string) (replay.SnapshotQueryStatus, error) {
	if s.events != nil {
		*s.events = append(*s.events, "lookup_submit")
	}
	s.lookup++
	return s.status, nil
}

type snapshotQueryFakeReconciler struct {
	events *[]string
	calls  int
}

func (r *snapshotQueryFakeReconciler) ReconcileSnapshotQueryIntent(_ context.Context, _ SnapshotQueryJournalRecord, _ replay.SnapshotQueryStatus) error {
	if r.events != nil {
		*r.events = append(*r.events, "reconcile")
	}
	r.calls++
	return nil
}

func newSnapshotQueryIntakeFixture(t *testing.T) (*SnapshotQueryIntake, replay.SnapshotQueryEnvelope, *[]string, *snapshotQueryMemoryJournal, *snapshotQueryFakeSequencer, *snapshotQueryFakeReconciler) {
	t.Helper()
	events := []string{}
	journal := &snapshotQueryMemoryJournal{records: map[string]SnapshotQueryJournalRecord{}, events: &events}
	sequencer := &snapshotQueryFakeSequencer{events: &events}
	reconciler := &snapshotQueryFakeReconciler{events: &events}
	env := snapshotQueryEnvelopeFixture(t)
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	env.Input.Binding.ClientAccount = signer.Address()
	env.Input.Binding.StatementID = signer.Address() + ":1:nonce"
	root, err := replay.SnapshotQueryInputRoot(env.Input)
	if err != nil {
		t.Fatal(err)
	}
	env.InputRoot = root
	env.UserJWS, err = siauth.NewSigner(signer).SignStatementV3(siauth.JWSStatementPayloadV3{Purpose: siauth.StatementPurposeV3, Binding: env.Input.Binding, InputRoot: env.InputRoot})
	if err != nil {
		t.Fatal(err)
	}
	intake, err := NewSnapshotQueryIntake(SnapshotQueryIntakeOptions{Journal: journal, Sequencer: sequencer, Validator: snapshotQueryFakeValidator{events: &events}, Reconciler: reconciler})
	if err != nil {
		t.Fatal(err)
	}
	return intake, env, &events, journal, sequencer, reconciler
}

func snapshotQueryAcceptedResult(env replay.SnapshotQueryEnvelope) replay.SnapshotQuerySubmitResult {
	b := env.Input.Binding
	return replay.SnapshotQuerySubmitResult{
		AdmissionCode: snapshotQueryAdmissionAccepted,
		StatementSeq:  1,
		BlockSeq:      7,
		SourceNode:    "source",
		InputRoot:     env.InputRoot,
		Reservation: replay.SnapshotQueryReservation{
			ReservationID: b.ReservationID, FencingGeneration: b.FencingGeneration,
			ClientAccount: b.ClientAccount, StatementID: b.StatementID,
			ReadSnapshot: b.ReadSnapshot, ExecutorProfileID: b.ExecutorProfileID,
			QueryProfileID: b.QueryProfileID,
		},
	}
}

type snapshotQueryBlockingAuthorizedJournal struct {
	*snapshotQueryMemoryJournal
	entered chan struct{}
	release <-chan struct{}
}

func (j *snapshotQueryBlockingAuthorizedJournal) Save(ctx context.Context, rec SnapshotQueryJournalRecord) error {
	if rec.Stage == SnapshotQueryStageSubmitAuthorized {
		select {
		case j.entered <- struct{}{}:
		default:
		}
		<-j.release
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return j.snapshotQueryMemoryJournal.Save(ctx, rec)
}

func TestSnapshotQueryIntakeSerializesSubmitAndCleansStatementLock(t *testing.T) {
	intake, env, _, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	intake.opts.Validator = snapshotQueryFakeValidator{}
	journal.events = nil
	sequencer.events = nil
	reconciler.events = nil
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{win: true})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if sequencer.submit != 1 {
		t.Fatalf("submit=%d, want one serialized submission", sequencer.submit)
	}
	intake.statementLocksMu.Lock()
	locks := len(intake.statementLocks)
	intake.statementLocksMu.Unlock()
	if locks != 0 {
		t.Fatalf("statement locks retained after calls: %d", locks)
	}
}

func TestSnapshotQueryIntakeGateWinUsesIntakeOwnedContext(t *testing.T) {
	intake, env, events, baseJournal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	release := make(chan struct{})
	journal := &snapshotQueryBlockingAuthorizedJournal{snapshotQueryMemoryJournal: baseJournal, entered: make(chan struct{}, 1), release: release}
	intake.opts.Journal = journal
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := intake.Submit(ctx, env, snapshotQueryFakeGate{events: events, win: true})
		done <- err
	}()
	select {
	case <-journal.entered:
	case <-time.After(time.Second):
		t.Fatal("Submit did not reach durable authorization")
	}
	cancel()
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("caller cancellation reversed gate winner: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not complete")
	}
	if sequencer.submit != 1 || reconciler.calls != 0 {
		t.Fatalf("submit=%d reconcile=%d", sequencer.submit, reconciler.calls)
	}
}

func TestSnapshotQueryIntakeRecoverAcceptsExpiredHistoricalJWS(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	env := snapshotQueryEnvelopeForAccount(t, signer.Address())
	env.UserJWS, err = siauth.NewSigner(signer).SignStatementV3(siauth.JWSStatementPayloadV3{Purpose: siauth.StatementPurposeV3, Iat: 1, Binding: env.Input.Binding, InputRoot: env.InputRoot})
	if err != nil {
		t.Fatal(err)
	}
	events := []string{}
	journal := &snapshotQueryMemoryJournal{records: map[string]SnapshotQueryJournalRecord{}, events: &events}
	rec := newSnapshotQueryRecord(env)
	rec.Stage = SnapshotQueryStageSubmitUnknown
	rec.LaunchAuthorization = snapshotQueryLaunchAuthorization(env)
	journal.records[rec.StatementID] = rec
	sequencer := &snapshotQueryFakeSequencer{events: &events, status: replay.SnapshotQueryStatus{Found: true, Accepted: snapshotQueryAcceptedResult(env)}}
	// This validator would reject the old token for both freshness and policy;
	// recovery intentionally uses only the pure historical verifier.
	validator := siauth.NewValidator(auth.NewEthValidator([]string{"0x0000000000000000000000000000000000000001"}, time.Second, true, false, "", nil))
	intake, err := NewSnapshotQueryIntake(SnapshotQueryIntakeOptions{Journal: journal, Sequencer: sequencer, Validator: validator, Reconciler: &snapshotQueryFakeReconciler{events: &events}})
	if err != nil {
		t.Fatal(err)
	}
	if err := intake.Recover(context.Background()); err != nil {
		t.Fatalf("historical recovery rejected cryptographically valid JWS: %v", err)
	}
	if got := journal.records[rec.StatementID].Stage; got != SnapshotQueryStageSequenced {
		t.Fatalf("stage=%q, want Sequenced", got)
	}
}

func TestSnapshotQueryIntakeRecoverFoundRequiresAcceptedIdentity(t *testing.T) {
	intake, env, _, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	rec := newSnapshotQueryRecord(env)
	rec.Stage = SnapshotQueryStageSubmitUnknown
	rec.LaunchAuthorization = snapshotQueryLaunchAuthorization(env)
	journal.records[rec.StatementID] = rec
	bad := snapshotQueryAcceptedResult(env)
	bad.Reservation.FencingGeneration++
	sequencer.status = replay.SnapshotQueryStatus{Found: true, Accepted: bad}
	if err := intake.Recover(context.Background()); err == nil {
		t.Fatal("mismatched Found accepted identity was sequenced")
	}
	if got := journal.records[rec.StatementID].Stage; got != SnapshotQueryStageSubmitUnknown {
		t.Fatalf("stage=%q, want unchanged SubmitUnknown", got)
	}
}

func TestSnapshotQueryIntakeNeverSequencesRejectedOrUnknownAdmission(t *testing.T) {
	for _, code := range []uint32{2, 99} {
		t.Run(string(rune(code)), func(t *testing.T) {
			intake, env, _, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
			result := snapshotQueryAcceptedResult(env)
			result.AdmissionCode = code
			sequencer.result = &result
			if _, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: &[]string{}, win: true}); err == nil {
				t.Fatalf("admission code %d accepted", code)
			}
			got := journal.records[env.Input.Binding.StatementID]
			if got.Stage == SnapshotQueryStageSequenced {
				t.Fatalf("admission code %d persisted as Sequenced", code)
			}
			if code == 2 && got.Stage != SnapshotQueryStageRejected {
				t.Fatalf("rejection stage=%q, want Rejected", got.Stage)
			}
			if code == 99 && got.Stage != SnapshotQueryStageSubmitUnknown {
				t.Fatalf("unknown stage=%q, want SubmitUnknown", got.Stage)
			}
		})
	}
}

func TestSnapshotQueryIntakeSubmitPersistsAuthorizationBeforeSubmit(t *testing.T) {
	intake, env, events, _, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	got, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: events, win: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.BlockSeq != 7 || got.AckLevel != "sequenced" {
		t.Fatalf("result = %+v", got)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "TryStart", "persist_SubmitAuthorized", "submit", "persist_Sequenced"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
	if sequencer.submit != 1 {
		t.Fatalf("submit count = %d, want 1", sequencer.submit)
	}
}

func TestSnapshotQueryIntakeAuthorizationFailureNeverSubmits(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	journal.failStage = SnapshotQueryStageSubmitAuthorized
	if _, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: events, win: true}); err == nil {
		t.Fatal("authorization persistence failure must surface to caller")
	}
	if sequencer.submit != 0 || reconciler.calls != 1 {
		t.Fatalf("submit=%d reconcile=%d, want 0/1", sequencer.submit, reconciler.calls)
	}
	if got := (*events)[len(*events)-2:]; !reflect.DeepEqual(got, []string{"lookup_submit", "reconcile"}) {
		t.Fatalf("tail = %v", got)
	}
}

func TestSnapshotQueryIntakeIntentOnlyRecoveryDoesNotSubmitAfterNotFound(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	rec := newSnapshotQueryRecordAtIntent(env)
	journal.records[rec.StatementID] = rec
	if err := intake.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 0 || sequencer.lookup != 1 || reconciler.calls != 1 {
		t.Fatalf("submit=%d lookup=%d reconcile=%d, want 0/1/1", sequencer.submit, sequencer.lookup, reconciler.calls)
	}
	if !reflect.DeepEqual(*events, []string{"lookup_submit", "reconcile"}) {
		t.Fatalf("events = %v", *events)
	}
}

func TestSnapshotQueryIntakeRecoverForwardAuthorizedNeverSubmits(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	rec := newSnapshotQueryRecordAtIntent(env)
	rec.Stage = SnapshotQueryStageForwardAuthorized
	rec.ForwardAuthorization = &SnapshotQueryLaunchAuthorization{
		InputRoot:         env.InputRoot,
		OriginalJWSHash:   replay.DigestString(env.UserJWS),
		ReservationID:     env.Input.Binding.ReservationID,
		FencingGeneration: env.Input.Binding.FencingGeneration,
	}
	journal.records[rec.StatementID] = rec
	if err := intake.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 0 {
		t.Fatalf("ForwardAuthorized recovery submitted %d times; forward authorization is not submit authority", sequencer.submit)
	}
	if sequencer.lookup == 0 {
		t.Fatal("ForwardAuthorized recovery must look up and fence the request identity")
	}
	if reconciler.calls != 1 {
		t.Fatalf("reconcile=%d, want 1", reconciler.calls)
	}
	if !reflect.DeepEqual(*events, []string{"lookup_submit", "reconcile"}) {
		t.Fatalf("events = %v", *events)
	}
}

func TestSnapshotQueryIntakeRejectsChangedIdentityBeforeEffects(t *testing.T) {
	intake, env, events, _, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	env.InputRoot = "0xchanged"
	if _, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: events, win: true}); err == nil {
		t.Fatal("changed input root accepted")
	}
	if sequencer.submit != 0 || len(*events) != 0 {
		t.Fatalf("side effect after invalid identity: events=%v submit=%d", *events, sequencer.submit)
	}
}

func TestSnapshotQueryIntakeRejectsInvalidJWSBeforeEffects(t *testing.T) {
	intake, env, events, _, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	intake.opts.Validator = snapshotQueryFakeValidator{events: events, reject: true}
	if _, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: events, win: true}); err == nil {
		t.Fatal("invalid JWS accepted")
	}
	if sequencer.submit != 0 || !reflect.DeepEqual(*events, []string{"validate"}) {
		t.Fatalf("events=%v submit=%d", *events, sequencer.submit)
	}
}

func TestSnapshotQueryIntakeUsesPurposeWithRealValidator(t *testing.T) {
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	env := snapshotQueryEnvelopeForAccount(t, signer.Address())
	env.UserJWS, err = siauth.NewSigner(signer).SignStatementV3(siauth.JWSStatementPayloadV3{Purpose: siauth.StatementPurposeV3, Binding: env.Input.Binding, InputRoot: env.InputRoot})
	if err != nil {
		t.Fatal(err)
	}
	events := []string{}
	journal := &snapshotQueryMemoryJournal{records: map[string]SnapshotQueryJournalRecord{}, events: &events}
	sequencer := &snapshotQueryFakeSequencer{events: &events}
	reconciler := &snapshotQueryFakeReconciler{events: &events}
	validator := siauth.NewValidator(auth.NewEthValidator([]string{signer.Address()}, 0, true, false, "", nil))
	intake, err := NewSnapshotQueryIntake(SnapshotQueryIntakeOptions{Journal: journal, Sequencer: sequencer, Validator: validator, Reconciler: reconciler})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: &events, win: true}); err != nil {
		t.Fatalf("real v3 validator rejected purpose-bound envelope: %v", err)
	}
}

func TestSnapshotQueryIntakePhasePortMapsAgentPrepareCallbacks(t *testing.T) {
	intake, env, events, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	callbacks := port.AgentPrepareCallbacks()
	if err := callbacks.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := callbacks.PersistForwardIntent(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := callbacks.AuthorizeForward(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The relay's four callbacks can only reach ForwardAuthorized. Submitting
	// needs the host submit gate, which is deliberately not one of them.
	if err := port.AuthorizeSubmit(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := callbacks.SubmitAfterAuthorization(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got.BlockSeq != 7 || sequencer.submit != 1 {
		t.Fatalf("result=%+v submit=%d", got, sequencer.submit)
	}
	if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageSequenced {
		t.Fatalf("stage = %q, want Sequenced", rec.Stage)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_ForwardAuthorized", "persist_SubmitAuthorized", "submit", "persist_Sequenced"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortAuthorizeSubmitVerifiesForwardAuthorization(t *testing.T) {
	intake, env, events, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := port.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	// A durable intent is the earliest predecessor either lane may authorize
	// from; the Signed record alone is never enough.
	if err := port.AuthorizeSubmit(ctx); err == nil || !strings.Contains(err.Error(), `cannot authorize snapshot query submit from stage "Signed"`) {
		t.Fatalf("submit authorized without a durable intent: %v", err)
	}
	if err := port.PersistSubmitIntent(ctx); err != nil {
		t.Fatal(err)
	}
	if err := port.AuthorizeForward(ctx); err != nil {
		t.Fatal(err)
	}
	if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageForwardAuthorized || rec.ForwardAuthorization == nil || rec.LaunchAuthorization != nil {
		t.Fatalf("forward authorization record = %+v, want durable ForwardAuthorized without submit authority", rec)
	}
	if _, err := port.SubmitAfterAuthorization(ctx); err == nil || !strings.Contains(err.Error(), "requires durable authorization") {
		t.Fatalf("ForwardAuthorized alone allowed Submit: %v", err)
	}
	if sequencer.submit != 0 {
		t.Fatalf("submit=%d before submit authorization, want 0", sequencer.submit)
	}
	if err := port.AuthorizeSubmit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := port.SubmitAfterAuthorization(ctx); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 1 {
		t.Fatalf("submit = %d, want 1", sequencer.submit)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_ForwardAuthorized", "persist_SubmitAuthorized", "submit", "persist_Sequenced"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortGateLostPersistsCancelBeforeReconcile(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	callbacks := port.AgentPrepareCallbacks()
	if err := callbacks.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := callbacks.PersistForwardIntent(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := callbacks.ReconcileCancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 0 || reconciler.calls != 1 {
		t.Fatalf("submit=%d reconcile=%d, want 0/1", sequencer.submit, reconciler.calls)
	}
	if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageCancelPending || !rec.PreSubmitCancelIntent || !rec.ReleaseReconciliationDebt {
		t.Fatalf("cancel record = %+v", rec)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_CancelPending", "lookup_submit", "reconcile"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortPreparedCancelBeforeIntentIsDurableAndRecoverable(t *testing.T) {
	events := []string{}
	journal, err := NewFileSnapshotQueryJournal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sequencer := &snapshotQueryFakeSequencer{events: &events}
	reconciler := &snapshotQueryFakeReconciler{events: &events}
	intake, err := NewSnapshotQueryIntake(SnapshotQueryIntakeOptions{
		Journal: journal, Sequencer: sequencer, Validator: snapshotQueryFakeValidator{events: &events}, Reconciler: reconciler,
	})
	if err != nil {
		t.Fatal(err)
	}
	env := snapshotQueryEnvelopeFixture(t)
	signer, err := auth.NewRelaySigner("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	env.Input.Binding.ClientAccount = signer.Address()
	env.Input.Binding.StatementID = signer.Address() + ":1:prepared-cancel"
	env.InputRoot, err = replay.SnapshotQueryInputRoot(env.Input)
	if err != nil {
		t.Fatal(err)
	}
	env.UserJWS, err = siauth.NewSigner(signer).SignStatementV3(siauth.JWSStatementPayloadV3{Purpose: siauth.StatementPurposeV3, Binding: env.Input.Binding, InputRoot: env.InputRoot})
	if err != nil {
		t.Fatal(err)
	}
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := port.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The D1 bridge can publish C4 ownership after Prepare but before the
	// relay invokes PersistForwardIntent.  This must durably cancel the Signed
	// record; it must not invent submit intent or issue a submit.
	if err := port.CancelAndReconcile(context.Background()); err != nil {
		t.Fatalf("cancel prepared record: %v", err)
	}
	if sequencer.submit != 0 || sequencer.lookup != 1 || reconciler.calls != 1 {
		t.Fatalf("after cancel submit=%d lookup=%d reconcile=%d, want 0/1/1", sequencer.submit, sequencer.lookup, reconciler.calls)
	}
	rec, found, err := journal.Load(context.Background(), env.Input.Binding.StatementID)
	if err != nil || !found {
		t.Fatalf("load durable cancellation record found=%t err=%v", found, err)
	}
	if rec.Stage != SnapshotQueryStageCancelPending || !rec.PreSubmitCancelIntent || !rec.ReleaseReconciliationDebt {
		t.Fatalf("prepared cancel record = %+v, want durable CancelPending reconciliation debt", rec)
	}
	if rec.LaunchAuthorization != nil || rec.SubmitUnknown || rec.HasSubmit {
		t.Fatalf("prepared cancel fabricated submit state: %+v", rec)
	}

	// A new intake observes the durable cancellation boundary and can only
	// repeat authoritative reconciliation.  It cannot turn Signed work into an
	// intent or a submission, so there is no orphaned pre-intent C4 record.
	restarted, err := NewSnapshotQueryIntake(intake.opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Recover(context.Background()); err != nil {
		t.Fatalf("recover prepared cancellation: %v", err)
	}
	if sequencer.submit != 0 || sequencer.lookup != 2 || reconciler.calls != 2 {
		t.Fatalf("after restart submit=%d lookup=%d reconcile=%d, want 0/2/2", sequencer.submit, sequencer.lookup, reconciler.calls)
	}
	if rec, found, err = journal.Load(context.Background(), env.Input.Binding.StatementID); err != nil || !found {
		t.Fatalf("reload cancellation record after restart found=%t err=%v", found, err)
	}
	if rec.Stage != SnapshotQueryStageCancelPending || !rec.PreSubmitCancelIntent || !rec.ReleaseReconciliationDebt {
		t.Fatalf("restart changed cancellation boundary: %+v", rec)
	}
	// FileSnapshotQueryJournal deliberately has no test event stream; the Load
	// assertions above prove its Signed-to-CancelPending writes were durable.
	want := []string{"validate", "lookup_submit", "reconcile", "lookup_submit", "reconcile"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestSnapshotQueryIntakePhasePortForwardAuthorizationPersistenceFailureRecoversWithoutSubmit(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	journal.failStage = SnapshotQueryStageForwardAuthorized
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := port.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := port.PersistSubmitIntent(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := port.AuthorizeForward(context.Background()); err == nil {
		t.Fatal("forward authorization persistence failure accepted")
	}
	if sequencer.submit != 0 || reconciler.calls != 1 {
		t.Fatalf("submit=%d reconcile=%d, want 0/1", sequencer.submit, reconciler.calls)
	}
	if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageSubmitAuthorizationUnknown || rec.SubmitUnknown || rec.LaunchAuthorization != nil {
		t.Fatalf("record = %+v, want durable submit-authorization unknown without submit authority", rec)
	}

	// An indeterminate forward authorization write is never submit authority,
	// so a restart may only look up and reconcile it.
	restarted, err := NewSnapshotQueryIntake(intake.opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 0 || sequencer.lookup != 2 || reconciler.calls != 2 {
		t.Fatalf("after restart submit=%d lookup=%d reconcile=%d, want 0/2/2", sequencer.submit, sequencer.lookup, reconciler.calls)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_ForwardAuthorized", "persist_SubmitAuthorizationUnknown", "lookup_submit", "reconcile", "lookup_submit", "reconcile"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortAuthorizationPersistenceFailureRecoversWithoutSubmit(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	journal.failStage = SnapshotQueryStageSubmitAuthorized
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := port.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := port.PersistSubmitIntent(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := port.AuthorizeForward(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := port.AuthorizeSubmit(context.Background()); err == nil {
		t.Fatal("authorization persistence failure accepted")
	}
	if sequencer.submit != 0 || reconciler.calls != 1 {
		t.Fatalf("submit=%d reconcile=%d, want 0/1", sequencer.submit, reconciler.calls)
	}
	if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageSubmitAuthorizationUnknown || rec.SubmitUnknown {
		t.Fatalf("record = %+v, want durable submit-authorization unknown", rec)
	}

	// A process restart with an authoritative NotFound must retain the
	// ambiguity for reconciliation and must never turn it into a Submit retry.
	restarted, err := NewSnapshotQueryIntake(intake.opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 0 || sequencer.lookup != 2 || reconciler.calls != 2 {
		t.Fatalf("after restart submit=%d lookup=%d reconcile=%d, want 0/2/2", sequencer.submit, sequencer.lookup, reconciler.calls)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_ForwardAuthorized", "persist_SubmitAuthorized", "persist_SubmitAuthorizationUnknown", "lookup_submit", "reconcile", "lookup_submit", "reconcile"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortUnknownAuthorizationNeverSubmits(t *testing.T) {
	// The relay's PersistForwardUnknown fires after its own forward gate win,
	// where no Submit was ever authorized. Recording SubmitUnknown there would
	// hand recovery a Submit retry, so that boundary must stay lookup-only.
	t.Run("after forward authorization", func(t *testing.T) {
		intake, env, _, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
		port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
		if err != nil {
			t.Fatal(err)
		}
		if err := port.Prepare(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.PersistSubmitIntent(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.AuthorizeForward(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.PersistAuthorizationUnknownAndReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		// Repeating the indeterminate boundary stays reconciliation-only.
		if err := port.PersistAuthorizationUnknownAndReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if sequencer.submit != 0 || reconciler.calls != 2 {
			t.Fatalf("submit=%d reconcile=%d, want 0/2", sequencer.submit, reconciler.calls)
		}
		if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageSubmitAuthorizationUnknown || rec.SubmitUnknown || rec.LaunchAuthorization != nil {
			t.Fatalf("record = %+v, want durable SubmitAuthorizationUnknown without submit authority", rec)
		}
		if _, err := port.SubmitAfterAuthorization(context.Background()); err == nil {
			t.Fatal("unknown forward authorization allowed submit")
		}
		// A restart may only look up and fence it; it is never a Submit retry.
		restarted, err := NewSnapshotQueryIntake(intake.opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := restarted.Recover(context.Background()); err != nil {
			t.Fatal(err)
		}
		if sequencer.submit != 0 || reconciler.calls != 3 {
			t.Fatalf("after restart submit=%d reconcile=%d, want 0/3", sequencer.submit, reconciler.calls)
		}
	})

	t.Run("after submit authorization", func(t *testing.T) {
		intake, env, _, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
		port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
		if err != nil {
			t.Fatal(err)
		}
		if err := port.Prepare(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.PersistSubmitIntent(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.AuthorizeForward(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.AuthorizeSubmit(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := port.PersistAuthorizationUnknownAndReconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if sequencer.submit != 0 || reconciler.calls != 1 {
			t.Fatalf("submit=%d reconcile=%d, want 0/1", sequencer.submit, reconciler.calls)
		}
		if rec := journal.records[env.Input.Binding.StatementID]; rec.Stage != SnapshotQueryStageSubmitUnknown || !rec.SubmitUnknown {
			t.Fatalf("record = %+v, want durable SubmitUnknown", rec)
		}
		if _, err := port.SubmitAfterAuthorization(context.Background()); err == nil {
			t.Fatal("unknown authorization allowed submit")
		}
	})
}

func TestSnapshotQueryIntakePhasePortPhaseCallsAreIdempotent(t *testing.T) {
	intake, env, events, _, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []func(context.Context) error{port.Prepare, port.Prepare, port.PersistSubmitIntent, port.PersistSubmitIntent, port.AuthorizeForward, port.AuthorizeForward, port.AuthorizeSubmit, port.AuthorizeSubmit} {
		if err := phase(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := port.SubmitAfterAuthorization(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := port.SubmitAfterAuthorization(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 1 {
		t.Fatalf("submit = %d, want 1", sequencer.submit)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_ForwardAuthorized", "persist_SubmitAuthorized", "submit", "persist_Sequenced"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortRecoveredIntentNeverSubmits(t *testing.T) {
	intake, env, events, journal, sequencer, reconciler := newSnapshotQueryIntakeFixture(t)
	rec := newSnapshotQueryRecordAtIntent(env)
	journal.records[rec.StatementID] = rec
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := port.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := port.SubmitAfterAuthorization(context.Background()); err == nil {
		t.Fatal("recovered intent unexpectedly allowed submit")
	}
	if err := intake.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sequencer.submit != 0 || sequencer.lookup != 1 || reconciler.calls != 1 {
		t.Fatalf("submit=%d lookup=%d reconcile=%d, want 0/1/1", sequencer.submit, sequencer.lookup, reconciler.calls)
	}
	want := []string{"validate", "lookup_submit", "reconcile"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

func TestSnapshotQueryIntakePhasePortValidatesBeforeEffects(t *testing.T) {
	intake, env, events, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	env.InputRoot = "0xchanged"
	if _, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env); err == nil {
		t.Fatal("invalid phase input accepted")
	}
	if sequencer.submit != 0 || len(journal.records) != 0 || len(*events) != 0 {
		t.Fatalf("effects after invalid phase input: events=%v records=%v submit=%d", *events, journal.records, sequencer.submit)
	}
}

func snapshotQueryEnvelopeFixture(t *testing.T) replay.SnapshotQueryEnvelope {
	return snapshotQueryEnvelopeForAccount(t, "0xabc")
}

func snapshotQueryEnvelopeForAccount(t *testing.T, account string) replay.SnapshotQueryEnvelope {
	t.Helper()
	pin := replay.SnapshotPin{NetworkID: "net", KeeperShardID: 1, SnapshotID: "snapshot", SafeBlockSeq: 1, ManifestRoot: "manifest", StateRoot: "state", SchemaSnapshotID: "schema-snapshot", SchemaRoot: "schema-root"}
	reads := replay.SnapshotReadSet{ReadSnapshot: pin, Tables: []replay.SnapshotReadTable{{Database: "db", Table: "target", TableID: "target-id", SchemaHash: "schema"}}}
	readRoot, err := replay.SnapshotQueryReadSetRoot(reads)
	if err != nil {
		t.Fatal(err)
	}
	binding := replay.SnapshotQueryBinding{EnvelopeVersion: replay.SnapshotQueryEnvelopeVersion, InputKind: replay.SnapshotQueryInputKind, ClientAccount: account, StatementID: account + ":1:nonce", StatementKind: replay.SnapshotQueryStatementKind, NetworkID: pin.NetworkID, KeeperShardID: pin.KeeperShardID, SQLHash: replay.DigestString("INSERT INTO db.target SELECT 1"), SettingsHash: "settings", TargetTableID: "target-id", SchemaHash: "schema", RowIDProfileID: "row", ClientRevision: 1, ReadSnapshot: pin, ReadSetRoot: readRoot, SchemaSnapshotID: pin.SchemaSnapshotID, SchemaRoot: pin.SchemaRoot, LogicalDatabase: "db", QueryProfileID: "query-profile", ExecutorProfileID: "executor-profile", ReservationID: "reservation", FencingGeneration: 1}
	input := replay.SnapshotQueryInput{Binding: binding, SQL: "INSERT INTO db.target SELECT 1", ReadSet: reads}
	root, err := replay.SnapshotQueryInputRoot(input)
	if err != nil {
		t.Fatal(err)
	}
	return replay.SnapshotQueryEnvelope{Input: input, InputRoot: root, UserJWS: "original-compact-jws"}
}

// The host query-only lane never forwards a Query, so it can never produce a
// durable ForwardAuthorized record. Its durable predecessor is SubmitIntent,
// and AuthorizeSubmit is still the separate gate win it must persist before
// any sequencer effect.
func TestSnapshotQueryIntakePhasePortAuthorizeSubmitFromSubmitIntentForHostLane(t *testing.T) {
	intake, env, events, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := port.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := port.PersistSubmitIntent(ctx); err != nil {
		t.Fatal(err)
	}
	if err := port.AuthorizeSubmit(ctx); err != nil {
		t.Fatalf("host lane could not authorize submit from SubmitIntent: %v", err)
	}
	rec := journal.records[env.Input.Binding.StatementID]
	if rec.Stage != SnapshotQueryStageSubmitAuthorized || rec.LaunchAuthorization == nil || rec.ForwardAuthorization != nil {
		t.Fatalf("record = %+v, want SubmitAuthorized bound by a launch authorization and no forward authorization", rec)
	}
	got, err := port.SubmitAfterAuthorization(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.BlockSeq != 7 || sequencer.submit != 1 {
		t.Fatalf("result=%+v submit=%d", got, sequencer.submit)
	}
	want := []string{"validate", "persist_Signed", "persist_SubmitIntent", "persist_SubmitAuthorized", "submit", "persist_Sequenced"}
	if !reflect.DeepEqual(*events, want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
}

// Admitting SubmitIntent as a predecessor must not weaken the forward
// predecessor: a record that did forward still has to bind the original
// envelope before any submit authorization can become durable.
func TestSnapshotQueryIntakePhasePortAuthorizeSubmitRejectsUnboundForwardAuthorization(t *testing.T) {
	intake, env, _, journal, sequencer, _ := newSnapshotQueryIntakeFixture(t)
	rec := newSnapshotQueryRecordAtIntent(env)
	rec.Stage = SnapshotQueryStageForwardAuthorized
	rec.ForwardAuthorization = &SnapshotQueryLaunchAuthorization{
		InputRoot:         env.InputRoot,
		OriginalJWSHash:   replay.DigestString("a different original request"),
		ReservationID:     env.Input.Binding.ReservationID,
		FencingGeneration: env.Input.Binding.FencingGeneration,
	}
	journal.records[rec.StatementID] = rec
	port, err := intake.NewSnapshotQueryIntakePhasePort(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := port.AuthorizeSubmit(context.Background()); err == nil || !strings.Contains(err.Error(), "forward authorization does not bind the original envelope") {
		t.Fatalf("unbound forward authorization authorized submit: %v", err)
	}
	if got := journal.records[rec.StatementID]; got.Stage != SnapshotQueryStageForwardAuthorized || got.LaunchAuthorization != nil {
		t.Fatalf("record = %+v, want an unchanged ForwardAuthorized record", got)
	}
	if _, err := port.SubmitAfterAuthorization(context.Background()); err == nil {
		t.Fatal("unbound forward authorization allowed submit")
	}
	if sequencer.submit != 0 {
		t.Fatalf("submit = %d, want 0", sequencer.submit)
	}
}

// stageDurablePreparedOutput stages one real one-shot output through the public
// stager so the journal record and cache file are exactly what production
// writes; the journal must already hold the Sequenced record for env.
func stageDurablePreparedOutput(t *testing.T, journal SnapshotQueryJournal, env replay.SnapshotQueryEnvelope, accepted replay.SnapshotQuerySubmitResult) SnapshotQueryPrepared {
	t.Helper()
	out := &canonicalOutputFake{rows: []payloadexec.Row{{RowID: []byte{1, 2}, Values: []any{"value", int64(7)}, PartitionID: "p2", RawBytes: 9}}, root: replay.DigestString("canonical-output"), partitions: []string{"p2"}}
	result := replay.ExecutionResult{SnapshotQuery: &replay.SnapshotQueryEvidence{ExecutionOutcome: "applied", OutputRowsRoot: out.OutputRowsRoot(), OutputRowCount: out.RowCount()}, ComputedStateRoot: replay.DigestString("state")}
	p := PreparedOutputAdapter{
		JobValue:    replay.SnapshotQueryJob{BlockSeq: accepted.BlockSeq, Reservation: accepted.Reservation, Statement: replay.SnapshotQueryStatement{StatementSeq: accepted.StatementSeq, Envelope: env}},
		ResultValue: result,
		Rows:        out,
		CloseFunc:   func() error { return nil },
	}
	s, err := NewPreparedOutputStager(journal, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := s.Stage(context.Background(), SnapshotQueryPrepareRequest{Envelope: env, Accepted: accepted}, p)
	if err != nil {
		t.Fatal(err)
	}
	return prepared
}

func TestSnapshotQueryIntakeRecoverAcceptsDurablyPreparedOutput(t *testing.T) {
	intake, env, _, journal, _, _ := newSnapshotQueryIntakeFixture(t)
	accepted := snapshotQueryAcceptedResult(env)
	rec := newSnapshotQueryRecord(env)
	rec.Stage, rec.Submit, rec.HasSubmit = SnapshotQueryStageSequenced, accepted, true
	journal.records[rec.StatementID] = rec
	stageDurablePreparedOutput(t, journal, env, accepted)
	if got := journal.records[rec.StatementID].Stage; got != SnapshotQueryStagePreparedOutput {
		t.Fatalf("fixture stage=%q, want PreparedOutput", got)
	}
	if err := intake.Recover(context.Background()); err != nil {
		t.Fatalf("recovery aborted on a durably staged output: %v", err)
	}
	if got := journal.records[rec.StatementID]; got.Stage != SnapshotQueryStagePreparedOutput || got.PreparedOutput == nil {
		t.Fatalf("recovery altered the staged record: %+v", got)
	}
}

func TestSnapshotQueryIntakeResubmitOfPreparedOutputReturnsAcceptedWithoutSequencer(t *testing.T) {
	intake, env, events, journal, _, _ := newSnapshotQueryIntakeFixture(t)
	accepted := snapshotQueryAcceptedResult(env)
	rec := newSnapshotQueryRecord(env)
	rec.Stage, rec.Submit, rec.HasSubmit = SnapshotQueryStageSequenced, accepted, true
	journal.records[rec.StatementID] = rec
	stageDurablePreparedOutput(t, journal, env, accepted)
	before := len(*events)
	got, err := intake.Submit(context.Background(), env, snapshotQueryFakeGate{events: events, win: true})
	if err != nil {
		t.Fatalf("re-submit of a staged statement: %v", err)
	}
	if got.StatementID != rec.StatementID || got.InputRoot != env.InputRoot || got.BlockSeq != accepted.BlockSeq {
		t.Fatalf("result=%+v, want the accepted sequence for %s", got, rec.StatementID)
	}
	for _, e := range (*events)[before:] {
		if strings.Contains(e, "submit") {
			t.Fatalf("re-submit reached the sequencer: %v", (*events)[before:])
		}
	}
	if journal.records[rec.StatementID].Stage != SnapshotQueryStagePreparedOutput {
		t.Fatalf("stage=%q, want unchanged PreparedOutput", journal.records[rec.StatementID].Stage)
	}
}

func TestSnapshotQueryIntakeRecoverRefusesTamperedPreparedOutputCache(t *testing.T) {
	intake, env, _, journal, _, _ := newSnapshotQueryIntakeFixture(t)
	accepted := snapshotQueryAcceptedResult(env)
	rec := newSnapshotQueryRecord(env)
	rec.Stage, rec.Submit, rec.HasSubmit = SnapshotQueryStageSequenced, accepted, true
	journal.records[rec.StatementID] = rec
	prepared := stageDurablePreparedOutput(t, journal, env, accepted)
	if err := os.WriteFile(prepared.CachePath, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := intake.Recover(context.Background())
	if err == nil || !strings.Contains(err.Error(), "prepared output cache") {
		t.Fatalf("tampered cache recovered: %v", err)
	}
	if journal.records[rec.StatementID].Stage != SnapshotQueryStagePreparedOutput {
		t.Fatalf("stage=%q, want unchanged PreparedOutput", journal.records[rec.StatementID].Stage)
	}
}

// TestSnapshotQueryIntakeRecoverRefusesInconsistentPreparedOutputRecord covers
// the individual guards inside recoverPreparedOutput beyond the cache-tamper
// case above: a durably staged record whose own fields have gone inconsistent
// (SubmitUnknown, a projection that no longer looks like a pending claim, a
// projection whose BlockSeq no longer matches the accepted submit, or a submit
// that is no longer durably marked) must fail closed and must never rewrite
// the journal record while doing so.
func TestSnapshotQueryIntakeRecoverRefusesInconsistentPreparedOutputRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*SnapshotQueryJournalRecord)
	}{
		{"submit unknown", func(r *SnapshotQueryJournalRecord) {
			r.SubmitUnknown = true
		}},
		{"projection carries a capacity reservation", func(r *SnapshotQueryJournalRecord) {
			p := *r.PreparedOutput
			p.CapacityReservationID = "capacity"
			r.PreparedOutput = &p
		}},
		{"projection block seq no longer matches the accepted submit", func(r *SnapshotQueryJournalRecord) {
			p := *r.PreparedOutput
			p.BlockSeq++
			r.PreparedOutput = &p
		}},
		{"submit no longer durable", func(r *SnapshotQueryJournalRecord) {
			r.HasSubmit = false
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intake, env, _, journal, _, _ := newSnapshotQueryIntakeFixture(t)
			accepted := snapshotQueryAcceptedResult(env)
			rec := newSnapshotQueryRecord(env)
			rec.Stage, rec.Submit, rec.HasSubmit = SnapshotQueryStageSequenced, accepted, true
			journal.records[rec.StatementID] = rec
			stageDurablePreparedOutput(t, journal, env, accepted)

			mutated := journal.records[rec.StatementID]
			tc.mutate(&mutated)
			journal.records[rec.StatementID] = mutated

			if err := intake.Recover(context.Background()); err == nil {
				t.Fatal("inconsistent prepared output record recovered without error")
			}
			if got := journal.records[rec.StatementID]; got.Stage != SnapshotQueryStagePreparedOutput || !reflect.DeepEqual(got, mutated) {
				t.Fatalf("record changed during a refused recovery: got %+v, want %+v", got, mutated)
			}
		})
	}
}
