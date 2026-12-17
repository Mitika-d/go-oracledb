/*
** Copyright (c) 2026 Oracle and/or its affiliates.
**
** The Universal Permissive License (UPL), Version 1.0
**
** Subject to the condition set forth below, permission is hereby granted to any
** person obtaining a copy of this software, associated documentation and/or data
** (collectively the "Software"), free of charge and under any and all copyright
** rights in the Software, and any and all patent rights owned or freely
** licensable by each licensor hereunder covering either (i) the unmodified
** Software as contributed to or provided by such licensor, or (ii) the Larger
** Works (as defined below), to deal in both
**
** (a) the Software, and
** (b) any piece of software and/or hardware listed in the lrgrwrks.txt file if
** one is included with the Software (each a "Larger Work" to which the Software
** is contributed by such licensors),
**
** without restriction, including without limitation the rights to copy, create
** derivative works of, display, perform, and distribute the Software and make,
** use, sell, offer for sale, import, export, have made, and have sold the
** Software and the Larger Work(s), and to sublicense the foregoing rights on
** either these or other terms.
**
** This license is subject to the following condition:
** The above copyright notice and either this complete permission notice or at
** a minimum a reference to the UPL must be included in all copies or
** substantial portions of the Software.
**
** THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
** IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
** FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
** AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
** LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
** OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
** SOFTWARE.
 */

package ttc

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/oracle/go-oracledb/v26/internal/driver/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// TestLobSession_RejectsUnsupportedKind verifies every session dispatch method
// rejects an unsupported kind before it reaches a type-specific executor.
func TestLobSession_RejectsUnsupportedKind(t *testing.T) {
	t.Parallel()
	session := lobSessionFor(newShelf[common.MessageType](), newTestSessionContext())
	ctx := context.Background()
	unsupported := internallob.Kind(99)
	loc := newTestTemporaryLocator(73)
	cases := []struct {
		name string
		call func() error
	}{
		{name: "createTemporary", call: func() error { _, err := session.createTemporary(ctx, unsupported); return err }},
		{name: "read", call: func() error { _, _, err := session.read(ctx, unsupported, loc, 1, 0); return err }},
		{name: "write", call: func() error { _, err := session.write(ctx, unsupported, loc, nil); return err }},
		{name: "decodeTextPrefix", call: func() error { _, _, _, err := session.decodeTextPrefix(unsupported, loc, nil, false); return err }},
		{name: "length", call: func() error { _, err := session.length(ctx, unsupported, loc); return err }},
		{name: "chunkSize", call: func() error { _, err := session.chunkSize(ctx, unsupported, loc); return err }},
		{name: "trim", call: func() error { _, err := session.trim(ctx, unsupported, loc, 1); return err }},
		{name: "open", call: func() error { _, err := session.open(ctx, unsupported, loc, lobOpenModeReadOnly); return err }},
		{name: "close", call: func() error { return session.close(ctx, unsupported, loc) }},
		{name: "isOpen", call: func() error { _, err := session.isOpen(ctx, unsupported, loc); return err }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var coded oracleErrors.SQLError
			err := tc.call()
			if err == nil || !errors.As(err, &coded) || coded.ErrorCode() != string(oracleErrors.UnsupportedLobOperation) {
				t.Fatalf("unsupported kind error = %v, want %s", err, oracleErrors.UnsupportedLobOperation)
			}
		})
	}
}

// TestLobSession_RejectsInvalidOperationOptionsAndKinds verifies invalid
// modes, text data, and BLOB text options are rejected before a TTC exchange.
func TestLobSession_RejectsInvalidOperationOptionsAndKinds(t *testing.T) {
	t.Parallel()
	session := lobSessionFor(newShelf[common.MessageType](), newTestSessionContext())
	loc := newTestTemporaryLocator(74)
	tests := []struct {
		name     string
		call     func() error
		want     oracleErrors.ErrorCode
		wantKind string
	}{
		{
			name: "BLOB read with UTF-16 carry",
			call: func() error {
				_, _, err := session.read(context.Background(), internallob.BLOB, loc, 1, 0xD83D)
				return err
			},
			want: oracleErrors.InvalidLOBBuffer,
		},
		{
			name: "unsupported open mode",
			call: func() error {
				_, err := session.open(context.Background(), internallob.BLOB, loc, lobOpenMode(99))
				return err
			},
			want: oracleErrors.UnsupportedLobOperation,
		},
		{
			name: "BLOB prefix decode",
			call: func() error {
				_, _, _, err := session.decodeTextPrefix(internallob.BLOB, loc, nil, false)
				return err
			},
			want: oracleErrors.UnsupportedLobOperation,
		},
		{
			name: "CLOB write with invalid UTF-8",
			call: func() error {
				_, err := session.write(context.Background(), internallob.CLOB, loc, []byte{0xff})
				return err
			},
			want:     oracleErrors.InvalidLOBBuffer,
			wantKind: "CLOB",
		},
		{
			name: "NCLOB write with invalid UTF-8",
			call: func() error {
				_, err := session.write(context.Background(), internallob.NCLOB, loc, []byte{0xc3, 0x28})
				return err
			},
			want:     oracleErrors.InvalidLOBBuffer,
			wantKind: "NCLOB",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.call()
			requireErrorCode(t, err, test.want)
			if test.wantKind != "" && !strings.Contains(err.Error(), "("+test.wantKind+")") {
				t.Errorf("error = %v, want LOB kind %s", err, test.wantKind)
			}
		})
	}
}

// TestLobSession_CreateTemporaryReturnsExecutorError verifies create errors
// are returned to the caller without fabricating a locator.
func TestLobSession_CreateTemporaryReturnsExecutorError(t *testing.T) {
	t.Parallel()
	session, streamer := newLobSessionRPCFixture(t)
	wantErr := errors.New("temporary LOB create flush failed")
	streamer.flushErr = wantErr
	if locator, err := session.createTemporary(context.Background(), internallob.BLOB); !errors.Is(err, wantErr) || locator != nil {
		t.Fatalf("createTemporary = (%v, %v), want nil locator and %v", locator, err, wantErr)
	}
}

// TestLobSession_DecodeTextPrefixEmptyPayload verifies a valid character-LOB
// prefix with no bytes decodes as empty data without a TTC exchange.
func TestLobSession_DecodeTextPrefixEmptyPayload(t *testing.T) {
	t.Parallel()
	session := lobSessionFor(newShelf[common.MessageType](), newTestSessionContext())
	data, logical, carry, err := session.decodeTextPrefix(internallob.CLOB, newTestTemporaryLocator(75), nil, false)
	if err != nil {
		t.Fatalf("decode empty prefix: %v", err)
	}
	if len(data) != 0 || logical != 0 || carry != 0 {
		t.Fatalf("decode empty prefix = (%q, %d, %#x), want empty data and zero units/carry", data, logical, carry)
	}
}

// TestLobSession_SharesSessionExecutors verifies that a row stream and a
// typed handle share dispatch, even when the physical connection is reused.
func TestLobSession_SharesSessionExecutors(t *testing.T) {
	t.Parallel()
	rows := newLobTestRows()
	stream, err := newStreamedLob(rows, DtyBlob, nil, lobColumnContext{LobLocator: newTestLocator(false)})
	if err != nil {
		t.Fatalf("create row-scoped stream: %v", err)
	}
	conn := &connection{shelf: rows.shelf, sessCtx: rows.sessionContext, _isValid: true}
	checkout, err := conn.LOBCheckout()
	if err != nil {
		t.Fatalf("get checkout: %v", err)
	}
	value, err := stream.TakePersistentLocator(internallob.BLOB, checkout)
	if err != nil {
		t.Fatalf("take persistent locator: %v", err)
	}
	handle := value.Handle.(*lobHandle)
	if handle.checkout.session != stream.session {
		t.Fatal("row stream and typed handle use different LOB sessions")
	}

	if err := rows.Close(); err != nil {
		t.Fatalf("close rows: %v", err)
	}
	rows.shelf.lobState.endCheckout()
	next, err := conn.LOBCheckout()
	if err != nil {
		t.Fatalf("get checkout after pool return: %v", err)
	}
	if next == handle.checkout || next.(*lobCheckout).session != stream.session {
		t.Fatal("pool reuse did not create a new checkout of the same LOB session")
	}
}

// newLobSessionRPCFixture creates a session backed by the deterministic LOB
// message factory and fake streamer used by executor tests. Each operation gets
// a fresh fixture because the fake streamer consumes its response messages.
func newLobSessionRPCFixture(t *testing.T) (*lobSession, *fakeStreamer) {
	t.Helper()
	ttcShelf := newShelf[common.MessageType]()
	fixtureShelf, _, _ := newLobTestShelf(8192)
	ttcShelf.RegisterMessageFactory(fixtureShelf.GetMessageFactory())
	factory := ttcShelf.GetMessageFactory().(Factory)
	rpa, err := factory.GetMessageForFunction(TTIRPA, oLobOps)
	if err != nil {
		t.Fatalf("GetMessageForFunction: %v", err)
	}
	streamer := &fakeStreamer{
		events:    []common.Message[common.MessageType]{rpa, &mockOer{}},
		preHooks:  make(map[common.MessageType]StreamerPreUnmarshallCallback),
		postHooks: make(map[common.MessageType]StreamerPostUnmarshallCallback),
		// A zero response is valid for every dispatcher operation and avoids
		// claiming bytes that the one-byte read fixture did not return.
		lobRpaAmounts: []common.UB8{0},
	}
	ttcShelf.RegisterMessageStreamer(streamer)
	session := lobSessionFor(ttcShelf, newTestSessionContext())
	return session, streamer
}

// TestLobSession_DispatchesAllLOBOperations verifies every supported kind and
// session operation sends the expected OLOBOPS operation code.
func TestLobSession_DispatchesAllLOBOperations(t *testing.T) {
	t.Parallel()
	type operationCase struct {
		name string
		want lobOperationCode
		call func(context.Context, *lobSession, internallob.Kind, *locator) error
	}
	kinds := []struct {
		name string
		kind internallob.Kind
	}{
		{name: "BLOB", kind: internallob.BLOB},
		{name: "CLOB", kind: internallob.CLOB},
		{name: "NCLOB", kind: internallob.NCLOB},
	}
	operations := []operationCase{
		{name: "createTemporary", want: kplobTmpCreate, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, _ *locator) error {
			_, err := session.createTemporary(ctx, kind)
			return err
		}},
		{name: "read", want: kplobRead, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, _, err := session.read(ctx, kind, loc, 1, 0)
			return err
		}},
		{name: "write", want: kplobWrite, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, err := session.write(ctx, kind, loc, []byte("A"))
			return err
		}},
		{name: "length", want: kplobGetLength, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, err := session.length(ctx, kind, loc)
			return err
		}},
		{name: "chunkSize", want: kplobPageSize, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, err := session.chunkSize(ctx, kind, loc)
			return err
		}},
		{name: "trim", want: kplobTrim, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, err := session.trim(ctx, kind, loc, 1)
			return err
		}},
		{name: "open", want: kplobOpen, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, err := session.open(ctx, kind, loc, lobOpenModeReadWrite)
			return err
		}},
		{name: "close", want: kplobClose, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			return session.close(ctx, kind, loc)
		}},
		{name: "isOpen", want: kplobIsOpen, call: func(ctx context.Context, session *lobSession, kind internallob.Kind, loc *locator) error {
			_, err := session.isOpen(ctx, kind, loc)
			return err
		}},
	}

	for _, operation := range operations {
		operation := operation
		t.Run(operation.name, func(t *testing.T) {
			for _, lobKind := range kinds {
				lobKind := lobKind
				t.Run(lobKind.name, func(t *testing.T) {
					session, streamer := newLobSessionRPCFixture(t)
					loc := newLocator(newTestLocator(false), 1)
					if err := operation.call(context.Background(), session, lobKind.kind, loc); err != nil {
						t.Fatalf("%s %s: %v", lobKind.name, operation.name, err)
					}
					if streamer.definition == nil {
						t.Fatalf("%s %s did not push a LOB definition", lobKind.name, operation.name)
					}
					if got := streamer.definition.operation; got != operation.want {
						t.Fatalf("%s %s operation = %v, want %v", lobKind.name, operation.name, got, operation.want)
					}
				})
			}
		})
	}
}

// TestLobSession_AbandonSessionDiscardsPendingFrees verifies that an unsafe
// exchange invalidates the LOB session and clears its pending cleanup.
func TestLobSession_AbandonSessionDiscardsPendingFrees(t *testing.T) {
	t.Parallel()
	firstShelf := newShelf[common.MessageType]()
	handle := registerTemporaryLOBForTest(t, firstShelf, newTestTemporaryLocator(73))
	if err := handle.Free(); err != nil {
		t.Fatalf("queue standalone locator: %v", err)
	}

	recorder := &lobFreeEventRecorder{}
	firstShelf.getEventService().register(recorder, streamerStaleEvent)
	abandonLobSession(firstShelf)
	if !firstShelf.lobState.isInvalid() {
		t.Fatal("abandoned LOB session was not invalidated")
	}
	if firstShelf.lobState.hasPendingFrees() {
		t.Fatal("abandoned LOB session retained pending frees")
	}
	if len(recorder.events) != 1 || recorder.events[0] != streamerStaleEvent {
		t.Fatalf("events = %v, want [streamerStaleEvent]", recorder.events)
	}
}

// TestLobSession_InitializesAndCachesExecutors verifies that one physical
// session lazily reuses one executor per LOB family.
func TestLobSession_InitializesAndCachesExecutors(t *testing.T) {
	t.Parallel()

	shelf := newShelf[common.MessageType]()
	session := shelf.lobState
	if session.isInvalid() {
		t.Fatal("new LOB session is invalidated")
	}
	if session.blobExecutor != nil || session.clobExecutor != nil {
		t.Fatal("new LOB session initialized executors before use")
	}

	sessionContext := newTestSessionContext()
	first := lobSessionFor(shelf, sessionContext)
	blob, clob := first.blobExecutor, first.clobExecutor
	second := lobSessionFor(shelf, sessionContext)
	if first != session || second != first {
		t.Fatal("the TTC shelf did not reuse its LOB session")
	}
	if blob == nil || clob == nil || second.blobExecutor != blob || second.clobExecutor != clob {
		t.Fatal("the LOB session did not initialize and cache its executors")
	}
}

// TestLobSession_ConcurrentExecutorInitialization verifies simultaneous
// first requests share one executor of each LOB family.
func TestLobSession_ConcurrentExecutorInitialization(t *testing.T) {
	t.Parallel()

	shelf := newShelf[common.MessageType]()
	sessionContext := newTestSessionContext()
	const callers = 16
	type executors struct {
		blob *blobExecutor
		clob *clobExecutor
	}
	start := make(chan struct{})
	results := make(chan executors, callers)
	for range callers {
		go func() {
			<-start
			session := lobSessionFor(shelf, sessionContext)
			results <- executors{
				blob: session.blobExecutor,
				clob: session.clobExecutor,
			}
		}()
	}
	close(start)
	first := <-results
	if first.blob == nil || first.clob == nil {
		t.Fatal("concurrent initialization returned nil executor")
	}
	for range callers - 1 {
		got := <-results
		if got.blob != first.blob || got.clob != first.clob {
			t.Fatal("concurrent initialization returned different executors")
		}
	}
}
