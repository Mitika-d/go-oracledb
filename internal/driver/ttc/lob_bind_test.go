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
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"

	"github.com/oracle/go-oracledb/v26/internal/common"
	driverCommon "github.com/oracle/go-oracledb/v26/internal/driver/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	publiclob "github.com/oracle/go-oracledb/v26/oracle/datatype/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

type testLOBBindProvider struct {
	handle internallob.LOBHandle
	err    error
}

func (provider *testLOBBindProvider) LocatorForBind() (internallob.LOBHandle, error) {
	return provider.handle, provider.err
}

// registerLOBBindTestHandle registers a persistent handle for bind validation.
func registerLOBBindTestHandle(t *testing.T, shelf *ttiShelf[driverCommon.MessageType], kind internallob.Kind) *lobHandle {
	t.Helper()
	return registerTestLOBHandle(t, lobSessionFor(shelf, newTestSessionContext()), kind, nil)
}

// TestLobBindPipeline_CheckNamedValueAcceptsLocator verifies database/sql
// preserves typed locator providers and that preparation reports provider errors.
func TestLobBindPipeline_CheckNamedValueAcceptsLocator(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	handle := registerLOBBindTestHandle(t, shelf, internallob.BLOB)
	namedValue := &driver.NamedValue{Ordinal: 1, Value: &testLOBBindProvider{handle: handle}}
	if err := checkNamedValue(namedValue); err != nil {
		t.Fatalf("checkNamedValue(locator provider) returned error: %v", err)
	}
	if _, ok := namedValue.Value.(*testLOBBindProvider); !ok {
		t.Fatalf("checkNamedValue changed locator provider to %T", namedValue.Value)
	}
	if err := checkNamedValue(&driver.NamedValue{Ordinal: 1, Value: handle}); err != driver.ErrSkip {
		t.Fatalf("checkNamedValue(bare handle) = %v, want driver.ErrSkip", err)
	}

	providerErr := errors.New("locator unavailable")
	namedValue = &driver.NamedValue{Ordinal: 1, Value: &testLOBBindProvider{err: providerErr}}
	if err := checkNamedValue(namedValue); err != nil {
		t.Fatalf("checkNamedValue(locator provider error) = %v, want nil until preparation", err)
	}
	if _, err := prepareLOBLocatorBinds(shelf, newTestSessionContext(), []driver.NamedValue{*namedValue}); !errors.Is(err, providerErr) {
		t.Fatalf("prepareLOBLocatorBinds(locator provider error) = %v, want %v", err, providerErr)
	}

	var nilBlob *publiclob.Blob
	_, err := prepareLOBLocatorBinds(shelf, newTestSessionContext(), []driver.NamedValue{{Ordinal: 1, Value: nilBlob}})
	requireErrorCode(t, err, oracleErrors.InvalidLobSource)
}

// TestLobBindPipeline_PrepareTypedLOBLocatorBinds verifies that TTC selects
// the bind type from the handle and adjusts only the private CLOB copy.
func TestLobBindPipeline_PrepareTypedLOBLocatorBinds(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	sessionContext := newTestSessionContext()
	tests := []struct {
		name             string
		kind             internallob.Kind
		bindType         reflect.Type
		varyingWidthFlag bool
	}{
		{name: "BLOB", kind: internallob.BLOB, bindType: reflect.TypeFor[blobLocatorBind]()},
		{name: "CLOB", kind: internallob.CLOB, bindType: reflect.TypeFor[clobLocatorBind](), varyingWidthFlag: true},
		{name: "NCLOB", kind: internallob.NCLOB, bindType: reflect.TypeFor[nclobLocatorBind]()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handle := registerLOBBindTestHandle(t, shelf, test.kind)
			locator := handle.locator.locatorBytes
			locator[koll3FlagOffset] = 0x01
			provider := &testLOBBindProvider{handle: handle}
			args := []driver.NamedValue{{Name: "value", Ordinal: 1, Value: provider}}
			prepared, err := prepareLOBLocatorBinds(shelf, sessionContext, args)
			if err != nil {
				t.Fatalf("prepareLOBLocatorBinds returned error: %v", err)
			}
			if args[0].Value != provider || prepared[0].Name != args[0].Name || prepared[0].Ordinal != args[0].Ordinal {
				t.Fatalf("original argument or placeholder changed: args = %v, prepared = %v", args, prepared)
			}

			if got := reflect.TypeOf(prepared[0].Value); got != test.bindType {
				t.Fatalf("prepared bind type = %v, want %v", got, test.bindType)
			}
			encoded, err := encodeLOBLocatorBind(prepared[0].Value)
			if err != nil || len(encoded) != len(locator) {
				t.Fatalf("encoded locator = (% X, %v), want %d bytes", encoded, err, len(locator))
			}
			if got := encoded[koll3FlagOffset]&kolblVaryingWidthFlag != 0; got != test.varyingWidthFlag {
				t.Fatalf("prepared %s varying-width flag = %t, want %t", test.name, got, test.varyingWidthFlag)
			}
			if &encoded[0] == &locator[0] {
				t.Fatal("prepared bind shares the handle's locator bytes")
			}
			if locator[koll3FlagOffset] != 0x01 {
				t.Fatalf("preparing a %s snapshot changed the original locator flags", test.name)
			}
		})
	}
}

// TestLobBindPipeline_RejectsInvalidLocatorMetadata ensures a locator cannot
// be bound through another session or with incomplete metadata.
func TestLobBindPipeline_RejectsInvalidLocatorMetadata(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	sessionContext := newTestSessionContext()
	foreign := registerLOBBindTestHandle(t, newShelf[driverCommon.MessageType](), internallob.BLOB)
	// Simulate a damaged locator after registration. An empty locator cannot
	// be registered through the normal row transfer path.
	missingLocator := registerLOBBindTestHandle(t, shelf, internallob.BLOB)
	missingLocator.locator = nil
	unknown := registerLOBBindTestHandle(t, shelf, internallob.Unknown)
	testCases := []struct {
		name     string
		handle   internallob.LOBHandle
		wantCode oracleErrors.ErrorCode
	}{
		{name: "foreign session", handle: foreign, wantCode: oracleErrors.InvalidLobSource},
		{name: "missing locator", handle: missingLocator, wantCode: oracleErrors.InvalidLOBBuffer},
		{name: "invalid kind", handle: unknown, wantCode: oracleErrors.InvalidLobSource},
		{name: "missing handle", wantCode: oracleErrors.InvalidLobSource},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := bindLOBLocatorValue(shelf, sessionContext, test.handle)
			requireErrorCode(t, err, test.wantCode)
		})
	}

	t.Run("unsupported NCLOB character set", func(t *testing.T) {
		sessionContext := newTestSessionContext()
		sessionContext.SetSessionCharacterSets(al32Utf8CharSet, utf8CharSet)
		handle := registerLOBBindTestHandle(t, shelf, internallob.NCLOB)
		_, err := bindLOBLocatorValue(shelf, sessionContext, handle)
		requireErrorCode(t, err, oracleErrors.UnsupportedCharacterSet)
	})
}

// TestLobBindPipeline_InvalidatesHandlesAcrossCheckouts verifies that a new
// checkout on the same shelf accepts only its own registered locators.
func TestLobBindPipeline_InvalidatesHandlesAcrossCheckouts(t *testing.T) {
	t.Parallel()
	shelf := newShelf[driverCommon.MessageType]()
	sessionContext := newTestSessionContext()
	first := registerLOBBindTestHandle(t, shelf, internallob.BLOB)
	released := registerLOBBindTestHandle(t, shelf, internallob.BLOB)

	released.UnregisterLOBHandle()
	_, err := bindLOBLocatorValue(shelf, sessionContext, released)
	requireErrorCode(t, err, oracleErrors.LobValueInvalidated)
	if _, err := bindLOBLocatorValue(shelf, sessionContext, first); err != nil {
		t.Fatalf("bind unreleased handle: %v", err)
	}

	shelf.lobState.endCheckout()
	next := registerLOBBindTestHandle(t, shelf, internallob.BLOB)
	_, err = bindLOBLocatorValue(shelf, sessionContext, first)
	requireErrorCode(t, err, oracleErrors.LobValueInvalidated)
	if _, err := bindLOBLocatorValue(shelf, sessionContext, next); err != nil {
		t.Fatalf("bind handle on new checkout: %v", err)
	}

	shelf.lobState.markInvalid()
	_, err = bindLOBLocatorValue(shelf, sessionContext, next)
	requireErrorCode(t, err, oracleErrors.LobValueInvalidated)
}

// TestLobBindPipeline_PrepareLOBLocatorBindsSkipsOrdinaryValues verifies
// ordinary statements keep their original argument slice and need no work.
func TestLobBindPipeline_PrepareLOBLocatorBindsSkipsOrdinaryValues(t *testing.T) {
	t.Parallel()

	args := []driver.NamedValue{{Ordinal: 1, Value: int64(7)}}
	prepared, err := prepareLOBLocatorBinds(newShelf[driverCommon.MessageType](), newTestSessionContext(), args)
	if err != nil || &prepared[0] != &args[0] {
		t.Fatalf("ordinary bind preparation = (%v, %v), want original args", prepared, err)
	}
}

// TestLobBindPipeline_LocalBindErrorKeepsSession checks that a placeholder
// error leaves the locator valid because no request has been sent.
func TestLobBindPipeline_LocalBindErrorKeepsSession(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	sessionContext := newTestSessionContext()
	provider := &testLOBBindProvider{handle: registerLOBBindTestHandle(t, shelf, internallob.BLOB)}
	args := []driver.NamedValue{{Name: "wrong_name", Ordinal: 1, Value: provider}}

	exec, err := newStatement(shelf, sessionContext, "INSERT INTO sample (payload) VALUES (:payload)")
	if err != nil {
		t.Fatal(err)
	}
	_, err = exec.ExecContext(context.Background(), args)
	requireErrorCode(t, err, oracleErrors.StatementParsingNameNotFound)
	if shelf.lobState.isInvalid() {
		t.Fatal("local exec bind error invalidated the LOB session")
	}

	query, err := newStatement(shelf, sessionContext, "SELECT :payload FROM DUAL")
	if err != nil {
		t.Fatal(err)
	}
	_, err = query.QueryContext(context.Background(), args)
	requireErrorCode(t, err, oracleErrors.StatementParsingNameNotFound)
	if shelf.lobState.isInvalid() {
		t.Fatal("local query bind error invalidated the LOB session")
	}
}

// TestLobBindPipeline_FinishLocatorBindExecution verifies only ambiguous
// failures involving typed locators invalidate the physical session.
func TestLobBindPipeline_FinishLocatorBindExecution(t *testing.T) {
	t.Parallel()

	bindMessages := []driverCommon.Message[driverCommon.MessageType]{
		&tTIrxd{bindValues: []encodedBindValue{{metadata: bindValueMetadata{goType: reflect.TypeFor[blobLocatorBind]()}}}},
	}
	t.Run("success", func(t *testing.T) {
		shelf := newShelf[driverCommon.MessageType]()
		finishLOBLocatorBindExecution(shelf, bindMessages, nil)
		if shelf.lobState.isInvalid() {
			t.Fatal("successful locator exchange invalidated the session")
		}
	})
	t.Run("terminal Oracle error", func(t *testing.T) {
		shelf := newShelf[driverCommon.MessageType]()
		serverErr := common.NewOracleError(oracleErrors.ErrorCode("ORA-00001"), nil)
		finishLOBLocatorBindExecution(shelf, bindMessages, serverErr)
		if shelf.lobState.isInvalid() {
			t.Fatal("terminal Oracle error invalidated the session")
		}
	})
	t.Run("ambiguous transport error", func(t *testing.T) {
		shelf := newShelf[driverCommon.MessageType]()
		transportErr := common.NewOracleError(oracleErrors.StreamerReadError, errors.New("EOF"))
		finishLOBLocatorBindExecution(shelf, bindMessages, transportErr)
		if !shelf.lobState.isInvalid() {
			t.Fatal("ambiguous locator exchange left the session valid")
		}
	})
	t.Run("ambiguous NCLOB exchange", func(t *testing.T) {
		shelf := newShelf[driverCommon.MessageType]()
		bindMessages := []driverCommon.Message[driverCommon.MessageType]{
			&tTIrxd{bindValues: []encodedBindValue{{metadata: bindValueMetadata{goType: reflect.TypeFor[nclobLocatorBind]()}}}},
		}
		finishLOBLocatorBindExecution(shelf, bindMessages, common.NewOracleError(oracleErrors.StreamerReadError, errors.New("EOF")))
		if !shelf.lobState.isInvalid() {
			t.Fatal("ambiguous NCLOB exchange left the session valid")
		}
	})
	if isTerminalOracleError(common.NewOracleError(oracleErrors.RunExecError, common.NewOracleError(oracleErrors.ErrorCode("ORA-00001"), nil))) {
		t.Fatal("wrapped Oracle error was treated as a terminal TTC response")
	}
}

// TestLobBindPipeline_UsesBindCodecRegistry verifies locator bytes and OACs
// flow through the registered bind encoder, wrapper, and OAC factory.
func TestLobBindPipeline_UsesBindCodecRegistry(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	registerTestCodecs(shelf, 20)
	processor := statementProcessor{shelf: shelf}
	locator := driverCommon.B1Array("locator")
	tests := []struct {
		name        string
		value       driver.Value
		dataType    DtyType
		charsetForm driverCommon.UB1
		charsetID   driverCommon.UB2
	}{
		{name: "BLOB", value: blobLocatorBind{locator: locator}, dataType: DtyBlob},
		{name: "CLOB", value: clobLocatorBind{locator: locator}, dataType: DtyClob, charsetForm: FormChar, charsetID: al32Utf8CharSet},
		{name: "NCLOB", value: nclobLocatorBind{locator: locator}, dataType: DtyClob, charsetForm: FormNChar, charsetID: al16Utf16CharSet},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rows, metadata, oacs, err := prepareBindDataForTest(&processor, []driver.Value{test.value})
			if err != nil {
				t.Fatalf("prepare LOB bind: %v", err)
			}
			encoder, err := shelf.GetCodecFactory().getEncoderForGoType(metadata[0])
			if err != nil {
				t.Fatalf("get LOB encoder: %v", err)
			}

			buffer, marshaller := newMarshalEngine(driverCommon.BIG_ENDIAN, B4, Native, 128)
			if err := encoder.wrapColumn(context.Background(), marshaller, rows[0][0]); err != nil {
				t.Fatalf("wrap LOB locator: %v", err)
			}
			wire := buffer.bytes[:buffer.currentWritePosition]
			if !bytes.HasSuffix(wire, []byte("locator")) || len(wire) <= len("locator") {
				t.Fatalf("LOB locator wire bytes = %v, want length-prefixed CLR ending in locator", wire)
			}

			oac := oacs[0].(*tTIoac)
			if DtyType(oac.dataType) != test.dataType || oac.characterSetForm != test.charsetForm || oac.characterSetID != test.charsetID {
				t.Fatalf("LOB bind OAC = %+v, want type=%v form=%d charset=%d", oac, test.dataType, test.charsetForm, test.charsetID)
			}
		})
	}
}

// TestLobBindPipeline_ResendsOACWhenLOBCharsetChanges checks a prepared
// statement resends bind metadata when a CLOB bind changes to an NCLOB bind.
func TestLobBindPipeline_ResendsOACWhenLOBCharsetChanges(t *testing.T) {
	t.Parallel()

	previous := newTTIOacClobBind()
	current := newTTIOacNClobBind()
	processor := statementProcessor{previousOacs: []driverCommon.Marshallable{previous}}

	if !processor.needToSendOACs([]driverCommon.Marshallable{current}) {
		t.Fatal("needToSendOACs = false, want resend when LOB character-set form changes")
	}
}

// TestLobBindPipeline_RejectsFreedTemporaryLocator verifies that a temporary
// handle obtained before Free cannot be bound after it is released.
func TestLobBindPipeline_RejectsFreedTemporaryLocator(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	loc := newTestTemporaryLocator(101)
	handle := registerTemporaryLOBForTest(t, shelf, loc)
	if err := handle.Free(); err != nil {
		t.Fatalf("free temporary locator: %v", err)
	}
	_, err := bindLOBLocatorValue(shelf, newTestSessionContext(), handle)
	requireErrorCode(t, err, oracleErrors.LobValueInvalidated)
}
