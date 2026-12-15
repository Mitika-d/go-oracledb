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

type testLOBLocatorBindValueProvider struct {
	value    internallob.LOBLocatorBindValue
	err      error
	snapshot []byte // Captures the returned slice for the ownership assertion.
}

func (provider *testLOBLocatorBindValueProvider) LocatorForBind() (internallob.LOBLocatorBindValue, error) {
	value := provider.value
	value.Locator = bytes.Clone(value.Locator)
	provider.snapshot = value.Locator
	return value, provider.err
}

// TestLobBindPipeline_CheckNamedValueAcceptsLocator verifies database/sql
// preserves typed locator providers and that preparation reports provider errors.
func TestLobBindPipeline_CheckNamedValueAcceptsLocator(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	locator := internallob.LOBLocatorBindValue{
		SessionKey: shelf,
		Kind:       internallob.BLOB,
		Locator:    []byte{1, 2, 3},
	}
	namedValue := &driver.NamedValue{Ordinal: 1, Value: &testLOBLocatorBindValueProvider{value: locator}}
	if err := checkNamedValue(namedValue); err != nil {
		t.Fatalf("checkNamedValue(locator provider) returned error: %v", err)
	}
	if _, ok := namedValue.Value.(*testLOBLocatorBindValueProvider); !ok {
		t.Fatalf("checkNamedValue changed locator provider to %T", namedValue.Value)
	}
	if err := checkNamedValue(&driver.NamedValue{Ordinal: 1, Value: locator}); err != driver.ErrSkip {
		t.Fatalf("checkNamedValue(bare snapshot) = %v, want driver.ErrSkip", err)
	}

	providerErr := errors.New("locator unavailable")
	namedValue = &driver.NamedValue{Ordinal: 1, Value: &testLOBLocatorBindValueProvider{err: providerErr}}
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

// TestLobBindPipeline_PrepareTypedLOBLocatorBinds checks that typed LOB arguments
// pass their snapshot to TTC without mutating the original locator.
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
			locator := make([]byte, koll3FlagOffset+1)
			locator[koll3FlagOffset] = 0x01
			value := internallob.LOBLocatorBindValue{
				SessionKey: shelf,
				Kind:       test.kind,
				Locator:    locator,
			}
			provider := &testLOBLocatorBindValueProvider{value: value}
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
			if &encoded[0] != &provider.snapshot[0] || &encoded[0] == &locator[0] {
				t.Fatal("prepared bind copied the provider's snapshot")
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
	testCases := []struct {
		name  string
		value internallob.LOBLocatorBindValue
	}{
		{name: "foreign session", value: internallob.LOBLocatorBindValue{SessionKey: newShelf[driverCommon.MessageType](), Kind: internallob.BLOB, Locator: []byte{1}}},
		{name: "missing locator", value: internallob.LOBLocatorBindValue{SessionKey: shelf, Kind: internallob.BLOB}},
		{name: "invalid kind", value: internallob.LOBLocatorBindValue{SessionKey: shelf, Kind: internallob.Unknown, Locator: []byte{1}}},
		{name: "uncomparable session key", value: internallob.LOBLocatorBindValue{SessionKey: []byte{1}, Kind: internallob.BLOB, Locator: []byte{1}}},
	}
	for _, test := range testCases {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := bindLOBLocatorValue(shelf, sessionContext, test.value); err == nil {
				t.Fatal("bindLOBLocatorValue unexpectedly accepted invalid metadata")
			} else {
				requireErrorCode(t, err, oracleErrors.InvalidLobSource)
			}
		})
	}

	t.Run("unsupported NCLOB character set", func(t *testing.T) {
		sessionContext := newTestSessionContext()
		sessionContext.SetSessionCharacterSets(al32Utf8CharSet, utf8CharSet)
		_, err := bindLOBLocatorValue(shelf, sessionContext, internallob.LOBLocatorBindValue{
			SessionKey: shelf,
			Kind:       internallob.NCLOB,
			Locator:    []byte{1},
		})
		requireErrorCode(t, err, oracleErrors.UnsupportedCharacterSet)
	})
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
	provider := &testLOBLocatorBindValueProvider{value: internallob.LOBLocatorBindValue{
		SessionKey: shelf,
		Kind:       internallob.BLOB,
		Locator:    []byte{1},
	}}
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

// TestLobBindPipeline_FreeLobReferenceDefersAndInvalidatesLocator verifies
// Free queues a temporary locator for piggybacking and clears its local flags.
func TestLobBindPipeline_FreeLobReferenceDefersAndInvalidatesLocator(t *testing.T) {
	t.Parallel()

	shelf := newShelf[driverCommon.MessageType]()
	streamer := NewMessageStreamer(shelf)
	shelf.RegisterMessageStreamer(streamer)
	loc := newTestLobReferenceLocator(101)
	loc.locatorBytes[koll1FlagOffset] |= kolblAbstractLocatorFlag
	loc.locatorBytes[koll4FlagOffset] |= kolblOpenFlagByte | kolblReadWriteFlagByte

	manager := newLobManager(shelf, newTestSessionContext())
	if err := manager.freeLobReference(loc); err != nil {
		t.Fatalf("freeLobReference returned error: %v", err)
	}
	if streamer.outgoingMessages.Len() != 0 {
		t.Fatal("freeLobReference sent a standalone TTC request")
	}
	if loc.locatorBytes[koll1FlagOffset]&kolblAbstractLocatorFlag != 0 ||
		loc.locatorBytes[koll2FlagOffset]&kolblInitializedFlag != 0 ||
		loc.locatorBytes[koll4FlagOffset]&(kolblTemporaryFlagByte|kolblOpenFlagByte|kolblReadWriteFlagByte) != 0 {
		t.Fatalf("locator flags were not cleared: %v", loc.locatorBytes)
	}
	if err := manager.freeLobReference(loc); err == nil {
		t.Fatal("second free accepted an already-freed locator")
	}
	if err := streamer.Push(context.Background(), newPing()); err != nil {
		t.Fatalf("Push ordinary function: %v", err)
	}
	if streamer.outgoingMessages.Len() != 2 {
		t.Fatalf("outgoing message count = %d, want piggyback plus ordinary function", streamer.outgoingMessages.Len())
	}
}
