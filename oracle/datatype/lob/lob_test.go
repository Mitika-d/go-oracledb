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

package lob

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"unicode/utf8"

	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

type testAdopter struct {
	adoption internallob.PersistentLOBAdoption
	kind     internallob.Kind
	err      error
	gotKind  internallob.Kind
}

func (source *testAdopter) AdoptPersistentLocator(kind internallob.Kind) (internallob.PersistentLOBAdoption, error) {
	source.gotKind = kind
	if kind != source.kind {
		return internallob.PersistentLOBAdoption{}, errors.New("LOB kind mismatch")
	}
	return source.adoption, source.err
}

type testLOBSession struct {
	valid     bool
	data      []byte
	length    uint64
	opened    bool
	freeCalls int
}

type testConnector struct{ session *testLOBSession }

func (connector testConnector) Connect(context.Context) (driver.Conn, error) {
	return &testDriverConn{session: connector.session}, nil
}

func (testConnector) Driver() driver.Driver { return testDriver{} }

type testDriver struct{}

func (testDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unexpected Open") }

type testDriverConn struct{ session *testLOBSession }

func (*testDriverConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }

func (*testDriverConn) Close() error { return nil }

func (*testDriverConn) Begin() (driver.Tx, error) { return nil, errors.New("unsupported") }

func (conn *testDriverConn) NewLOBSession() (internallob.LOBSession, error) {
	return conn.session, nil
}

func (conn *testDriverConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &testDriverRows{source: &testAdopter{kind: BLOB, adoption: internallob.PersistentLOBAdoption{
		Session: conn.session,
		Locator: []byte("locator"),
		Length:  uint64(len(conn.session.data)),
		Offset:  1,
	}}}, nil
}

type testDriverRows struct {
	source any
	done   bool
}

func (*testDriverRows) Columns() []string { return []string{"payload"} }

func (*testDriverRows) Close() error { return nil }

func (rows *testDriverRows) Next(dest []driver.Value) error {
	if rows.done {
		return io.EOF
	}
	rows.done = true
	dest[0] = rows.source
	return nil
}

func (session *testLOBSession) ValidateLOBLease() error {
	if !session.valid {
		return errors.New("lease expired")
	}
	return nil
}

func (session *testLOBSession) AcquireLOBLease() (func(), error) {
	if err := session.ValidateLOBLease(); err != nil {
		return nil, err
	}
	return func() {}, nil
}

func (session *testLOBSession) LobCreate(context.Context, internallob.Kind) ([]byte, error) {
	return []byte("locator"), nil
}

func (session *testLOBSession) LobRead(_ context.Context, kind internallob.Kind, _ []byte, offset, amount uint64) ([]byte, uint64, error) {
	if offset == 0 {
		return nil, 0, nil
	}
	if kind != BLOB {
		startUnit := offset - 1
		length := utf16LogicalLength(session.data)
		if startUnit >= length {
			return nil, 0, nil
		}
		start := byteOffsetForUTF16Units(session.data, startUnit)
		end := byteOffsetForUTF16Units(session.data, startUnit+amount)
		data := append([]byte(nil), session.data[start:end]...)
		return data, utf16LogicalLength(data), nil
	}
	if offset > uint64(len(session.data)) {
		return nil, 0, nil
	}
	end := offset - 1 + amount
	if end > uint64(len(session.data)) {
		end = uint64(len(session.data))
	}
	return append([]byte(nil), session.data[offset-1:end]...), end - (offset - 1), nil
}

// byteOffsetForUTF16Units maps a character-LOB logical offset to its UTF-8 byte offset.
func byteOffsetForUTF16Units(data []byte, units uint64) int {
	var consumed uint64
	for offset := 0; offset < len(data); {
		r, size := utf8.DecodeRune(data[offset:])
		runeUnits := uint64(1)
		if r > 0xFFFF {
			runeUnits = 2
		}
		if consumed+runeUnits > units {
			return offset
		}
		consumed += runeUnits
		offset += size
		if consumed == units {
			return offset
		}
	}
	return len(data)
}

func (session *testLOBSession) LobWrite(_ context.Context, kind internallob.Kind, _ []byte, offset uint64, data []byte) (uint64, error) {
	start := offset - 1
	if start > uint64(len(session.data)) {
		return 0, errors.New("write gap")
	}
	logical := uint64(len(data))
	if kind != BLOB {
		logical = utf16LogicalLength(data)
	}
	end := start + logical
	if end > uint64(len(session.data)) {
		session.data = append(session.data, make([]byte, end-uint64(len(session.data)))...)
	}
	copy(session.data[start:end], data)
	if end > session.length {
		session.length = end
	}
	return logical, nil
}

func (session *testLOBSession) LobLength(_ context.Context, kind internallob.Kind, _ []byte) (uint64, error) {
	if session.length != 0 || len(session.data) == 0 {
		return session.length, nil
	}
	if kind != BLOB {
		return utf16LogicalLength(session.data), nil
	}
	return uint64(len(session.data)), nil
}

func (session *testLOBSession) LobChunkSize(context.Context, internallob.Kind, []byte) (uint64, error) {
	return 8192, nil
}

func (session *testLOBSession) LobTrim(_ context.Context, _ internallob.Kind, _ []byte, length uint64) (uint64, error) {
	if length < uint64(len(session.data)) {
		session.data = session.data[:length]
	} else {
		session.data = append(session.data, make([]byte, length-uint64(len(session.data)))...)
	}
	session.length = length
	return length, nil
}

func (session *testLOBSession) LobOpen(context.Context, internallob.Kind, []byte, uint8) (bool, []byte, error) {
	wasOpen := session.opened
	session.opened = true
	return !wasOpen, []byte("locator-open"), nil
}

func (session *testLOBSession) LobClose(context.Context, internallob.Kind, []byte) ([]byte, error) {
	session.opened = false
	return []byte("locator-closed"), nil
}

func (session *testLOBSession) LobIsOpen(context.Context, internallob.Kind, []byte) (bool, error) {
	return session.opened, nil
}

func (session *testLOBSession) LobFree(context.Context, []byte) error {
	session.freeCalls++
	return nil
}

func (*testLOBSession) LobSessionKey() any { return "test-session" }

func adoptedSource(kind internallob.Kind, data string, prefix string, offset uint64) (*testAdopter, *testLOBSession) {
	session := &testLOBSession{valid: true, data: []byte(data)}
	return &testAdopter{kind: kind, adoption: internallob.PersistentLOBAdoption{
		Session: session,
		Locator: []byte("locator"),
		Length:  uint64(len(data)),
		Prefix:  []byte(prefix),
		Offset:  offset,
	}}, session
}

// requireLOBScanErrorCode fails unless err contains the expected Oracle code.
func requireLOBScanErrorCode(t *testing.T, err error, want oracleErrors.ErrorCode) {
	t.Helper()
	var sqlErr oracleErrors.SQLError
	if !errors.As(err, &sqlErr) || sqlErr.ErrorCode() != string(want) {
		t.Fatalf("error = %v, want %s", err, want)
	}
}

// BLOB public API tests.

// TestLOB_Blob_Scan covers locator adoption, prefetched reads, EOF, and SQL NULL.
func TestLOB_Blob_Scan(t *testing.T) {
	testCases := []struct {
		name     string
		data     string
		prefix   string
		offset   uint64
		nullScan bool
	}{
		// The value spans the row-prefetched prefix and the remaining locator data.
		{name: "reads_prefetch_and_locator_data", data: "prefetched remainder", prefix: "prefetched ", offset: uint64(len("prefetched ") + 1)},
		// SQL NULL invalidates an existing value but retains its declared BLOB kind.
		{name: "null_clears_existing_locator", data: "data", offset: 1, nullScan: true},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			source, _ := adoptedSource(BLOB, test.data, test.prefix, test.offset)
			var blob Blob
			if err := blob.Scan(source); err != nil {
				t.Fatalf("Scan() error = %v", err)
			}
			if source.gotKind != BLOB {
				t.Fatalf("adopted kind = %v, want BLOB", source.gotKind)
			}
			if test.nullScan {
				if err := blob.Scan(nil); err != nil {
					t.Fatalf("Scan(nil) error = %v", err)
				}
				if blob.Valid() || blob.Kind() != BLOB {
					t.Fatalf("after NULL scan: valid=%v kind=%v, want false and BLOB", blob.Valid(), blob.Kind())
				}
				return
			}
			if !blob.Valid() || blob.Kind() != BLOB {
				t.Fatalf("scanned blob valid=%v kind=%v", blob.Valid(), blob.Kind())
			}
			got, err := blob.ReadAll()
			if err != nil || string(got) != test.data {
				t.Fatalf("ReadAll() = (%q, %v), want (%q, nil)", got, err, test.data)
			}
			if _, err := blob.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("Read() after end error = %v, want EOF", err)
			}
		})
	}
}

// TestLOB_Blob_MetadataAndServerLifecycle verifies locator metadata and the server
// open/close lifecycle, including the error for closing an open LOB.
func TestLOB_Blob_MetadataAndServerLifecycle(t *testing.T) {
	source, _ := adoptedSource(BLOB, "abcdef", "", 1)
	var blob Blob
	if err := blob.Scan(source); err != nil {
		t.Fatalf("Scan() error = %v", err)
	}
	if size, err := blob.Size(); err != nil || size != 6 {
		t.Fatalf("Size() = (%d, %v), want (6, nil)", size, err)
	}
	if size, err := blob.ChunkSize(); err != nil || size != 8192 {
		t.Fatalf("ChunkSize() = (%d, %v), want (8192, nil)", size, err)
	}
	if err := blob.Trim(3); err != nil {
		t.Fatalf("Trim() error = %v", err)
	}
	if size, err := blob.Size(); err != nil || size != 3 {
		t.Fatalf("Size() after Trim() = (%d, %v), want (3, nil)", size, err)
	}
	if err := blob.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := blob.Close(); err == nil {
		t.Fatal("Close() unexpectedly succeeded while server-open")
	}
	if open, err := blob.IsOpen(); err != nil || !open {
		t.Fatalf("IsOpen() = (%v, %v), want (true, nil)", open, err)
	}
	if err := blob.CloseServer(); err != nil {
		t.Fatalf("CloseServer() error = %v", err)
	}
	if err := blob.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if blob.Valid() {
		t.Fatal("Valid() = true after Close()")
	}
}

// TestLOB_Blob_WriteTo covers copying unread bytes and rejecting a nil writer.
func TestLOB_Blob_WriteTo(t *testing.T) {
	testCases := []struct {
		name       string
		data       string
		writerNil  bool
		wantOutput string
		wantCount  int64
		wantCode   oracleErrors.ErrorCode
	}{
		// WriteTo copies the complete unread BLOB and reports its byte count.
		{name: "copies_remaining_value", data: "abcdef", wantOutput: "abcdef", wantCount: 6},
		// A nil destination is rejected with the public invalid-buffer error.
		{name: "rejects_nil_writer", data: "payload", writerNil: true, wantCode: oracleErrors.InvalidLOBBuffer},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			source, _ := adoptedSource(BLOB, test.data, "", 1)
			var blob Blob
			if err := blob.Scan(source); err != nil {
				t.Fatalf("Scan() error = %v", err)
			}
			var output bytes.Buffer
			var writer io.Writer = &output
			if test.writerNil {
				writer = nil
			}
			gotCount, err := blob.WriteTo(writer)
			if test.wantCode != "" {
				requireLOBScanErrorCode(t, err, test.wantCode)
				return
			}
			if err != nil || gotCount != test.wantCount || output.String() != test.wantOutput {
				t.Fatalf("WriteTo() = (%d, %q, %v), want (%d, %q, nil)", gotCount, output.String(), err, test.wantCount, test.wantOutput)
			}
		})
	}
}

// TestLOB_Blob_TrimPreservesUnreadPosition verifies trimming shortens the value
// without moving the read cursor or discarding bytes already prefetched.
func TestLOB_Blob_TrimPreservesUnreadPosition(t *testing.T) {
	source, _ := adoptedSource(BLOB, "abcdef", "abcdef", 7)
	var blob Blob
	if err := blob.Scan(source); err != nil {
		t.Fatal(err)
	}
	var prefix [2]byte
	if _, err := io.ReadFull(&blob, prefix[:]); err != nil {
		t.Fatal(err)
	}
	if err := blob.Trim(4); err != nil {
		t.Fatal(err)
	}
	if got, err := blob.ReadAll(); err != nil || string(got) != "cd" {
		t.Fatalf("ReadAll after trim = (%q, %v), want (cd, nil)", got, err)
	}
}

// TestLOB_Blob_ReadRejectsExpiredConnectionLease verifies locator reads fail after
// the connection lease that owns the persistent BLOB is no longer valid.
func TestLOB_Blob_ReadRejectsExpiredConnectionLease(t *testing.T) {
	source, session := adoptedSource(BLOB, "data", "", 1)
	var blob Blob
	if err := blob.Scan(source); err != nil {
		t.Fatalf("Scan() error = %v", err)
	}
	session.valid = false
	if blob.Valid() {
		t.Fatal("Valid() = true after connection lease expired")
	}
	if _, err := blob.Read(make([]byte, 1)); err == nil {
		t.Fatal("Read() unexpectedly succeeded after connection lease expired")
	}
}

// TestLOB_Blob_CreateTemporaryOnDedicatedConn verifies a temporary BLOB can be
// written and explicitly freed while its owning sql.Conn remains open.
func TestLOB_Blob_CreateTemporaryOnDedicatedConn(t *testing.T) {
	session := &testLOBSession{valid: true}
	db := sql.OpenDB(testConnector{session: session})
	defer db.Close()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("DB.Conn() error = %v", err)
	}
	defer conn.Close()

	blob, err := CreateTemporaryBlob(context.Background(), conn)
	if err != nil {
		t.Fatalf("CreateTemporaryBlob() error = %v", err)
	}
	if !blob.Valid() || !blob.IsTemporary() {
		t.Fatalf("created blob valid=%v temporary=%v", blob.Valid(), blob.IsTemporary())
	}
	if n, err := blob.Write([]byte("temporary")); err != nil || n != len("temporary") {
		t.Fatalf("Write() = (%d, %v), want (%d, nil)", n, err, len("temporary"))
	}
	if size, err := blob.Size(); err != nil || size != int64(len("temporary")) {
		t.Fatalf("Size() = (%d, %v), want (%d, nil)", size, err, len("temporary"))
	}
	if err := blob.Free(); err != nil {
		t.Fatalf("Free() error = %v", err)
	}
	if session.freeCalls != 1 {
		t.Fatalf("LobFree calls = %d, want 1", session.freeCalls)
	}
	if blob.Valid() {
		t.Fatal("Valid() = true after Free()")
	}
}

// TestLOB_Blob_DatabaseSQLRowsScanRemainsReadableAfterRowsClose verifies scanning a
// persistent BLOB through database/sql keeps its locator usable after row close.
func TestLOB_Blob_DatabaseSQLRowsScanRemainsReadableAfterRowsClose(t *testing.T) {
	session := &testLOBSession{valid: true, data: []byte("database/sql scanner")}
	db := sql.OpenDB(testConnector{session: session})
	defer db.Close()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("DB.Conn() error = %v", err)
	}
	defer conn.Close()
	rows, err := conn.QueryContext(context.Background(), "SELECT payload")
	if err != nil {
		t.Fatalf("QueryContext() error = %v", err)
	}
	if !rows.Next() {
		rows.Close()
		t.Fatalf("Rows.Next() = false, Err() = %v", rows.Err())
	}
	var blob Blob
	if err := rows.Scan(&blob); err != nil {
		rows.Close()
		t.Fatalf("Rows.Scan() error = %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("Rows.Close() error = %v", err)
	}
	got, err := blob.ReadAll()
	if err != nil || string(got) != "database/sql scanner" {
		t.Fatalf("Blob.ReadAll() = (%q, %v), want (database/sql scanner, nil)", got, err)
	}
}

// Character LOB public API tests.

// TestLOB_Clob_ScanRejectsInvalidInputs covers incompatible kinds and sources
// missing the session or locator required for a persistent CLOB.
func TestLOB_Clob_ScanRejectsInvalidInputs(t *testing.T) {
	wrongKind, _ := adoptedSource(BLOB, "data", "", 1)
	missingLocator, _ := adoptedSource(CLOB, "data", "", 1)
	missingLocator.adoption.Locator = nil
	missingSession, _ := adoptedSource(CLOB, "data", "", 1)
	missingSession.adoption.Session = nil
	testCases := []struct {
		name     string
		source   any
		adopter  *testAdopter
		wantCode oracleErrors.ErrorCode
		reason   string
	}{
		// A BLOB locator must be rejected when the destination expects a CLOB.
		{name: "wrong_lob_kind", source: wrongKind, adopter: wrongKind},
		// Plain bytes do not implement the persistent-locator adoption contract.
		{name: "raw_bytes_without_locator", source: []byte("raw text"), wantCode: oracleErrors.InvalidLobSource, reason: "no persistent locator"},
		// A persistent CLOB must include its locator bytes.
		{name: "missing_locator", source: missingLocator, wantCode: oracleErrors.InvalidLobSource, reason: "missing locator or session"},
		// A persistent CLOB must retain the session that owns its locator.
		{name: "missing_session", source: missingSession, wantCode: oracleErrors.InvalidLobSource, reason: "missing locator or session"},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			var clob Clob
			err := clob.Scan(test.source)
			if err == nil {
				t.Fatal("Scan() unexpectedly accepted an invalid source")
			}
			if test.wantCode != "" {
				requireLOBScanErrorCode(t, err, test.wantCode)
				want := string(test.wantCode) + " - invalid locator-backed LOB source: " + test.reason
				if err.Error() != want {
					t.Fatalf("Scan() error = %q, want %q", err, want)
				}
			} else if test.adopter.gotKind != CLOB {
				t.Fatalf("adopter kind = %v, want CLOB", test.adopter.gotKind)
			}
			if clob.Valid() {
				t.Fatal("invalid source left a valid Clob")
			}
		})
	}
}

// TestLOB_Clob_ReadAll covers prefetched text followed by locator data and a
// supplementary rune at an internal UTF-8 chunk boundary.
func TestLOB_Clob_ReadAll(t *testing.T) {
	boundaryText := strings.Repeat("A", int(defaultChunkBytes)-1) + "🙂"
	boundaryUnits := utf16LogicalLength([]byte(boundaryText))
	testCases := []struct {
		name   string
		text   string
		prefix string
		offset uint64
	}{
		// This case combines a prefetched prefix with the remaining locator data.
		{name: "prefetched_prefix_and_locator_data", text: "héllo", prefix: "h", offset: 2},
		// CLOB size and offset use UTF-16 units; UTF-8 must keep the final rune whole.
		{name: "rune_at_chunk_boundary", text: boundaryText, prefix: boundaryText, offset: boundaryUnits + 1},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			source, _ := adoptedSource(CLOB, test.text, test.prefix, test.offset)
			source.adoption.Length = utf16LogicalLength([]byte(test.text))
			var clob Clob
			if err := clob.Scan(source); err != nil {
				t.Fatalf("Scan() error = %v", err)
			}
			if got, err := clob.ReadAll(); err != nil || got != test.text {
				t.Fatalf("ReadAll() = (%d bytes, %v), want %d bytes and no error", len(got), err, len(test.text))
			}
		})
	}
}

// TestLOB_Clob_Write covers a valid string write and rejection of invalid UTF-8.
func TestLOB_Clob_Write(t *testing.T) {
	testCases := []struct {
		name        string
		initialData string
		text        string
		bytes       []byte
		writeString bool
		wantBytes   int
		wantError   bool
		wantPrefix  string
	}{
		// WriteString reports UTF-8 input bytes and updates the current locator.
		{name: "valid_string", initialData: "old", text: "ok", writeString: true, wantBytes: 2, wantPrefix: "ok"},
		// Invalid UTF-8 is rejected without changing the stored locator data.
		{name: "invalid_utf8_bytes", initialData: "data", bytes: []byte{0xff}, wantError: true, wantPrefix: "data"},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			source, session := adoptedSource(CLOB, test.initialData, "", 1)
			var clob Clob
			if err := clob.Scan(source); err != nil {
				t.Fatalf("Scan() error = %v", err)
			}
			var written int
			var err error
			if test.writeString {
				written, err = clob.WriteString(test.text)
			} else {
				written, err = clob.Write(test.bytes)
			}
			if test.wantError {
				if err == nil {
					t.Fatal("write unexpectedly succeeded")
				}
			} else if err != nil || written != test.wantBytes {
				t.Fatalf("write = (%d, %v), want (%d, nil)", written, err, test.wantBytes)
			}
			if got := string(session.data[:len(test.wantPrefix)]); got != test.wantPrefix {
				t.Fatalf("written data prefix = %q, want %q", got, test.wantPrefix)
			}
		})
	}
}

// TestLOB_NClob_ScanAndReadAllText verifies NCLOB scanning preserves prefetched
// UTF-8 text containing a supplementary character.
func TestLOB_NClob_ScanAndReadAllText(t *testing.T) {
	const want = "雪🌏"
	units := utf16LogicalLength([]byte(want))
	source, _ := adoptedSource(NCLOB, want, want, units+1)
	source.adoption.Length = units
	var nclob NClob
	if err := nclob.Scan(source); err != nil {
		t.Fatalf("NClob.Scan() error = %v", err)
	}
	if !nclob.Valid() || nclob.Kind() != NCLOB || source.gotKind != NCLOB {
		t.Fatalf("scanned NClob valid=%v kind=%v adopted kind=%v", nclob.Valid(), nclob.Kind(), source.gotKind)
	}
	all, err := nclob.ReadAll()
	if err != nil || all != want {
		t.Fatalf("NClob.ReadAll() = (%q, %v), want (%q, nil)", all, err, want)
	}
}

// TestLOB_CharacterLOB_CreateTemporary covers both temporary character LOB
// constructors, including UTF-16 size accounting and explicit Free.
func TestLOB_CharacterLOB_CreateTemporary(t *testing.T) {
	type characterLOB interface {
		Kind() Kind
		Valid() bool
		IsTemporary() bool
		WriteString(string) (int, error)
		Size() (int64, error)
		Free() error
	}
	testCases := []struct {
		name   string
		kind   Kind
		text   string
		want   int64
		create func(context.Context, *sql.Conn) (characterLOB, error)
	}{
		// CLOB temporary values count database-character text in UTF-16 units.
		{
			name: "CLOB",
			kind: CLOB,
			text: "café😀",
			want: 6,
			create: func(ctx context.Context, conn *sql.Conn) (characterLOB, error) {
				return CreateTemporaryClob(ctx, conn)
			},
		},
		// NCLOB temporary values use the same logical sizing with national text.
		{
			name: "NCLOB",
			kind: NCLOB,
			text: "雪🌏",
			want: 3,
			create: func(ctx context.Context, conn *sql.Conn) (characterLOB, error) {
				return CreateTemporaryNClob(ctx, conn)
			},
		},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			session := &testLOBSession{valid: true}
			db := sql.OpenDB(testConnector{session: session})
			defer db.Close()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatalf("DB.Conn() error = %v", err)
			}
			defer conn.Close()

			value, err := test.create(context.Background(), conn)
			if err != nil {
				t.Fatalf("create temporary %s: %v", test.name, err)
			}
			if !value.Valid() || !value.IsTemporary() || value.Kind() != test.kind {
				t.Fatalf("created LOB valid=%v temporary=%v kind=%v", value.Valid(), value.IsTemporary(), value.Kind())
			}
			if written, err := value.WriteString(test.text); err != nil || written != len(test.text) {
				t.Fatalf("WriteString() = (%d, %v), want (%d, nil)", written, err, len(test.text))
			}
			if size, err := value.Size(); err != nil || size != test.want {
				t.Fatalf("Size() = (%d, %v), want (%d, nil)", size, err, test.want)
			}
			if err := value.Free(); err != nil {
				t.Fatalf("Free() error = %v", err)
			}
			if value.Valid() || session.freeCalls != 1 {
				t.Fatalf("after Free(): valid=%v free calls=%d, want false and 1", value.Valid(), session.freeCalls)
			}
		})
	}
}

// TestLOB_TextReadStringSharesByteCursor verifies that the string and byte
// APIs consume the same prefetched data for CLOB and NCLOB. It switches to
// string reads in the middle of an emoji, verifies that the error preserves
// the continuation bytes, then resumes string reads at the next code point.
// ReadAllContext rejects the same unaligned position.
// Invalid limits and a canceled context must also leave the cursor intact.
func TestLOB_TextReadStringSharesByteCursor(t *testing.T) {
	const text = "A🙂é中"
	testCases := []struct {
		name  string
		kind  internallob.Kind
		value interface {
			sql.Scanner
			io.Reader
			ReadString(int) (string, error)
			ReadStringContext(context.Context, int) (string, error)
			ReadAllContext(context.Context) (string, error)
		}
	}{
		// CLOB reads use the database character set while sharing the byte cursor.
		{name: "CLOB", kind: CLOB, value: new(Clob)},
		// NCLOB reads use the national character set with the same cursor rules.
		{name: "NCLOB", kind: NCLOB, value: new(NClob)},
	}
	for _, lobCase := range testCases {
		t.Run(lobCase.name, func(t *testing.T) {
			// The entire value is prefetched, with the locator at its logical end.
			length := utf16LogicalLength([]byte(text))
			source, _ := adoptedSource(lobCase.kind, text, text, length+1)
			source.adoption.Length = length
			if err := lobCase.value.Scan(source); err != nil {
				t.Fatalf("scan prefetched LOB: %v", err)
			}

			limits := []struct {
				name  string
				limit int
			}{
				// A zero byte limit is invalid and must leave the cursor unchanged.
				{name: "zero_limit", limit: 0},
				// A negative byte limit is rejected by the same API contract.
				{name: "negative_limit", limit: -1},
			}
			for _, test := range limits {
				t.Run(test.name, func(t *testing.T) {
					got, err := lobCase.value.ReadString(test.limit)
					var sqlErr oracleErrors.SQLError
					if got != "" || !errors.As(err, &sqlErr) || sqlErr.ErrorCode() != string(oracleErrors.InvalidLOBBuffer) {
						t.Fatalf("ReadString(%d) = (%q, %v), want empty string and invalid buffer error", test.limit, got, err)
					}
				})
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if got, err := lobCase.value.ReadStringContext(ctx, 4); got != "" || !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled string read = (%q, %v), want empty string and context.Canceled", got, err)
			}

			if got, err := lobCase.value.ReadString(1); got != "A" || err != nil {
				t.Fatalf("initial string read = (%q, %v), want A", got, err)
			}
			var emojiBytes [4]byte
			if n, err := lobCase.value.Read(emojiBytes[:1]); n != 1 || err != nil || emojiBytes[0] != 0xF0 {
				t.Fatalf("byte read = (%d, %v, % X), want F0", n, err, emojiBytes[:1])
			}
			got, err := lobCase.value.ReadString(4)
			var sqlErr oracleErrors.SQLError
			if got != "" || !errors.As(err, &sqlErr) || sqlErr.ErrorCode() != string(oracleErrors.InvalidLOBBuffer) {
				t.Fatalf("unaligned string read = (%q, %v), want empty string and invalid buffer error", got, err)
			}
			got, err = lobCase.value.ReadAllContext(context.Background())
			if got != "" {
				t.Fatalf("unaligned ReadAllContext returned %q, want empty string", got)
			}
			requireLOBScanErrorCode(t, err, oracleErrors.InvalidLOBBuffer)
			if n, err := lobCase.value.Read(emojiBytes[1:]); n != 3 || err != nil || string(emojiBytes[:]) != "🙂" {
				t.Fatalf("byte read after string error = (%d, %v, % X), want continuation bytes 9F 99 82", n, err, emojiBytes[1:])
			}
			// Both remaining code points should be returned in order after the byte read.
			for _, want := range []string{"é", "中"} {
				if got, err := lobCase.value.ReadString(3); got != want || err != nil {
					t.Fatalf("aligned string read = (%q, %v), want %q", got, err, want)
				}
			}
			if got, err := lobCase.value.ReadString(3); got != "" || err != io.EOF {
				t.Fatalf("final string read = (%q, %v), want empty string and EOF", got, err)
			}
		})
	}
}

// Shared read helper tests.

// TestLOB_ReadAllBytesRespectsMaxSize verifies the generic byte reader accepts
// exactly the limit and rejects additional data while preserving the prefix.
func TestLOB_ReadAllBytesRespectsMaxSize(t *testing.T) {
	testCases := []struct {
		name      string
		input     string
		want      string
		wantLimit bool
	}{
		// An input exactly at the limit is returned with EOF after all bytes are read.
		{name: "exact_limit", input: "data", want: "data"},
		// Data beyond the limit returns the allowed prefix and an InvalidLOBBuffer error.
		{name: "data_past_limit", input: "data!", want: "data", wantLimit: true},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			source := bytes.NewBufferString(test.input)
			data, err := readAllBytes(source.Read, 4)
			if test.wantLimit {
				requireLOBScanErrorCode(t, err, oracleErrors.InvalidLOBBuffer)
			} else if err != io.EOF {
				t.Fatalf("readAllBytes error = %v, want EOF", err)
			}
			if string(data) != test.want {
				t.Fatalf("readAllBytes returned %q, want %q", data, test.want)
			}
		})
	}
}
