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
	"errors"
	"io"
	"math"
	"testing"

	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

type scanTestSource struct {
	kind            internallob.Kind
	data            []byte
	offset          int
	closed          bool
	readErr         error
	sizeErr         error
	reportedSize    int64
	useReportedSize bool
	closeErr        error
	noProgress      bool
}

func (source *scanTestSource) Read(dst []byte) (int, error) {
	if source.noProgress {
		return 0, nil
	}
	if source.readErr != nil {
		return 0, source.readErr
	}
	if source.offset == len(source.data) {
		return 0, io.EOF
	}
	n := copy(dst, source.data[source.offset:])
	source.offset += n
	return n, nil
}

func (source *scanTestSource) WriteTo(writer io.Writer) (int64, error) {
	n, err := writer.Write(source.data[source.offset:])
	source.offset += n
	return int64(n), err
}

func (source *scanTestSource) Close() error { source.closed = true; return source.closeErr }
func (source *scanTestSource) Size() (int64, error) {
	if source.sizeErr != nil {
		return 0, source.sizeErr
	}
	if source.useReportedSize {
		return source.reportedSize, nil
	}
	return int64(len(source.data)), nil
}
func (source *scanTestSource) ChunkSize() (int64, error) { return 1, nil }
func (source *scanTestSource) Kind() internallob.Kind    { return source.kind }

// TestLOB_Materialized_BytesReadsAndCloses verifies Bytes materializes BLOB data and
// closes its source.
func TestLOB_Materialized_BytesReadsAndCloses(t *testing.T) {
	source := &scanTestSource{kind: BLOB, data: []byte{0, 1, 2, 255}}
	var value Bytes
	if err := value.Scan(source); err != nil {
		t.Fatalf("Bytes.Scan: %v", err)
	}
	if string(value) != string(source.data) {
		t.Fatalf("Bytes = %x, want %x", value, source.data)
	}
	if !source.closed {
		t.Fatal("Bytes.Scan did not close source")
	}
}

// TestLOB_Materialized_TextReadsCharacterKindsAndCloses verifies Text materializes
// CLOB and NCLOB data and closes their sources.
func TestLOB_Materialized_TextReadsCharacterKindsAndCloses(t *testing.T) {
	testCases := []struct {
		name string
		kind internallob.Kind
	}{
		// CLOB data uses the database character set and is materialized as UTF-8.
		{name: "CLOB", kind: CLOB},
		// NCLOB data uses the national character set and is also returned as UTF-8.
		{name: "NCLOB", kind: NCLOB},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			source := &scanTestSource{kind: test.kind, data: []byte("Aé中🙂")}
			var value Text
			if err := value.Scan(source); err != nil {
				t.Fatalf("Text.Scan: %v", err)
			}
			if string(value) != "Aé中🙂" {
				t.Fatalf("Text = %q", value)
			}
			if !source.closed {
				t.Fatal("Text.Scan did not close source")
			}
		})
	}
}

// TestLOB_Materialized_RejectsNullAndWrongKind verifies scan destinations reject NULL
// and incompatible LOB kinds.
func TestLOB_Materialized_RejectsNullAndWrongKind(t *testing.T) {
	characterSource := &scanTestSource{kind: CLOB, data: []byte("text")}
	binarySource := &scanTestSource{kind: BLOB, data: []byte("data")}
	testCases := []struct {
		name   string
		scan   func(any) error
		input  any
		closed *scanTestSource
	}{
		// SQL NULL is invalid for the binary materializing destination.
		{name: "Bytes_rejects_NULL", scan: func(src any) error { var value Bytes; return value.Scan(src) }},
		// SQL NULL is invalid for the character materializing destination.
		{name: "Text_rejects_NULL", scan: func(src any) error { var value Text; return value.Scan(src) }},
		// Bytes accepts only BLOB sources and closes a rejected source.
		{name: "Bytes_rejects_CLOB", scan: func(src any) error { var value Bytes; return value.Scan(src) }, input: characterSource, closed: characterSource},
		// Text accepts CLOB and NCLOB sources, not BLOB sources.
		{name: "Text_rejects_BLOB", scan: func(src any) error { var value Text; return value.Scan(src) }, input: binarySource},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			err := test.scan(test.input)
			if err == nil {
				t.Fatal("Scan() unexpectedly accepted NULL or an incompatible LOB kind")
			}
			requireLOBScanErrorCode(t, err, oracleErrors.InvalidLobSource)
			if test.closed != nil && !test.closed.closed {
				t.Fatal("wrong-kind source was not closed")
			}
		})
	}
}

// TestLOB_Materialized_WrongKindReturnsCloseError verifies a rejected source is closed
// and any close failure is returned alongside the invalid-kind error.
func TestLOB_Materialized_WrongKindReturnsCloseError(t *testing.T) {
	closeErr := errors.New("close failed")
	source := &scanTestSource{
		kind:     CLOB,
		data:     []byte("text"),
		closeErr: closeErr,
	}
	var value Bytes
	err := value.Scan(source)
	if !errors.Is(err, closeErr) {
		t.Fatalf("Bytes.Scan error = %v, want joined close error %v", err, closeErr)
	}
	requireLOBScanErrorCode(t, err, oracleErrors.InvalidLobSource)
	if !source.closed {
		t.Fatal("wrong-kind source was not closed")
	}
}

// TestLOB_Materialized_RejectsTypedNilSource verifies Scan rejects a typed-nil LOB
// source before attempting to dereference it.
func TestLOB_Materialized_RejectsTypedNilSource(t *testing.T) {
	// A typed nil pointer stored in an interface is not equal to a nil
	// interface, so Scan must explicitly reject it before using the source.
	var source *scanTestSource
	var value Bytes
	if err := value.Scan(source); err == nil {
		t.Fatal("Bytes.Scan(typed nil source) succeeded")
	}
}

// TestLOB_Materialized_ScanPropagatesReadErrors verifies the public scan destinations
// propagate source read failures and still close the source.
func TestLOB_Materialized_ScanPropagatesReadErrors(t *testing.T) {
	readErr := errors.New("read failed")
	tests := []struct {
		name   string
		source *scanTestSource
	}{
		// BLOB scans must return the source read error and close the source.
		{
			name:   "BLOB",
			source: &scanTestSource{kind: BLOB, readErr: readErr},
		},
		// CLOB scans must provide the same error and close behavior.
		{
			name:   "CLOB",
			source: &scanTestSource{kind: CLOB, readErr: readErr},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var err error
			switch test.source.kind {
			case BLOB:
				var value Bytes
				err = value.Scan(test.source)
			case CLOB:
				var value Text
				err = value.Scan(test.source)
			}
			if !errors.Is(err, readErr) {
				t.Fatalf("Scan error = %v, want %v", err, readErr)
			}
			if !test.source.closed {
				t.Fatal("Scan did not close source")
			}
		})
	}
}

// TestLOB_Materialized_ReadAllSizeErrors verifies BLOB size lookup errors and size limits.
func TestLOB_Materialized_ReadAllSizeErrors(t *testing.T) {
	sizeErr := errors.New("size failed")
	tests := []struct {
		name     string
		source   *scanTestSource
		wantErr  error
		wantCode oracleErrors.ErrorCode
	}{
		// A failure while obtaining the source size must be returned unchanged.
		{
			name:    "size failure",
			source:  &scanTestSource{kind: BLOB, sizeErr: sizeErr},
			wantErr: sizeErr,
		},
		// An oversized source must be rejected before reading its contents.
		{
			name: "size exceeds MaxInt32",
			source: &scanTestSource{
				kind:            BLOB,
				reportedSize:    int64(math.MaxInt32) + 1,
				useReportedSize: true,
			},
			wantCode: oracleErrors.InvalidLOBBuffer,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var value Bytes
			err := value.Scan(test.source)
			if test.wantErr != nil && !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if test.wantCode != "" {
				requireLOBScanErrorCode(t, err, test.wantCode)
			}
			if !test.source.closed {
				t.Fatal("Bytes.Scan did not close source")
			}
		})
	}

}

// TestLOB_Materialized_ReadAllErrors verifies Bytes.Scan reports source read, close, and
// no-progress failures while always closing the source.
func TestLOB_Materialized_ReadAllErrors(t *testing.T) {
	t.Parallel()

	readErr := errors.New("read failed")
	closeErr := errors.New("close failed")
	tests := []struct {
		name    string
		source  *scanTestSource
		wantErr []error
	}{
		// A source read error must be returned, and the source must still close.
		{
			name:    "read failure",
			source:  &scanTestSource{kind: BLOB, readErr: readErr},
			wantErr: []error{readErr},
		},
		// A close error after a complete read is the scan result.
		{
			name:    "close failure after EOF",
			source:  &scanTestSource{kind: BLOB, data: []byte("data"), closeErr: closeErr},
			wantErr: []error{closeErr},
		},
		// A zero-byte read without EOF or an error is rejected as no progress.
		{
			name:    "no progress",
			source:  &scanTestSource{kind: BLOB, noProgress: true},
			wantErr: []error{io.ErrNoProgress},
		},
		// Read and close failures are both preserved in the returned error.
		{
			name:    "read and close failure",
			source:  &scanTestSource{kind: BLOB, readErr: readErr, closeErr: closeErr},
			wantErr: []error{readErr, closeErr},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var value Bytes
			err := value.Scan(test.source)
			for _, wantErr := range test.wantErr {
				if !errors.Is(err, wantErr) {
					t.Fatalf("error = %v, want %v", err, wantErr)
				}
			}
			if !test.source.closed {
				t.Fatal("Bytes.Scan did not close source")
			}
		})
	}
}
