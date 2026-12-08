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
	"context"
	"database/sql"
	"errors"
	"io"
	"math"
)

// Blob is a typed Oracle BLOB value.
type Blob struct{ LOB }

// Kind reports BLOB for every Blob value, including its zero value.
//
// Returns:
//   - Kind: BLOB.
func (blob *Blob) Kind() Kind { return BLOB }

// Scan implements sql.Scanner for Blob. SQL NULL resets the value to invalid.
// Non-NULL values must be persistent BLOB locators produced by this driver.
//
// Parameters:
//   - src: database/sql source value; nil clears the destination.
//
// Returns:
//   - error: an error if src is not a compatible persistent BLOB locator.
func (blob *Blob) Scan(src any) error {
	return blob.LOB.scan(src, BLOB)
}

// ReadAll reads the remaining BLOB bytes.
//
// Returns:
//   - []byte: all remaining BLOB bytes.
//   - error: a read error, if one occurs.
func (blob *Blob) ReadAll() ([]byte, error) { return blob.ReadAllContext(context.Background()) }

// ReadAllContext reads the remaining BLOB bytes.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - []byte: all remaining BLOB bytes.
//   - error: a read error, if one occurs.
func (blob *Blob) ReadAllContext(ctx context.Context) ([]byte, error) {
	data, err := readAllBytes(func(dst []byte) (int, error) {
		return blob.ReadContext(ctx, dst)
	}, math.MaxInt)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return data, err
}

// CreateTemporaryBlob creates a session-duration temporary BLOB on connection.
// The caller must keep the dedicated *sql.Conn open and Free the value before
// closing that connection.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - connection: dedicated Oracle connection that owns the temporary LOB.
//
// Returns:
//   - *Blob: the new temporary BLOB value.
//   - error: a connection, cancellation, or server creation error.
func CreateTemporaryBlob(ctx context.Context, connection *sql.Conn) (*Blob, error) {
	session, err := connectionLOBSession(connection)
	if err != nil {
		return nil, err
	}
	locator, err := createTemporaryLocator(ctx, session, BLOB)
	if err != nil {
		return nil, err
	}
	return &Blob{LOB{kind: BLOB, handle: newHandle(session, BLOB, locator, true)}}, nil
}

var _ sql.Scanner = (*Blob)(nil)
