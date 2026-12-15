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

// Package lob provides materializing scan destinations and typed,
// connection-scoped Oracle BLOB, CLOB, and NCLOB values. Scan BLOBs into Bytes
// and CLOBs or NCLOBs into Text to read complete values into memory. Scan into
// Blob, Clob, or NClob to retain a locator; operations after Rows.Close require
// the dedicated *sql.Conn that produced the value. CLOB and NCLOB data is
// exposed as UTF-8; their sizes and offsets use Oracle UTF-16 logical units.
package lob

import (
	"context"
	"errors"
	"io"
	"math"
	"unicode/utf8"

	"github.com/oracle/go-oracledb/v26/internal/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// -----------------------------------------------------------------------------
// Public types
// -----------------------------------------------------------------------------

// LOB is the shared behavior of the typed Blob, Clob, and NClob values. Its
// zero value is invalid and can be used as a Scan destination. Do not copy a
// LOB value after first use.
type LOB struct {
	handle *lobHandle
	kind   Kind
}

// Kind identifies an Oracle LOB family. It aliases the internal LOB kind used
// by the driver contract so the public API and driver share one discriminator.
type Kind = internallob.Kind

const (
	// Unknown is the zero value for an untyped LOB.
	Unknown Kind = internallob.Unknown
	// BLOB identifies binary LOB data.
	BLOB Kind = internallob.BLOB
	// CLOB identifies database-character-set LOB data.
	CLOB Kind = internallob.CLOB
	// NCLOB identifies national-character-set LOB data.
	NCLOB Kind = internallob.NCLOB
)

// -----------------------------------------------------------------------------
// Persistent locator adoption
// -----------------------------------------------------------------------------

// reset clears an adopted locator and retains the expected LOB kind.
func (lob *LOB) reset(kind Kind) {
	lob.handle = nil
	lob.kind = kind
}

// scan adopts a persistent locator into this public value. A nil source resets
// the value; non-nil sources must provide a valid locator and owning session.
func (lob *LOB) scan(src any, kind Kind) error {
	if src == nil {
		lob.reset(kind)
		return nil
	}
	adopter, ok := src.(internallob.PersistentLocatorAdopter)
	if !ok {
		return common.NewOracleError(oracleErrors.InvalidLobSource, nil, "no persistent locator")
	}
	adoption, err := adopter.AdoptPersistentLocator(kind)
	if err != nil {
		return err
	}
	if len(adoption.Locator) == 0 || adoption.Session == nil {
		return common.NewOracleError(oracleErrors.InvalidLobSource, nil, "missing locator or session")
	}
	lob.handle = &lobHandle{
		session:        adoption.Session,
		kind:           kind,
		locator:        adoption.Locator,
		nextReadOffset: max(1, adoption.Offset),
		length:         adoption.Length,
		pending:        adoption.Prefix,
	}
	lob.kind = kind
	return nil
}

// -----------------------------------------------------------------------------
// LOB kind and handle state
// -----------------------------------------------------------------------------

// Kind reports the statically declared family of this LOB value.
//
// Returns:
//   - Kind: the declared kind, or Unknown for a zero-value LOB.
func (lob *LOB) Kind() Kind {
	return lob.kind
}

// Valid reports whether the value still has a live connection-scoped locator.
//
// Returns:
//   - bool: true when the locator and its connection lease are valid.
func (lob *LOB) Valid() bool {
	if lob.handle == nil {
		return false
	}
	h := lob.handle
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.closed && h.session != nil && h.session.ValidateLOBLease() == nil
}

// IsTemporary reports whether this handle refers to a session-duration
// temporary LOB.
//
// Returns:
//   - bool: true when this is a live temporary LOB.
func (lob *LOB) IsTemporary() bool {
	if lob.handle == nil {
		return false
	}
	lob.handle.mu.Lock()
	defer lob.handle.mu.Unlock()
	return !lob.handle.closed && lob.handle.temporary
}

// -----------------------------------------------------------------------------
// Read operations
// -----------------------------------------------------------------------------

// Read implements io.Reader using a background context.
//
// Parameters:
//   - dst: buffer that receives the next bytes or UTF-8 text.
//
// Returns:
//   - int: number of bytes copied into dst.
//   - error: a read error, including io.EOF when the LOB is exhausted.
func (lob *LOB) Read(dst []byte) (int, error) { return lob.ReadContext(context.Background(), dst) }

// ReadContext reads the next bytes or UTF-8 text from the LOB.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - dst: buffer that receives the next bytes or UTF-8 text.
//
// Returns:
//   - int: number of bytes copied into dst.
//   - error: a read error, including io.EOF when the LOB is exhausted.
func (lob *LOB) ReadContext(ctx context.Context, dst []byte) (int, error) {
	h, err := lob.liveHandle()
	if err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return 0, err
	}
	defer release()
	if len(dst) == 0 {
		return 0, nil
	}
	if err := h.refillReadBuffer(ctx); err != nil {
		return 0, err
	}
	n := copy(dst, h.pending)
	h.consumeReadBuffer(n)
	return n, nil
}

// WriteTo copies the remaining value to writer using a background context.
//
// Parameters:
//   - writer: destination for the remaining LOB bytes.
//
// Returns:
//   - int64: number of bytes copied to writer.
//   - error: a read, write, or short-write error.
func (lob *LOB) WriteTo(writer io.Writer) (int64, error) {
	return lob.WriteToContext(context.Background(), writer)
}

// WriteToContext copies the remaining value to writer.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - writer: destination for the remaining LOB bytes.
//
// Returns:
//   - int64: number of bytes copied to writer.
//   - error: a read, write, cancellation, or short-write error.
func (lob *LOB) WriteToContext(ctx context.Context, writer io.Writer) (int64, error) {
	if writer == nil {
		return 0, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "nil LOB writer")
	}
	var total int64
	buf := make([]byte, int(defaultChunkBytes))
	for {
		n, readErr := lob.ReadContext(ctx, buf)
		if n > 0 {
			written, writeErr := writer.Write(buf[:n])
			total += int64(written)
			if writeErr != nil {
				return total, writeErr
			}
			if written != n {
				return total, io.ErrShortWrite
			}
		}
		if errors.Is(readErr, io.EOF) {
			return total, nil
		}
		if readErr != nil {
			return total, readErr
		}
	}
}

// -----------------------------------------------------------------------------
// Write operations
// -----------------------------------------------------------------------------

// Write writes data at the current cursor using [context.Background].
// See [LOB.WriteContext] for input and cursor semantics.
//
// Parameters:
//   - data: bytes to write at the current cursor.
//
// Returns:
//   - int: number of input bytes written.
//   - error: a validation, locator, or short-write error.
func (lob *LOB) Write(data []byte) (int, error) {
	return lob.WriteContext(context.Background(), data)
}

// WriteContext writes data at the current cursor. BLOBs accept arbitrary bytes.
// For CLOBs and NCLOBs, each call must contain valid UTF-8.
// A nonempty text write requires the cursor to be at a UTF-8 code point
// boundary. Finish a partial code point with Read before writing.
// Oracle also requires the end of an overwrite to be on a character boundary
// in the stored text.
//
// WriteContext returns the number of input bytes written and an error if it
// writes fewer than len(data) bytes. The cursor advances in bytes for BLOBs
// and in UTF-16 code units for CLOBs and NCLOBs.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - data: bytes to write at the current cursor.
//
// Returns:
//   - int: number of input bytes written.
//   - error: a validation, locator, cancellation, or short-write error.
func (lob *LOB) WriteContext(ctx context.Context, data []byte) (int, error) {
	h, err := lob.liveHandle()
	if err != nil {
		return 0, err
	}
	if h.kind != BLOB && !utf8.Valid(data) {
		return 0, common.NewOracleError(oracleErrors.InvalidLobInput, nil, "invalid UTF-8")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return 0, err
	}
	defer release()
	if len(data) == 0 {
		return 0, nil
	}
	offset, err := h.cursorOffset("write")
	if err != nil {
		return 0, err
	}
	h.nextReadOffset = offset
	h.pending = nil
	writtenBytes := 0
	for writtenBytes < len(data) {
		end := writtenBytes + int(defaultChunkBytes)
		if h.kind != BLOB {
			// Move to a UTF-8 rune boundary before issuing a character-LOB call.
			for end < len(data) && !utf8.RuneStart(data[end]) {
				end--
			}
		}
		if end > len(data) {
			end = len(data)
		}
		if end <= writtenBytes {
			return writtenBytes, common.NewOracleError(oracleErrors.InvalidLobInput, nil, "invalid UTF-8 chunk")
		}
		part := data[writtenBytes:end]
		expectedLogical := uint64(len(part))
		if h.kind != BLOB {
			expectedLogical = utf16LogicalLength(part)
		}
		logical, writeErr := h.session.LobWrite(ctx, h.kind, h.locator, h.nextReadOffset, part)
		if writeErr != nil {
			return writtenBytes, writeErr
		}
		if logical == 0 || logical > expectedLogical {
			return writtenBytes, io.ErrShortWrite
		}
		h.nextReadOffset += logical
		if h.nextReadOffset-1 > h.length {
			h.length = h.nextReadOffset - 1
		}
		if logical != expectedLogical {
			acceptedBytes := int(logical)
			if h.kind != BLOB {
				acceptedBytes = utf8BytesForLogicalPrefix(part, logical)
			}
			return writtenBytes + acceptedBytes, io.ErrShortWrite
		}
		writtenBytes += len(part)
	}
	return writtenBytes, nil
}

// -----------------------------------------------------------------------------
// Locator operations
// -----------------------------------------------------------------------------

// Size returns bytes for BLOBs and UTF-16 logical units for CLOBs and NCLOBs.
//
// Returns:
//   - int64: current length in the LOB family's logical units.
//   - error: a locator or length-overflow error.
func (lob *LOB) Size() (int64, error) { return lob.SizeContext(context.Background()) }

// SizeContext returns the current logical LOB length.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - int64: current length in bytes for BLOBs or UTF-16 units for text LOBs.
//   - error: a locator, cancellation, or length-overflow error.
func (lob *LOB) SizeContext(ctx context.Context) (int64, error) {
	h, err := lob.liveHandle()
	if err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return 0, err
	}
	defer release()
	length, err := h.session.LobLength(ctx, h.kind, h.locator)
	if err != nil {
		return 0, err
	}
	h.length = length
	if length > math.MaxInt64 {
		return 0, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "LOB length overflow")
	}
	return int64(length), nil
}

// ChunkSize returns Oracle's storage chunk size in bytes.
//
// Returns:
//   - int64: Oracle's storage chunk size in bytes.
//   - error: a locator or size-overflow error.
func (lob *LOB) ChunkSize() (int64, error) { return lob.ChunkSizeContext(context.Background()) }

// ChunkSizeContext returns Oracle's storage chunk size in bytes.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - int64: Oracle's storage chunk size in bytes.
//   - error: a locator, cancellation, or size-overflow error.
func (lob *LOB) ChunkSizeContext(ctx context.Context) (int64, error) {
	h, err := lob.liveHandle()
	if err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return 0, err
	}
	defer release()
	size, err := h.session.LobChunkSize(ctx, h.kind, h.locator)
	if err != nil {
		return 0, err
	}
	if size > math.MaxInt64 {
		return 0, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "LOB chunk size overflow")
	}
	return int64(size), nil
}

// Trim changes the server-side LOB length using a background context.
//
// Parameters:
//   - length: target bytes for BLOBs or UTF-16 units for CLOBs and NCLOBs.
//
// Returns:
//   - error: a validation, locator, or server error.
func (lob *LOB) Trim(length int64) error { return lob.TrimContext(context.Background(), length) }

// TrimContext changes the server-side LOB length. Length is bytes for BLOBs
// and UTF-16 logical units for CLOBs and NCLOBs. A text cursor must be at a
// complete UTF-8 code point boundary before trimming.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - length: target bytes for BLOBs or UTF-16 units for CLOBs and NCLOBs.
//
// Returns:
//   - error: a validation, locator, cancellation, or server error.
func (lob *LOB) TrimContext(ctx context.Context, length int64) error {
	if length < 0 {
		return common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "negative LOB length")
	}
	h, err := lob.liveHandle()
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return err
	}
	defer release()
	offset, err := h.cursorOffset("trim")
	if err != nil {
		return err
	}
	result, err := h.session.LobTrim(ctx, h.kind, h.locator, uint64(length))
	if err != nil {
		return err
	}
	h.length = result
	h.nextReadOffset = min(offset, result+1)
	h.pending = nil
	return nil
}

// Open opens the locator for read and write access using a background context.
//
// Returns:
//   - error: a locator or server error.
func (lob *LOB) Open() error { return lob.OpenContext(context.Background()) }

// OpenContext opens the locator for read and write access.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - error: a locator, cancellation, or server error.
func (lob *LOB) OpenContext(ctx context.Context) error {
	h, err := lob.liveHandle()
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return err
	}
	defer release()
	opened, locator, err := h.session.LobOpen(ctx, h.kind, h.locator, openReadWrite)
	if err != nil {
		return err
	}
	if len(locator) != 0 {
		h.locator = append(h.locator[:0], locator...)
	}
	h.opened = h.opened || opened
	return nil
}

// CloseServer closes an explicitly opened locator on the Oracle server.
//
// Returns:
//   - error: a locator or server error.
func (lob *LOB) CloseServer() error { return lob.CloseServerContext(context.Background()) }

// CloseServerContext closes an explicitly opened locator on the Oracle server.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - error: a locator, cancellation, or server error.
func (lob *LOB) CloseServerContext(ctx context.Context) error {
	h, err := lob.liveHandle()
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return err
	}
	defer release()
	locator, err := h.session.LobClose(ctx, h.kind, h.locator)
	if err != nil {
		return err
	}
	if len(locator) != 0 {
		h.locator = append(h.locator[:0], locator...)
	}
	h.opened = false
	return nil
}

// IsOpen reports the Oracle server-side open state using a background context.
//
// Returns:
//   - bool: whether Oracle reports the locator as open.
//   - error: a locator or server error.
func (lob *LOB) IsOpen() (bool, error) { return lob.IsOpenContext(context.Background()) }

// IsOpenContext reports the Oracle server-side open state.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - bool: whether Oracle reports the locator as open.
//   - error: a locator, cancellation, or server error.
func (lob *LOB) IsOpenContext(ctx context.Context) (bool, error) {
	h, err := lob.liveHandle()
	if err != nil {
		return false, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return false, err
	}
	defer release()
	return h.session.LobIsOpen(ctx, h.kind, h.locator)
}

// Close releases local Go state. If Open succeeded, call CloseServer first.
//
// Returns:
//   - error: an error if the locator remains open on the Oracle server.
func (lob *LOB) Close() error {
	if lob.handle == nil {
		return nil
	}
	h := lob.handle
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.opened && h.session != nil && h.session.ValidateLOBLease() == nil {
		return common.NewOracleError(oracleErrors.UnsupportedLobOperation, nil, "close server-open LOB before local Close")
	}
	h.closed = true
	h.locator = nil
	h.pending = nil
	return nil
}

// Free releases a temporary locator or the local state for a persistent
// locator using a background context. It is safe to call more than once.
//
// Returns:
//   - error: a locator or server error for temporary LOB cleanup.
func (lob *LOB) Free() error { return lob.FreeContext(context.Background()) }

// FreeContext releases a temporary locator or the local state for a persistent
// locator. Persistent data stored in Oracle is never deleted by this method.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - error: a locator, cancellation, or server cleanup error.
func (lob *LOB) FreeContext(ctx context.Context) error {
	if lob.handle == nil {
		return nil
	}
	h := lob.handle
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	if h.opened && h.session != nil && h.session.ValidateLOBLease() == nil {
		return common.NewOracleError(oracleErrors.UnsupportedLobOperation, nil, "close server-open LOB before Free")
	}
	if !h.temporary {
		h.closed = true
		h.locator = nil
		h.pending = nil
		return nil
	}
	release, err := h.acquire()
	if err != nil {
		return err
	}
	defer release()
	if err := h.session.LobFree(ctx, h.locator); err != nil {
		return err
	}
	h.closed = true
	h.locator = nil
	h.pending = nil
	return nil
}

// -----------------------------------------------------------------------------
// Driver binding integration
// -----------------------------------------------------------------------------

// LocatorForBind provides this LOB's locator to the driver for binding.
// Applications should pass the typed LOB directly to ExecContext or QueryContext.
//
// Returns:
//   - internallob.LOBLocatorBindValue: a copy of the locator and its session key.
//   - error: a stale, closed, or invalid locator error.
func (lob *LOB) LocatorForBind() (internallob.LOBLocatorBindValue, error) {
	h, err := lob.liveHandle()
	if err != nil {
		return internallob.LOBLocatorBindValue{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return internallob.LOBLocatorBindValue{}, err
	}
	defer release()
	sessionKey := h.session.LobSessionKey()
	if !internallob.ValidKind(h.kind) || len(h.locator) == 0 || sessionKey == nil {
		return internallob.LOBLocatorBindValue{}, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "LOB locator")
	}
	return internallob.LOBLocatorBindValue{
		SessionKey: sessionKey,
		Kind:       h.kind,
		Locator:    append([]byte(nil), h.locator...),
	}, nil
}

// -----------------------------------------------------------------------------
// Interface assertions
// -----------------------------------------------------------------------------

var (
	_ io.Reader = (*LOB)(nil)
	_ io.Writer = (*LOB)(nil)
	_ io.Closer = (*LOB)(nil)
)
