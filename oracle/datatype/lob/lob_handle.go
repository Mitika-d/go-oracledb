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
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/oracle/go-oracledb/v26/internal/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// -----------------------------------------------------------------------------
// Locator state
// -----------------------------------------------------------------------------

const (
	defaultChunkBytes = uint64(internallob.DefaultBlobLobChunkBytes)
	openReadWrite     = uint8(internallob.LOBOpenReadWrite)
)

// lobHandle owns a locator and its sequential logical cursor. A session
// capability is captured from the dedicated database/sql connection and
// expires when database/sql returns that connection to its pool.
type lobHandle struct {
	mu             sync.Mutex
	session        internallob.LOBSession
	kind           internallob.Kind
	locator        []byte
	nextReadOffset uint64 // one-based Oracle position after pending
	length         uint64 // total length in Oracle logical units
	pending        []byte // unread bytes from prefetch or the most recent locator refill
	temporary      bool
	opened         bool
	closed         bool
}

// refillReadBuffer supplies unread bytes with h.mu and the session lease held.
// It advances nextReadOffset past the fetched bytes, leaving them in pending.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - error: a read error, io.EOF when exhausted, or io.ErrUnexpectedEOF for an empty response.
func (h *lobHandle) refillReadBuffer(ctx context.Context) error {
	if len(h.pending) != 0 {
		return nil
	}
	if h.nextReadOffset == 0 || h.nextReadOffset-1 >= h.length {
		return io.EOF
	}
	// Oracle counts BLOB requests in bytes and text requests in UTF-16 units.
	amount := defaultChunkBytes
	if h.kind != BLOB {
		amount = uint64(internallob.DefaultCharacterLobChunkUnits)
	}
	if remaining := h.length - (h.nextReadOffset - 1); amount > remaining {
		amount = remaining
	}
	data, logical, err := h.session.LobRead(ctx, h.kind, h.locator, h.nextReadOffset, amount)
	if err != nil {
		return err
	}
	if len(data) == 0 || logical == 0 {
		return io.ErrUnexpectedEOF
	}
	h.nextReadOffset += logical
	h.pending = data
	return nil
}

// consumeReadBuffer advances the byte cursor by n positive bytes with h.mu held.
//
// Parameters:
//   - n: number of buffered bytes consumed.
func (h *lobHandle) consumeReadBuffer(n int) {
	h.pending = h.pending[n:]
	if len(h.pending) == 0 {
		h.pending = nil
	}
}

// checkTextBoundary requires the cursor to be at a UTF-8 code point boundary.
// The caller holds h.mu.
//
// Parameters:
//   - operation: operation name included in any boundary error.
//
// Returns:
//   - error: an invalid-buffer error if the cursor is inside a UTF-8 code point.
func (h *lobHandle) checkTextBoundary(operation string) error {
	if h.kind != BLOB && len(h.pending) != 0 && !utf8.RuneStart(h.pending[0]) {
		return common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, operation, "CLOB/NCLOB", "byte cursor is inside a UTF-8 code point")
	}
	return nil
}

// cursorOffset returns the Oracle offset reached by the caller, excluding unread
// data from the fetched offset. The caller holds h.mu.
//
// Parameters:
//   - operation: operation name included in any cursor error.
//
// Returns:
//   - uint64: one-based Oracle logical offset at the caller's cursor.
//   - error: an invalid-buffer error if the buffered offset is inconsistent.
func (h *lobHandle) cursorOffset(operation string) (uint64, error) {
	if err := h.checkTextBoundary(operation); err != nil {
		return 0, err
	}
	unread := uint64(len(h.pending))
	if h.kind != BLOB {
		unread = utf16LogicalLength(h.pending)
	}
	if unread >= h.nextReadOffset {
		return 0, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, operation, "LOB", "buffered data exceeds fetched LOB length")
	}
	return h.nextReadOffset - unread, nil
}

// newHandle copies locator into a new handle for the given session and kind.
//
// Parameters:
//   - session: connection-scoped capability used for locator operations.
//   - kind: BLOB, CLOB, or NCLOB family.
//   - locator: Oracle locator bytes.
//   - temporary: whether this handle owns a temporary locator.
//
// Returns:
//   - *lobHandle: initialized handle with its cursor at the beginning.
func newHandle(session internallob.LOBSession, kind internallob.Kind, locator []byte, temporary bool) *lobHandle {
	return &lobHandle{session: session, kind: kind, locator: append([]byte(nil), locator...), nextReadOffset: 1, temporary: temporary}
}

// liveHandle returns the handle when this LOB still refers to a live locator.
//
// Returns:
//   - *lobHandle: current handle.
//   - error: an invalidation or expired connection-lease error.
func (lob *LOB) liveHandle() (*lobHandle, error) {
	if lob.handle == nil {
		return nil, common.NewOracleError(oracleErrors.LobValueInvalidated, nil, "zero-value LOB")
	}
	h := lob.handle
	if err := h.session.ValidateLOBLease(); err != nil {
		return nil, err
	}
	return h, nil
}

// acquire checks local state and acquires the session's LOB lease.
// The caller must release the returned function after the operation completes.
//
// Returns:
//   - func(): function that releases the acquired lease.
//   - error: an error when the handle is closed or its session is unavailable.
func (h *lobHandle) acquire() (func(), error) {
	if h.closed {
		return nil, common.NewOracleError(oracleErrors.LobValueClosed, nil, "after Close or Free")
	}
	if h.session == nil {
		return nil, common.NewOracleError(oracleErrors.LobValueInvalidated, nil, "missing connection capability")
	}
	return h.session.AcquireLOBLease()
}

// -----------------------------------------------------------------------------
// Read helpers
// -----------------------------------------------------------------------------

// readString consumes a complete UTF-8 prefix from the shared read buffer.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - lob: value whose CLOB or NCLOB cursor is consumed.
//   - maxBytes: positive maximum number of UTF-8 bytes to return.
//
// Returns:
//   - string: next complete UTF-8 text chunk.
//   - error: a read, cursor-boundary, or size-limit error.
func readString(ctx context.Context, lob *LOB, maxBytes int) (string, error) {
	if maxBytes <= 0 {
		return "", common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "read", "CLOB/NCLOB", "maxBytes must be positive")
	}
	h, err := lob.liveHandle()
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	release, err := h.acquire()
	if err != nil {
		return "", err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if h.kind != CLOB && h.kind != NCLOB {
		return "", common.NewOracleError(oracleErrors.UnsupportedLobOperation, nil, "ReadString requires CLOB or NCLOB")
	}
	if err := h.refillReadBuffer(ctx); err != nil {
		return "", err
	}
	if err := h.checkTextBoundary("read"); err != nil {
		return "", err
	}

	end := completeUTF8PrefixLen(h.pending, maxBytes)
	if end == 0 {
		return "", io.ErrShortBuffer
	}
	if !utf8.Valid(h.pending[:end]) {
		return "", common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "read", "CLOB/NCLOB", "invalid UTF-8 payload")
	}
	text := string(h.pending[:end])
	h.consumeReadBuffer(end)
	return text, nil
}

// completeUTF8PrefixLen returns the length of the longest prefix within
// maxBytes that ends at a code point boundary. data starts at a boundary.
//
// Parameters:
//   - data: UTF-8 bytes beginning at a code point boundary.
//   - maxBytes: maximum prefix size in bytes.
//
// Returns:
//   - int: length of the longest complete prefix not exceeding maxBytes.
func completeUTF8PrefixLen(data []byte, maxBytes int) int {
	end := min(maxBytes, len(data))
	for end > 0 && end < len(data) && !utf8.RuneStart(data[end]) {
		end--
	}
	return end
}

// readAllBytes reads into spare result capacity, limiting the output to maxBytes.
// It returns the bytes read and the terminal error, including EOF.
//
// Parameters:
//   - read: function that fills the provided destination slice.
//   - maxBytes: maximum number of bytes to retain.
//
// Returns:
//   - []byte: bytes read before completion or error.
//   - error: terminal read error, including io.EOF.
func readAllBytes(read func([]byte) (int, error), maxBytes int) ([]byte, error) {
	var result []byte
	for len(result) < maxBytes {
		start := len(result)
		remaining := maxBytes - start
		buffer := result
		if cap(buffer) == start {
			buffer = slices.Grow(buffer, min(bytes.MinRead, remaining))
		}
		end := start + min(cap(buffer)-start, remaining, int(defaultChunkBytes))
		n, err := read(buffer[start:end])
		if n > 0 {
			result = buffer[:start+n]
		}
		if err != nil {
			return result, err
		}
		if n == 0 {
			return result, io.ErrNoProgress
		}
	}
	// A result at the limit is valid if the source has reached EOF.
	var extra [1]byte
	n, err := read(extra[:])
	if n > 0 {
		return result, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "read", "BLOB", "in-memory size limit exceeded")
	}
	if err == nil {
		err = io.ErrNoProgress
	}
	return result, err
}

// readAllText accumulates UTF-8 bytes directly in the returned string's buffer.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - lob: value whose remaining CLOB or NCLOB text is read.
//
// Returns:
//   - string: all remaining text read from the value.
//   - error: a read or cursor-boundary error.
func readAllText(ctx context.Context, lob *LOB) (string, error) {
	var output strings.Builder
	for {
		if err := lob.appendTextChunk(ctx, &output); err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			return output.String(), err
		}
	}
}

// appendTextChunk appends buffered UTF-8 to ReadAll's private builder and
// advances the read cursor while the handle and session lease are held.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - output: builder receiving the next complete UTF-8 chunk.
//
// Returns:
//   - error: a read, cursor-boundary, or connection-lease error.
func (lob *LOB) appendTextChunk(ctx context.Context, output *strings.Builder) error {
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
	if err := h.refillReadBuffer(ctx); err != nil {
		return err
	}
	if err := h.checkTextBoundary("read"); err != nil {
		return err
	}
	n := completeUTF8PrefixLen(h.pending, int(defaultChunkBytes))
	output.Write(h.pending[:n])
	h.consumeReadBuffer(n)
	return nil
}

// -----------------------------------------------------------------------------
// Connection and temporary-locator helpers
// -----------------------------------------------------------------------------

// connectionLOBSession obtains the LOB session capability from connection.
//
// Parameters:
//   - connection: dedicated database/sql connection to inspect.
//
// Returns:
//   - internallob.LOBSession: session capability for locator operations.
//   - error: an error when the connection is nil or is not an Oracle connection.
func connectionLOBSession(connection *sql.Conn) (internallob.LOBSession, error) {
	if connection == nil {
		return nil, common.NewOracleError(oracleErrors.InvalidConnection, nil)
	}
	var session internallob.LOBSession
	err := connection.Raw(func(raw any) error {
		provider, ok := raw.(internallob.LOBHandleProvider)
		if !ok {
			return common.NewOracleError(oracleErrors.InvalidConnection, nil, "Oracle LOB connection required")
		}
		var err error
		session, err = provider.NewLOBSession()
		return err
	})
	if err == nil && session == nil {
		return nil, common.NewOracleError(oracleErrors.InvalidConnection, nil, "LOB session capability unavailable")
	}
	return session, err
}

// createTemporaryLocator creates a temporary LOB locator in the given session.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - session: connection-scoped capability for the locator.
//   - kind: BLOB, CLOB, or NCLOB family to create.
//
// Returns:
//   - []byte: newly created locator bytes.
//   - error: a lease, cancellation, or server creation error.
func createTemporaryLocator(ctx context.Context, session internallob.LOBSession, kind internallob.Kind) ([]byte, error) {
	release, err := session.AcquireLOBLease()
	if err != nil {
		return nil, err
	}
	defer release()
	locator, err := session.LobCreate(ctx, kind)
	if err != nil {
		return nil, err
	}
	if len(locator) == 0 {
		return nil, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "empty temporary LOB locator")
	}
	return locator, nil
}

// -----------------------------------------------------------------------------
// Character-set conversion helpers
// -----------------------------------------------------------------------------

// utf16LogicalLength counts the UTF-16 units represented by UTF-8 bytes.
//
// Parameters:
//   - data: valid UTF-8 text.
//
// Returns:
//   - uint64: number of UTF-16 code units represented by data.
func utf16LogicalLength(data []byte) uint64 {
	var length uint64
	for len(data) > 0 {
		r, size := utf8.DecodeRune(data)
		data = data[size:]
		length++
		if r > 0xFFFF {
			length++
		}
	}
	return length
}

// utf8BytesForLogicalPrefix counts bytes acknowledged by a short text write.
// A supplementary rune fits only if both of its UTF-16 units were accepted.
//
// Parameters:
//   - data: UTF-8 text passed to a short write.
//   - logical: number of UTF-16 code units accepted by the server.
//
// Returns:
//   - int: number of corresponding leading UTF-8 bytes acknowledged.
func utf8BytesForLogicalPrefix(data []byte, logical uint64) int {
	var units uint64
	offset := 0
	for offset < len(data) {
		r, size := utf8.DecodeRune(data[offset:])
		n := uint64(1)
		if r > 0xFFFF {
			n++
		}
		if units+n > logical {
			break
		}
		units += n
		offset += size
	}
	return offset
}
