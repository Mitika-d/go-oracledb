/*
** Copyright (c) 2026 Oracle and/or its affiliates.
**
** The Universal Permissive License (UPL), Version 1.0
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
	"database/sql"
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
	kind   internallob.Kind
}

// Blob is a typed Oracle BLOB value. Its zero value can be used with
// database/sql Rows.Scan.
type Blob struct{ LOB }

// Clob is a typed Oracle CLOB value. Text is read and written as UTF-8.
type Clob struct{ LOB }

// NClob is a typed Oracle NCLOB value. Text is read and written as UTF-8.
type NClob struct{ LOB }

// Bytes is a BLOB scan destination. Its underlying type is []byte. Scan fully
// reads the BLOB into memory and releases the query LOB. SQL NULL is rejected.
type Bytes []byte

// Text is a CLOB or NCLOB scan destination. Its underlying type is string and
// its contents are UTF-8. Scan fully reads the LOB into memory and releases the
// query LOB. SQL NULL is rejected.
type Text string

// Kind identifies a public Oracle LOB family.
type Kind uint8

const (
	// KindUnknown is the zero value for an untyped LOB.
	KindUnknown Kind = iota
	// KindBLOB identifies binary LOB data.
	KindBLOB
	// KindCLOB identifies database-character-set LOB data.
	KindCLOB
	// KindNCLOB identifies national-character-set LOB data.
	KindNCLOB
)

// -----------------------------------------------------------------------------
// LOB kind and handle state
// -----------------------------------------------------------------------------

// Kind reports BLOB for every Blob value, including its zero value.
//
// Returns:
//   - Kind: KindBLOB.
func (blob *Blob) Kind() Kind { return KindBLOB }

// Kind reports CLOB for every Clob value, including its zero value.
//
// Returns:
//   - Kind: KindCLOB.
func (clob *Clob) Kind() Kind { return KindCLOB }

// Kind reports NCLOB for every NClob value, including its zero value.
//
// Returns:
//   - Kind: KindNCLOB.
func (clob *NClob) Kind() Kind { return KindNCLOB }

// Kind reports the statically declared family of this LOB value.
//
// Returns:
//   - Kind: the declared kind, or KindUnknown for a nil or zero-value LOB.
func (lob *LOB) Kind() Kind {
	if lob == nil {
		return KindUnknown
	}
	switch lob.kind {
	case internallob.BLOB:
		return KindBLOB
	case internallob.CLOB:
		return KindCLOB
	case internallob.NCLOB:
		return KindNCLOB
	default:
		return KindUnknown
	}
}

// Valid reports whether the value still has a live connection-scoped locator.
//
// Returns:
//   - bool: true when the locator and its connection lease are valid.
func (lob *LOB) Valid() bool {
	if lob == nil || lob.handle == nil {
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
	if lob == nil || lob.handle == nil {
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

// ReadAll reads the remaining BLOB bytes.
//
// Returns:
//   - []byte: all remaining BLOB bytes.
//   - error: a read error, if one occurs.
func (blob *Blob) ReadAll() ([]byte, error) { return blob.ReadAllContext(context.Background()) }

// ReadAll reads the remaining CLOB text as UTF-8.
//
// Returns:
//   - string: all remaining CLOB text.
//   - error: a read error, if one occurs.
func (clob *Clob) ReadAll() (string, error) { return clob.ReadAllContext(context.Background()) }

// ReadAll reads the remaining NCLOB text as UTF-8.
//
// Returns:
//   - string: all remaining NCLOB text.
//   - error: a read error, if one occurs.
func (clob *NClob) ReadAll() (string, error) { return clob.ReadAllContext(context.Background()) }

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

// ReadAllContext reads the remaining CLOB text as UTF-8. If a byte read left
// the cursor inside a code point, it returns an error before consuming more data.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - string: all remaining CLOB text.
//   - error: a read or UTF-8 cursor-boundary error, if one occurs.
func (clob *Clob) ReadAllContext(ctx context.Context) (string, error) {
	return readAllText(ctx, &clob.LOB)
}

// ReadAllContext reads the remaining NCLOB text as UTF-8. If a byte read left
// the cursor inside a code point, it returns an error before consuming more data.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//
// Returns:
//   - string: all remaining NCLOB text.
//   - error: a read or UTF-8 cursor-boundary error, if one occurs.
func (clob *NClob) ReadAllContext(ctx context.Context) (string, error) {
	return readAllText(ctx, &clob.LOB)
}

// ReadString returns the next CLOB text chunk of up to maxBytes UTF-8 bytes
// using [context.Background]. See [Clob.ReadStringContext] for the byte limit,
// character boundary, and error semantics.
//
// Parameters:
//   - maxBytes: positive maximum number of UTF-8 bytes to return.
//
// Returns:
//   - string: the next complete UTF-8 text chunk.
//   - error: a read error, io.EOF, or io.ErrShortBuffer when the next rune does not fit.
func (clob *Clob) ReadString(maxBytes int) (string, error) {
	return clob.ReadStringContext(context.Background(), maxBytes)
}

// ReadString returns the next NCLOB text chunk of up to maxBytes UTF-8 bytes
// using [context.Background]. See [NClob.ReadStringContext] for the byte limit,
// character boundary, and error semantics.
//
// Parameters:
//   - maxBytes: positive maximum number of UTF-8 bytes to return.
//
// Returns:
//   - string: the next complete UTF-8 text chunk.
//   - error: a read error, io.EOF, or io.ErrShortBuffer when the next rune does not fit.
func (clob *NClob) ReadString(maxBytes int) (string, error) {
	return clob.ReadStringContext(context.Background(), maxBytes)
}

// ReadStringContext reads the next CLOB text chunk. ctx controls cancellation
// and deadlines. maxBytes is the positive limit on returned UTF-8 bytes.
// A nonpositive limit returns an [oracleErrors.InvalidLOBBuffer] error.
//
// A successful call returns a nonempty string of complete Unicode code points
// and a nil error. The chunk may be shorter than maxBytes at the end of the
// prefetched data, a locator refill, or a character that would exceed the limit.
// The method returns an empty string and [io.EOF] when the LOB is exhausted,
// or an empty string and [io.ErrShortBuffer] if the next code point cannot fit.
// Retry with a larger limit to read that code point.
//
// String and byte reads share the same sequential cursor. If a byte read stops
// inside a UTF-8 code point, ReadStringContext returns an
// [oracleErrors.InvalidLOBBuffer] error and leaves the remaining bytes
// available through [LOB.Read] or [LOB.ReadContext].
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - maxBytes: positive maximum number of UTF-8 bytes to return.
//
// Returns:
//   - string: the next complete UTF-8 text chunk.
//   - error: a read error, io.EOF, io.ErrShortBuffer, or a validation error.
func (clob *Clob) ReadStringContext(ctx context.Context, maxBytes int) (string, error) {
	if clob == nil {
		return readString(ctx, nil, maxBytes)
	}
	return readString(ctx, &clob.LOB, maxBytes)
}

// ReadStringContext reads the next NCLOB text chunk. ctx controls cancellation
// and deadlines. maxBytes is the positive limit on returned UTF-8 bytes.
// It returns a nonempty string of complete Unicode code points on success.
// See [Clob.ReadStringContext] for the full chunk, cursor, and error semantics.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - maxBytes: positive maximum number of UTF-8 bytes to return.
//
// Returns:
//   - string: the next complete UTF-8 text chunk.
//   - error: a read error, io.EOF, io.ErrShortBuffer, or a validation error.
func (clob *NClob) ReadStringContext(ctx context.Context, maxBytes int) (string, error) {
	if clob == nil {
		return readString(ctx, nil, maxBytes)
	}
	return readString(ctx, &clob.LOB, maxBytes)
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
	if h.kind != internallob.BLOB && !utf8.Valid(data) {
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
		if h.kind != internallob.BLOB {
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
		if h.kind != internallob.BLOB {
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
			if h.kind != internallob.BLOB {
				acceptedBytes = utf8BytesForLogicalPrefix(part, logical)
			}
			return writtenBytes + acceptedBytes, io.ErrShortWrite
		}
		writtenBytes += len(part)
	}
	return writtenBytes, nil
}

// WriteString writes UTF-8 text at the current CLOB cursor using
// [context.Background]. It returns the number of input bytes written.
//
// Parameters:
//   - text: valid UTF-8 text to write at the current cursor.
//
// Returns:
//   - int: number of input bytes written.
//   - error: a validation, locator, or short-write error.
func (clob *Clob) WriteString(text string) (int, error) {
	return clob.WriteStringContext(context.Background(), text)
}

// WriteString writes UTF-8 text at the current NCLOB cursor using
// [context.Background]. It returns the number of input bytes written.
//
// Parameters:
//   - text: valid UTF-8 text to write at the current cursor.
//
// Returns:
//   - int: number of input bytes written.
//   - error: a validation, locator, or short-write error.
func (clob *NClob) WriteString(text string) (int, error) {
	return clob.WriteStringContext(context.Background(), text)
}

// WriteStringContext writes text at the current CLOB cursor. Text must be
// valid UTF-8. The result counts input bytes, and the cursor advances in
// UTF-16 code units.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - text: valid UTF-8 text to write at the current cursor.
//
// Returns:
//   - int: number of input bytes written.
//   - error: a validation, locator, cancellation, or short-write error.
func (clob *Clob) WriteStringContext(ctx context.Context, text string) (int, error) {
	return clob.WriteContext(ctx, []byte(text))
}

// WriteStringContext writes text at the current NCLOB cursor. Text must be
// valid UTF-8. The result counts input bytes, and the cursor advances in
// UTF-16 code units.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - text: valid UTF-8 text to write at the current cursor.
//
// Returns:
//   - int: number of input bytes written.
//   - error: a validation, locator, cancellation, or short-write error.
func (clob *NClob) WriteStringContext(ctx context.Context, text string) (int, error) {
	return clob.WriteContext(ctx, []byte(text))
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
	if lob == nil || lob.handle == nil {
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
	if lob == nil || lob.handle == nil {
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
// Temporary LOB constructors
// -----------------------------------------------------------------------------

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
	locator, err := createTemporaryLocator(ctx, session, internallob.BLOB)
	if err != nil {
		return nil, err
	}
	return &Blob{LOB{kind: internallob.BLOB, handle: newHandle(session, internallob.BLOB, locator, true)}}, nil
}

// CreateTemporaryClob creates a session-duration temporary CLOB on connection.
// The caller must keep the dedicated *sql.Conn open and Free the value before
// closing that connection.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - connection: dedicated Oracle connection that owns the temporary LOB.
//
// Returns:
//   - *Clob: the new temporary CLOB value.
//   - error: a connection, cancellation, or server creation error.
func CreateTemporaryClob(ctx context.Context, connection *sql.Conn) (*Clob, error) {
	session, err := connectionLOBSession(connection)
	if err != nil {
		return nil, err
	}
	locator, err := createTemporaryLocator(ctx, session, internallob.CLOB)
	if err != nil {
		return nil, err
	}
	return &Clob{LOB{kind: internallob.CLOB, handle: newHandle(session, internallob.CLOB, locator, true)}}, nil
}

// CreateTemporaryNClob creates a session-duration temporary NCLOB on connection.
// The caller must keep the dedicated *sql.Conn open and Free the value before
// closing that connection.
//
// Parameters:
//   - ctx: context used for cancellation and deadlines.
//   - connection: dedicated Oracle connection that owns the temporary LOB.
//
// Returns:
//   - *NClob: the new temporary NCLOB value.
//   - error: a connection, cancellation, or server creation error.
func CreateTemporaryNClob(ctx context.Context, connection *sql.Conn) (*NClob, error) {
	session, err := connectionLOBSession(connection)
	if err != nil {
		return nil, err
	}
	locator, err := createTemporaryLocator(ctx, session, internallob.NCLOB)
	if err != nil {
		return nil, err
	}
	return &NClob{LOB{kind: internallob.NCLOB, handle: newHandle(session, internallob.NCLOB, locator, true)}}, nil
}

// -----------------------------------------------------------------------------
// Driver binding integration
// -----------------------------------------------------------------------------

// DriverLOBLocatorBindValue provides this LOB's locator to database/sql binding.
// Applications should pass the typed LOB directly to ExecContext or QueryContext.
//
// Returns:
//   - internallob.LOBLocatorBindValue: a copy of the locator and its session key.
//   - error: a stale, closed, or invalid locator error.
func (lob *LOB) DriverLOBLocatorBindValue() (internallob.LOBLocatorBindValue, error) {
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
