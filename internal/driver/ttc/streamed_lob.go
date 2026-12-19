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
	"io"
	"slices"
	"sync"

	"github.com/oracle/go-oracledb/v26/internal/common"
	driverCommon "github.com/oracle/go-oracledb/v26/internal/driver/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// streamedLob owns a query column until a scanner reads and closes it or
// transfers its persistent locator to a typed LOB on the same checkout.
type streamedLob struct {
	// Lock the stream before its Rows. Rows.Close can cancel an in-flight
	// read without waiting for this mutex.
	mu      sync.Mutex
	owner   *ttcRows
	session *lobSession
	kind    internallob.Kind

	// The locator offset points past the buffered data. A nil locator means
	// the stream was closed or transferred to a typed LOB.
	locator     *locator
	totalLength driverCommon.UB8 // BLOB bytes or UTF-16 units from the row
	pending     []byte           // unread BLOB bytes or UTF-8 text

	// A text prefix can end halfway through a supplementary character.
	pendingHighSurrogate uint16
	invalidated          bool
}

// Only the internal scanners receive the stream. Rows.Next returns a row
// value that keeps these cross-package methods private to the driver.
var _ internallob.LOBSource = (*streamedLob)(nil)

// newStreamedLob decodes the prefetched portion of a non-NULL LOB without
// contacting Oracle. Rows has already validated the locator and copied the
// prefix out of the protocol buffer.
func newStreamedLob(owner *ttcRows, dtype DtyType, prefix driverCommon.B1Array, metadata lobColumnContext) (*streamedLob, error) {
	// TTC replies can update the locator. Keep those changes private to this
	// value, even when a later row reuses the same column metadata.
	loc := newLocator(slices.Clone(metadata.LobLocator), 1)
	if loc.isTemporaryLocator() || loc.isAbstractLocator() {
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "temporary or abstract query LOB")
	}

	lob := &streamedLob{
		owner:       owner,
		session:     lobSessionFor(owner.shelf, owner.sessionContext),
		locator:     loc,
		totalLength: metadata.TotalLobLength,
	}
	var units driverCommon.UB8
	switch dtype {
	case DtyBlob:
		// The row's binary prefix can be read directly without another copy.
		lob.kind = internallob.BLOB
		lob.pending = prefix
		units = driverCommon.UB8(len(prefix))
	case DtyClob:
		lob.kind = internallob.CLOB
		if metadata.CharsetForm == FormNChar {
			lob.kind = internallob.NCLOB
		}
		var err error
		lob.pending, units, lob.pendingHighSurrogate, err = lob.session.decodeTextPrefix(lob.kind, loc, prefix, true)
		if err != nil {
			return nil, err
		}
	default:
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "unsupported LOB column type")
	}

	if units > lob.totalLength {
		return nil, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "decode", "lob", "inline prefix exceeds declared length")
	}
	if lob.pendingHighSurrogate != 0 && units == lob.totalLength {
		return nil, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "decode", "clob", "invalid UTF-16 surrogate pair")
	}
	loc.offset += units
	return lob, nil
}

// KindAndLength reads immutable row metadata. Only a BLOB's length is
// also its byte count in the destination buffer.
func (lob *streamedLob) KindAndLength() (internallob.Kind, uint64) {
	return lob.kind, uint64(lob.totalLength)
}

// TakePersistentLocator transfers the locator and unread bytes without copying
// them. Keep Rows open through registration. A failed transfer leaves the
// locator with the row so another destination can still scan it.
func (lob *streamedLob) TakePersistentLocator(kind internallob.Kind, checkout internallob.LOBCheckout) (internallob.PersistentLocator, error) {
	lob.mu.Lock()
	defer lob.mu.Unlock()
	rows := lob.owner
	rows.mu.Lock()
	defer rows.mu.Unlock()

	_, ownerErr := rows.lobContextLocked()
	if err := lob.checkStateLocked(ownerErr); err != nil {
		return internallob.PersistentLocator{}, err
	}
	if kind != lob.kind {
		return internallob.PersistentLocator{}, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "LOB kind mismatch")
	}

	offset := lob.locator.offset
	if lob.pendingHighSurrogate != 0 {
		// The typed reader receives complete UTF-8 characters. Start its next
		// read at the high surrogate so it can fetch the whole pair.
		offset--
	}
	handle, err := lob.session.registerLOBHandle(checkout, kind, lob.locator, false)
	if err != nil {
		return internallob.PersistentLocator{}, err
	}
	result := internallob.PersistentLocator{
		Handle:  handle,
		Length:  uint64(lob.totalLength),
		Pending: lob.pending,
		Offset:  uint64(offset),
	}
	lob.releaseLocked()
	return result, nil
}

// Read serves buffered bytes first. A fully prefetched column needs no TTC
// requests, including the read that reports EOF.
func (lob *streamedLob) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	lob.mu.Lock()
	ctx, err := lob.contextLocked()
	if err != nil {
		lob.mu.Unlock()
		return 0, err
	}
	if len(lob.pending) > 0 {
		n := lob.copyPending(dst)
		lob.mu.Unlock()
		return n, nil
	}

	offset := lob.locator.offset
	request := driverCommon.UB8(internallob.ReadAmount(lob.kind, uint64(offset), uint64(lob.totalLength)))
	if request == 0 {
		lob.mu.Unlock()
		return 0, io.EOF
	}

	payload, units, err := lob.session.read(ctx, lob.kind, lob.locator, request, lob.pendingHighSurrogate)
	if err != nil {
		lob.invalidateLocked()
		lob.mu.Unlock()
		// Closing Rows can notify connection listeners. Release the stream
		// lock before invoking them.
		lob.owner.invalidateAfterUnsafeLobRPC()
		return 0, err
	}
	defer lob.mu.Unlock()

	// Rows may have closed or been canceled while Oracle was responding.
	if _, err := lob.contextLocked(); err != nil {
		return 0, err
	}
	if len(payload) == 0 || units == 0 {
		lob.invalidateLocked()
		return 0, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "read", "LOB", "invalid response")
	}
	// A text read may consume one more unit to complete a surrogate pair.
	// The complete pair must still fit within the length reported by the row.
	maxUnits := request
	if lob.kind != internallob.BLOB {
		maxUnits++
	}
	if units > maxUnits || units > lob.totalLength-offset+1 {
		lob.invalidateLocked()
		return 0, common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "read", "lob", "logical amount exceeds request or remaining length")
	}

	lob.locator.offset += units
	lob.pendingHighSurrogate = 0
	lob.pending = payload
	return lob.copyPending(dst), nil
}

// copyPending consumes bytes without moving the Oracle offset a second time.
// Release the backing array when the caller has drained the buffer.
func (lob *streamedLob) copyPending(dst []byte) int {
	n := copy(dst, lob.pending)
	lob.pending = lob.pending[n:]
	if len(lob.pending) == 0 {
		lob.pending = nil
	}
	return n
}

// Close releases only the row's local state. A transferred locator belongs
// to its checkout and remains usable after the result closes.
func (lob *streamedLob) Close() error {
	lob.mu.Lock()
	defer lob.mu.Unlock()
	lob.releaseLocked()
	return nil
}

// invalidate discards a column from a row that could not be returned.
func (lob *streamedLob) invalidate() {
	lob.mu.Lock()
	defer lob.mu.Unlock()
	lob.invalidateLocked()
}

// invalidateLocked preserves the invalidation error even after a local Close.
func (lob *streamedLob) invalidateLocked() {
	lob.invalidated = true
	lob.releaseLocked()
}

// releaseLocked drops the stream's references after close, transfer or invalidation.
func (lob *streamedLob) releaseLocked() {
	lob.locator = nil
	lob.pending = nil
	lob.pendingHighSurrogate = 0
}

// contextLocked checks the query and stream while the caller holds lob.mu.
func (lob *streamedLob) contextLocked() (context.Context, error) {
	ctx, err := lob.owner.lobContext()
	return ctx, lob.checkStateLocked(err)
}

// checkStateLocked gives query or session invalidation precedence over local
// Close. The caller holds lob.mu.
func (lob *streamedLob) checkStateLocked(ownerErr error) error {
	if lob.invalidated {
		return common.NewOracleError(oracleErrors.LobValueInvalidated, nil, "Rows owner")
	}
	if ownerErr != nil {
		lob.invalidateLocked()
		return ownerErr
	}
	if lob.locator == nil {
		return common.NewOracleError(oracleErrors.LobValueClosed, nil, "after Close")
	}
	return nil
}
