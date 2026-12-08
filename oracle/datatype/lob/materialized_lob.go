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
	"database/sql"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"

	"github.com/oracle/go-oracledb/v26/internal/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// -----------------------------------------------------------------------------
// Materializing scan destinations
// -----------------------------------------------------------------------------

const materializedLOBReadChunkSize = 32 * 1024

// Bytes is a BLOB scan destination that materializes the complete value in
// memory. SQL NULL and values larger than MaxInt32 bytes are rejected.
type Bytes []byte

// Scan implements sql.Scanner for a BLOB query column returned by go-oracledb.
// It reads the locator-backed source completely and closes it before returning.
//
// Parameters:
//   - input: driver query result containing a BLOB source.
//
// Returns:
//   - error: an error for NULL, a kind mismatch, an oversized value, or a read failure.
func (value *Bytes) Scan(input any) error {
	source, err := scanSource(input, BLOB)
	if err != nil {
		return err
	}
	var output bytes.Buffer
	if err := scanInto(source, &output); err != nil {
		return err
	}
	data := output.Bytes()
	if data == nil {
		data = make([]byte, 0)
	}
	*value = Bytes(data)
	return nil
}

// Text is a CLOB or NCLOB scan destination that materializes the complete
// UTF-8 value in memory. SQL NULL and values larger than MaxInt32 bytes are
// rejected.
type Text string

// Scan implements sql.Scanner for a CLOB or NCLOB query column returned by
// go-oracledb. It reads the locator-backed source completely and closes it
// before returning.
//
// Parameters:
//   - input: driver query result containing a CLOB or NCLOB source.
//
// Returns:
//   - error: an error for NULL, a kind mismatch, an oversized value, or a read failure.
func (value *Text) Scan(input any) error {
	source, err := scanSource(input, CLOB, NCLOB)
	if err != nil {
		return err
	}
	var output strings.Builder
	if err := scanInto(source, &output); err != nil {
		return err
	}
	*value = Text(output.String())
	return nil
}

var (
	_ sql.Scanner = (*Bytes)(nil)
	_ sql.Scanner = (*Text)(nil)
)

// -----------------------------------------------------------------------------
// Source validation and materializing reads
// -----------------------------------------------------------------------------

// isNilSource reports whether source is nil, including a typed nil value.
func isNilSource(source internallob.LOBSource) bool {
	if source == nil {
		return true
	}
	value := reflect.ValueOf(source)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// scanSource validates input as a non-nil LOB source of one of the allowed
// kinds. It closes an incompatible source before returning an error.
//
// Parameters:
//   - input: value to validate as a driver LOB source.
//   - allowed: LOB kinds accepted by the destination.
//
// Returns:
//   - internallob.LOBSource: validated compatible source.
//   - error: an error for nil, unsupported, or incompatible input.
func scanSource(input any, allowed ...internallob.Kind) (internallob.LOBSource, error) {
	if input == nil {
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "NULL LOB value")
	}
	source, ok := input.(internallob.LOBSource)
	if !ok || isNilSource(source) {
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "source type")
	}
	for _, kind := range allowed {
		if source.Kind() == kind {
			return source, nil
		}
	}
	kindErr := common.NewOracleError(oracleErrors.InvalidLobSource, nil, "LOB kind")
	return nil, errors.Join(kindErr, source.Close())
}

// scanInto reads the LOB in bounded chunks and closes the source on return.
//
// Parameters:
//   - source: LOB source to read and close.
//   - output: writer with a length that receives the materialized bytes.
//
// Returns:
//   - error: a read, write, size-limit, or close error.
func scanInto(source internallob.LOBSource, output interface {
	io.Writer
	Len() int
}) (err error) {
	defer func() {
		if closeErr := source.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if source.Kind() == BLOB {
		size, err := source.Size()
		if err != nil {
			return err
		}
		if size > math.MaxInt32 {
			return common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "scan", "BLOB", "value exceeds MaxInt32")
		}
	}
	buffer := make([]byte, materializedLOBReadChunkSize)
	for {
		n, err := source.Read(buffer)
		if n != 0 {
			if int64(output.Len())+int64(n) > math.MaxInt32 {
				return common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "scan", "LOB", "value exceeds MaxInt32")
			}
			if written, err := output.Write(buffer[:n]); err != nil {
				return err
			} else if written != n {
				return io.ErrShortWrite
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
}
