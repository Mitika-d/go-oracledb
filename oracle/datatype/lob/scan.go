/*
** Copyright (c) 2026 Oracle and/or its affiliates.
**
** The Universal Permissive License (UPL), Version 1.0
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
// SQL scanner implementations
// -----------------------------------------------------------------------------

// Scan implements sql.Scanner for Blob. SQL NULL resets the value to invalid.
// Non-NULL values must be persistent BLOB locators produced by this driver.
//
// Parameters:
//   - src: database/sql source value; nil clears the destination.
//
// Returns:
//   - error: an error if src is not a compatible persistent BLOB locator.
func (blob *Blob) Scan(src any) error {
	if blob == nil {
		return invalidSource("nil *Blob destination")
	}
	return blob.LOB.scan(src, internallob.BLOB)
}

// Scan implements sql.Scanner for Clob. SQL NULL resets the value to invalid.
// Non-NULL values must be persistent CLOB locators produced by this driver.
//
// Parameters:
//   - src: database/sql source value; nil clears the destination.
//
// Returns:
//   - error: an error if src is not a compatible persistent CLOB locator.
func (clob *Clob) Scan(src any) error {
	if clob == nil {
		return invalidSource("nil *Clob destination")
	}
	return clob.LOB.scan(src, internallob.CLOB)
}

// Scan implements sql.Scanner for NClob. SQL NULL resets the value to invalid.
// Non-NULL values must be persistent NCLOB locators produced by this driver.
//
// Parameters:
//   - src: database/sql source value; nil clears the destination.
//
// Returns:
//   - error: an error if src is not a compatible persistent NCLOB locator.
func (clob *NClob) Scan(src any) error {
	if clob == nil {
		return invalidSource("nil *NClob destination")
	}
	return clob.LOB.scan(src, internallob.NCLOB)
}

// Scan implements sql.Scanner for a BLOB query column returned by go-oracledb.
// It reads the locator-backed source completely and closes it before returning.
//
// Parameters:
//   - input: driver query result containing a BLOB source.
//
// Returns:
//   - error: an error if input is NULL, has the wrong LOB kind, or cannot be read.
func (value *Bytes) Scan(input any) error {
	if value == nil {
		return invalidSource("nil *Bytes destination")
	}
	source, err := scanSource(input, internallob.BLOB)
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

// Scan implements sql.Scanner for a CLOB or NCLOB query column returned by
// go-oracledb. It reads the locator-backed source completely and closes it
// before returning.
//
// Parameters:
//   - input: driver query result containing a CLOB or NCLOB source.
//
// Returns:
//   - error: an error if input is NULL, has the wrong LOB kind, or cannot be read.
func (value *Text) Scan(input any) error {
	if value == nil {
		return invalidSource("nil *Text destination")
	}
	source, err := scanSource(input, internallob.CLOB, internallob.NCLOB)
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

// -----------------------------------------------------------------------------
// Locator scanning and adoption
// -----------------------------------------------------------------------------

// reset clears the local value and leaves it ready for another scan.
//
// Parameters:
//   - kind: LOB family expected by the destination.
func (lob *LOB) reset(kind internallob.Kind) {
	lob.handle = nil
	lob.kind = kind
}

// scan adopts a persistent locator into this public value.
//
// Parameters:
//   - src: source that can transfer a persistent locator.
//   - kind: LOB family expected by the destination.
//
// Returns:
//   - error: an error if src is nil, incompatible, or cannot transfer its locator.
func (lob *LOB) scan(src any, kind internallob.Kind) error {
	if lob == nil {
		return invalidSource("nil *LOB destination")
	}
	if src == nil {
		lob.reset(kind)
		return nil
	}
	adopter, ok := src.(internallob.PersistentLocatorAdopter)
	if !ok {
		return invalidSource("persistent locator source required")
	}
	adoption, err := adopter.AdoptPersistentLocator(kind)
	if err != nil {
		return err
	}
	if adoption.Session == nil || len(adoption.Locator) == 0 {
		return invalidSource("incomplete locator adoption")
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

var (
	_ sql.Scanner = (*Blob)(nil)
	_ sql.Scanner = (*Clob)(nil)
	_ sql.Scanner = (*NClob)(nil)
	_ sql.Scanner = (*Bytes)(nil)
	_ sql.Scanner = (*Text)(nil)
)

// -----------------------------------------------------------------------------
// Source validation and materializing reads
// -----------------------------------------------------------------------------

// isNilSource reports whether source is nil, including a typed nil value.
//
// Parameters:
//   - source: candidate LOB source.
//
// Returns:
//   - bool: true when source is nil or contains a nil reference.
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

// scanSource validates input as a non-nil locator source of one of allowed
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

// invalidSource creates the standard error for an invalid LOB scan source.
//
// Parameters:
//   - detail: explanation appended to the invalid-source error.
//
// Returns:
//   - error: the constructed invalid-source error.
func invalidSource(detail string) error {
	return common.NewOracleError(oracleErrors.InvalidLobSource, nil, detail)
}

// scanInto reads the LOB in bounded chunks and closes the source on return.
//
// Parameters:
//   - source: locator source to read and close.
//   - output: destination buffer for the materialized bytes.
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
	if source.Kind() == internallob.BLOB {
		size, err := source.Size()
		if err != nil {
			return err
		}
		if size > math.MaxInt32 {
			return common.NewOracleError(oracleErrors.InvalidLOBBuffer, nil, "scan", "BLOB", "value exceeds MaxInt32")
		}
	}
	buffer := make([]byte, 32*1024)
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
