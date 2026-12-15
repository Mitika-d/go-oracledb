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
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"

	"github.com/oracle/go-oracledb/v26/internal/common"
	driverCommon "github.com/oracle/go-oracledb/v26/internal/driver/common"
	internallob "github.com/oracle/go-oracledb/v26/internal/lob"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// blobLocatorBind is the private TTC-ready bind value for a BLOB locator.
type blobLocatorBind struct {
	locator driverCommon.B1Array // Owned TTC locator bytes emitted by the bind encoder.
}

// clobLocatorBind selects the CLOB bind descriptor for a locator.
type clobLocatorBind struct {
	locator driverCommon.B1Array
}

// nclobLocatorBind selects the NCLOB bind descriptor for a locator.
type nclobLocatorBind struct {
	locator driverCommon.B1Array
}

// prepareLOBLocatorBinds resolves typed LOB values, validates their session,
// and converts them to private TTC bind values. The caller retains ownership
// of each locator.
func prepareLOBLocatorBinds(
	shelf *ttiShelf[driverCommon.MessageType],
	sessionContext *driverCommon.SessionContext,
	args []driver.NamedValue,
) ([]driver.NamedValue, error) {
	var prepared []driver.NamedValue
	for index, arg := range args {
		provider, ok := arg.Value.(internallob.LOBLocatorBindValueProvider)
		if !ok {
			continue
		}
		// A nil typed LOB pointer implements the provider, but calling its
		// promoted method would dereference the nil outer value.
		providerValue := reflect.ValueOf(provider)
		if providerValue.Kind() == reflect.Pointer && providerValue.IsNil() {
			return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "nil LOB locator bind value")
		}
		value, err := provider.LocatorForBind()
		if err != nil {
			return nil, err
		}
		bind, err := bindLOBLocatorValue(shelf, sessionContext, value)
		if err != nil {
			return nil, err
		}
		if prepared == nil {
			prepared = append([]driver.NamedValue(nil), args...)
		}
		prepared[index].Value = bind
	}
	if prepared == nil {
		return args, nil
	}
	return prepared, nil
}

// bindLOBLocatorValue converts a provider's owned snapshot into a TTC bind.
// The snapshot must come from the same physical session as the statement.
func bindLOBLocatorValue(
	shelf *ttiShelf[driverCommon.MessageType],
	sessionContext *driverCommon.SessionContext,
	value internallob.LOBLocatorBindValue,
) (driver.Value, error) {
	owner, ok := value.SessionKey.(*ttiShelf[driverCommon.MessageType])
	if !ok || owner == nil || owner != shelf || len(value.Locator) == 0 {
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "LOB locator connection or metadata")
	}
	locator := driverCommon.B1Array(value.Locator)
	switch value.Kind {
	case internallob.BLOB:
		return blobLocatorBind{locator: locator}, nil
	case internallob.CLOB:
		if len(locator) <= koll3FlagOffset {
			return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "CLOB locator")
		}
		// Oracle expects the varying-width flag on a CLOB locator bind.
		locator[koll3FlagOffset] |= kolblVaryingWidthFlag
		return clobLocatorBind{locator: locator}, nil
	case internallob.NCLOB:
		if charsetID := sessionContext.SessionNCharCharacterSet(); charsetID != al16Utf16CharSet {
			return nil, common.NewOracleError(oracleErrors.UnsupportedCharacterSet, nil, charsetID)
		}
		return nclobLocatorBind{locator: locator}, nil
	default:
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "LOB locator kind")
	}
}

// finishLOBLocatorBindExecution invalidates the session after an ambiguous TTC
// exchange involving a caller-owned locator. Run it only after attempting to
// queue the request, so local validation errors leave the session usable.
func finishLOBLocatorBindExecution(
	shelf *ttiShelf[driverCommon.MessageType],
	messages []driverCommon.Message[driverCommon.MessageType],
	executionErr error,
) {
	if executionErr == nil || isTerminalOracleError(executionErr) {
		return
	}
	for _, message := range messages {
		rxd, ok := message.(*tTIrxd)
		if !ok {
			continue
		}
		for _, bind := range rxd.bindValues {
			switch bind.metadata.goType {
			case reflect.TypeFor[blobLocatorBind](), reflect.TypeFor[clobLocatorBind](), reflect.TypeFor[nclobLocatorBind]():
				abandonLobSession(shelf)
				return
			}
		}
	}
}

// isTerminalOracleError reports whether err is a direct Oracle error returned
// after the TTC exchange reached a terminal server response.
func isTerminalOracleError(err error) bool {
	for err != nil {
		if sqlErr, ok := err.(oracleErrors.SQLError); ok {
			return strings.HasPrefix(sqlErr.ErrorCode(), "ORA-")
		}
		err = errors.Unwrap(err)
	}
	return false
}

// encodeLOBLocatorBind returns the locator bytes from a TTC-ready LOB bind.
// bindLOBLocatorValue has already validated the bind metadata and ensured the
// bind owns the locator bytes, so this encoder can return them directly.
//
// Parameters:
//   - value: A driver.Value containing a prepared BLOB, CLOB, or NCLOB locator bind.
//
// Returns:
//   - driverCommon.B1Array: The owned TTC locator bytes.
//   - error: InvalidLobSource if value is not a LOB locator bind value.
func encodeLOBLocatorBind(value driver.Value) (driverCommon.B1Array, error) {
	switch bind := value.(type) {
	case blobLocatorBind:
		return bind.locator, nil
	case clobLocatorBind:
		return bind.locator, nil
	case nclobLocatorBind:
		return bind.locator, nil
	default:
		return nil, common.NewOracleError(oracleErrors.InvalidLobSource, nil, "LOB locator bind type")
	}
}
