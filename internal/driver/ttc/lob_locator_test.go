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
	"bytes"
	"testing"

	"github.com/oracle/go-oracledb/v26/internal/driver/common"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// newTestTemporaryLocator returns an initialized temporary locator with a
// deterministic ten-byte LOB ID for distinguishing frees in tests.
func newTestTemporaryLocator(seed byte) *locator {
	data := make(common.B1Array, kolbLobIDOffset+kolbLobIDLength)
	data[koll2FlagOffset] = kolblInitializedFlag
	data[koll4FlagOffset] = kolblTemporaryFlagByte
	for index := 0; index < kolbLobIDLength; index++ {
		data[kolbLobIDOffset+index] = seed + byte(index)
	}
	return newLocator(data, 1)
}

// TestLobLocator_ValidateFreeableLOB checks which locators can be queued
// for cleanup. Only initialized temporary or abstract locators with a
// complete LOB ID and no value-based flags qualify.
func TestLobLocator_ValidateFreeableLOB(t *testing.T) {
	t.Parallel()

	short := newTestTemporaryLocator(1)
	short.locatorBytes = short.locatorBytes[:kolbLobIDOffset+kolbLobIDLength-1]
	quasi := newTestTemporaryLocator(2)
	quasi.locatorBytes[kolbVersionOffset+1] = quasiLocatorVersion
	valueBased := newTestTemporaryLocator(3)
	valueBased.locatorBytes[koll1FlagOffset] |= kolblValueBasedLocatorFlag
	uninitialized := newTestTemporaryLocator(4)
	uninitialized.locatorBytes[koll2FlagOffset] &^= kolblInitializedFlag
	persistent := newTestTemporaryLocator(5)
	persistent.locatorBytes[koll4FlagOffset] &^= kolblTemporaryFlagByte
	abstract := newTestTemporaryLocator(6)
	abstract.locatorBytes[koll4FlagOffset] &^= kolblTemporaryFlagByte
	abstract.locatorBytes[koll1FlagOffset] |= kolblAbstractLocatorFlag

	tests := []struct {
		name     string
		loc      *locator
		freeable bool
	}{
		{"temporary locator", newTestTemporaryLocator(7), true},
		{"abstract locator without temporary flag", abstract, true},
		{"nil locator", nil, false},
		{"last LOB ID byte missing", short, false},
		{"quasi locator version", quasi, false},
		{"value-based locator", valueBased, false},
		{"uninitialized temporary locator", uninitialized, false},
		{"persistent locator", persistent, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.loc.validateFreeableLOB()
			if !test.freeable {
				requireErrorCode(t, err, oracleErrors.InvalidLOBBuffer)
			} else if err != nil {
				t.Fatalf("validateFreeableLOB() = %v", err)
			}
		})
	}
}

// TestLobLocator_FlagBoundaries checks each flag at the shortest valid
// length and with its byte missing. A truncated locator must read as unset.
func TestLobLocator_FlagBoundaries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		offset int
		value  byte
		check  func(*locator) bool
	}{
		{"quasi version", kolbVersionOffset + 1, quasiLocatorVersion, (*locator).isQuasiLocator},
		{"value based", koll1FlagOffset, kolblValueBasedLocatorFlag, (*locator).isValueBasedLocator},
		{"abstract", koll1FlagOffset, kolblAbstractLocatorFlag, (*locator).isAbstractLocator},
		{"read only", koll3FlagOffset, kolblReadOnlyFlag, (*locator).isReadOnlyLocator},
		{"variable width", koll3FlagOffset, kolblVaryingWidthFlag, (*locator).isLobCharsetVariableWidth},
		{"little endian", koll4FlagOffset, kolblVaryingWidthLittleEndianFlag, (*locator).isLobCharsetLittleEndian},
		{"temporary", koll4FlagOffset, kolblTemporaryFlagByte, (*locator).isTemporaryLocator},
		{"open", koll4FlagOffset, kolblOpenFlagByte, (*locator).isOpenLocator},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := make(common.B1Array, test.offset+1)
			if test.check(newLocator(data[:test.offset], 1)) {
				t.Error("missing flag byte reported as set")
			}
			if test.check(newLocator(data, 1)) {
				t.Error("zero flag byte reported as set")
			}
			data[test.offset] = test.value
			if !test.check(newLocator(data, 1)) {
				t.Errorf("flag byte %#x reported as unset", test.value)
			}
		})
	}
}

// TestLobLocator_AccessState verifies that opening and closing preserve
// unrelated flags and leave a truncated locator untouched.
func TestLobLocator_AccessState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		mode      lobOpenMode
		truncated bool
		wantFlags byte
	}{
		{name: "read only", mode: lobOpenModeReadOnly, wantFlags: kolblOpenFlagByte},
		{name: "read write", mode: lobOpenModeReadWrite, wantFlags: kolblOpenFlagByte | kolblReadWriteFlagByte},
		{name: "missing access byte", mode: lobOpenModeReadWrite, truncated: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			loc := newTestTemporaryLocator(1)
			if test.truncated {
				loc.locatorBytes = loc.locatorBytes[:koll4FlagOffset]
			}
			before := loc.Snapshot()
			want := bytes.Clone(before)
			if !test.truncated {
				want[koll4FlagOffset] |= test.wantFlags
			}
			loc.setOpenState()
			loc.setAccessMode(test.mode)
			if !bytes.Equal(loc.locatorBytes, want) {
				t.Errorf("open locator = % X, want % X", loc.locatorBytes, want)
			}
			loc.clearAccessState()
			if !bytes.Equal(loc.locatorBytes, before) {
				t.Errorf("closed locator = % X, want % X", loc.locatorBytes, before)
			}
		})
	}
}
