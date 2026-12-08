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
	"fmt"
	"os"
	"testing"

	oracleTest "github.com/oracle/go-oracledb/v26/internal/tests"
)

func TestMain(m *testing.M) {
	if err := oracleTest.InitConfig(); err != nil {
		fmt.Fprintf(os.Stderr, "InitConfig failed: %v\n", err)
		os.Exit(1)
	}
	TestEnvironement = oracleTest.TestEnvironement
	TestingConfig = oracleTest.TestingConfig
	DefaultTestConfig = oracleTest.DefaultTestConfig
	TestCategories = oracleTest.TestCategories
	os.Exit(m.Run())
}

type TestConfig = oracleTest.TestConfig

type TestingEnvironment = oracleTest.TestingEnvironment

var (
	DefaultTestConfig *TestConfig
	TestEnvironement  TestingEnvironment
	TestingConfig     *TestConfig
	TestCategories    oracleTest.TestCategoryList
)

var testCases = []oracleTest.CategorizedTestCase{
	{Name: "TestLOB_Blob_Scan", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_Scan},
	{Name: "TestLOB_Blob_TrimPreservesUnreadPosition", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_TrimPreservesUnreadPosition},
	{Name: "TestLOB_Blob_ReadRejectsExpiredConnectionLease", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_ReadRejectsExpiredConnectionLease},
	{Name: "TestLOB_Blob_MetadataAndServerLifecycle", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_MetadataAndServerLifecycle},
	{Name: "TestLOB_Blob_WriteTo", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_WriteTo},
	{Name: "TestLOB_ReadAllBytesRespectsMaxSize", Categories: "unitary", Exclusive: false, Fn: TestLOB_ReadAllBytesRespectsMaxSize},
	{Name: "TestLOB_Clob_ScanRejectsInvalidInputs", Categories: "unitary", Exclusive: false, Fn: TestLOB_Clob_ScanRejectsInvalidInputs},
	{Name: "TestLOB_Clob_ReadAll", Categories: "unitary", Exclusive: false, Fn: TestLOB_Clob_ReadAll},
	{Name: "TestLOB_Clob_Write", Categories: "unitary", Exclusive: false, Fn: TestLOB_Clob_Write},
	{Name: "TestLOB_CharacterLOB_CreateTemporary", Categories: "unitary", Exclusive: false, Fn: TestLOB_CharacterLOB_CreateTemporary},
	{Name: "TestLOB_TextReadStringSharesByteCursor", Categories: "unitary", Exclusive: false, Fn: TestLOB_TextReadStringSharesByteCursor},
	{Name: "TestLOB_NClob_ScanAndReadAllText", Categories: "unitary", Exclusive: false, Fn: TestLOB_NClob_ScanAndReadAllText},
	{Name: "TestLOB_Blob_CreateTemporaryOnDedicatedConn", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_CreateTemporaryOnDedicatedConn},
	{Name: "TestLOB_Blob_DatabaseSQLRowsScanRemainsReadableAfterRowsClose", Categories: "unitary", Exclusive: false, Fn: TestLOB_Blob_DatabaseSQLRowsScanRemainsReadableAfterRowsClose},
	{Name: "TestLOB_Materialized_BytesReadsAndCloses", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_BytesReadsAndCloses},
	{Name: "TestLOB_Materialized_TextReadsCharacterKindsAndCloses", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_TextReadsCharacterKindsAndCloses},
	{Name: "TestLOB_Materialized_RejectsNullAndWrongKind", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_RejectsNullAndWrongKind},
	{Name: "TestLOB_Materialized_WrongKindReturnsCloseError", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_WrongKindReturnsCloseError},
	{Name: "TestLOB_Materialized_RejectsTypedNilSource", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_RejectsTypedNilSource},
	{Name: "TestLOB_Materialized_ScanPropagatesReadErrors", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_ScanPropagatesReadErrors},
	{Name: "TestLOB_Materialized_ReadAllSizeErrors", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_ReadAllSizeErrors},
	{Name: "TestLOB_Materialized_ReadAllErrors", Categories: "unitary", Exclusive: false, Fn: TestLOB_Materialized_ReadAllErrors},
	{Name: "TestLOB_UTF16PrefixByteAccounting", Categories: "unitary", Exclusive: false, Fn: TestLOB_UTF16PrefixByteAccounting},
}

func TestLOB_CategoryExecutor(t *testing.T) {
	oracleTest.RunCategoryExecutor(t, TestCategories, testCases)
}
