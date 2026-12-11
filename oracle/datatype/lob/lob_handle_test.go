/*
** Copyright (c) 2026 Oracle and/or its affiliates.
**
** The Universal Permissive License (UPL), Version 1.0
 */

package lob

import "testing"

func TestUTF16PrefixByteAccounting(t *testing.T) {
	if got, want := utf16LogicalLength([]byte("a😀b")), uint64(4); got != want {
		t.Fatalf("utf16LogicalLength() = %d, want %d", got, want)
	}
	if got, want := utf8BytesForLogicalPrefix([]byte("a😀b"), 3), len("a😀"); got != want {
		t.Fatalf("utf8BytesForLogicalPrefix() = %d, want %d", got, want)
	}
	if got, want := utf8BytesForLogicalPrefix([]byte("é😀b"), 2), len("é"); got != want {
		t.Fatalf("prefix that ends within a surrogate pair = %d bytes, want %d", got, want)
	}
}
