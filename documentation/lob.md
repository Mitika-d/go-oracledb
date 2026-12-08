# Typed Oracle LOB values

The `oracle/datatype/lob` package provides `lob.Blob`, `lob.Clob`, and
`lob.NClob` values for locator-backed operations. Zero values can be used as
`database/sql` scan destinations. BLOB data is exposed as bytes; CLOB and NCLOB
text is exposed as UTF-8. Text LOB sizes, offsets, and trim lengths use Oracle
UTF-16 logical units.

For a complete in-memory result, scan BLOBs into `lob.Bytes` and CLOBs or
NCLOBs into `lob.Text` (from `oracle/datatype/lob`). These scanners read the
entire locator while `Rows` is active and close it before returning. Plain
`[]byte` and `string` destinations do not accept the driver's locator-backed
query values. Materialized scans reject SQL `NULL`; typed `Blob`, `Clob`, and
`NClob` scans preserve NULL as an invalid value.

```go
var binary lob.Bytes
var text lob.Text
if err := db.QueryRowContext(ctx,
	"SELECT payload, body FROM documents WHERE id = :1", id,
).Scan(&binary, &text); err != nil {
	return err
}
```

## Scan a persistent LOB

Keep a dedicated `*sql.Conn` open while using a scanned locator. This lets the
value remain usable after `Rows.Close` without allowing Oracle locators to move
between pooled physical sessions.

```go
conn, err := db.Conn(ctx)
if err != nil {
	return err
}
defer conn.Close()

rows, err := conn.QueryContext(ctx, "SELECT payload FROM documents WHERE id = :1", id)
if err != nil {
	return err
}

var payload lob.Blob
if rows.Next() {
	if err := rows.Scan(&payload); err != nil {
		rows.Close()
		return err
	}
}
if err := rows.Err(); err != nil {
	rows.Close()
	return err
}
if err := rows.Close(); err != nil {
	return err
}

data, err := payload.ReadAllContext(ctx)
if err != nil {
	return err
}
_ = data
return payload.Close()
```

`Clob.ReadAllContext` and `NClob.ReadAllContext` return UTF-8 strings. The
`Read`, `Write`, `WriteTo`, `Size`, `ChunkSize`, `Trim`, `Open`, `CloseServer`,
`IsOpen`, and `Free` methods have context-aware variants as well as
background-context convenience methods. Reads and writes share a sequential
cursor that starts at the beginning of a scanned LOB. A write uses the
position reached by the caller's reads, including when the driver has buffered
more data. `ReadAll` consumes the remaining value.

For queries made through `*sql.DB`, closing `Rows` can return its physical
connection to the pool and expire a live typed locator. If only a Go value is
needed, read it before advancing the result or closing `Rows`:

```go
var payload lob.Blob
if err := rows.Scan(&payload); err != nil {
	return err
}
data, err := payload.ReadAllContext(ctx)
if err != nil {
	return err
}
```

The returned bytes or text are independent of the connection. A live locator
cannot be used after its owning connection is closed or returned to the pool.

SQL `NULL` scans leave a typed value invalid. A non-NULL scan must match its
declared LOB family and contain a persistent table locator; temporary and
abstract locators are rejected. Use a temporary-LOB constructor for new
temporary values.

## Stream CLOB and NCLOB text as strings

After scanning into `lob.Clob` or `lob.NClob`, call `ReadStringContext(ctx,
maxBytes)` repeatedly to process the text in chunks. `ReadString(maxBytes)` uses
`context.Background()`.

`maxBytes` must be positive and limits the number of UTF-8 bytes in each
string. Every successful call returns one or more complete Unicode code
points. A chunk may be shorter than the limit at the end of the prefetched
data or a locator refill. A limit of at least four bytes allows any single
UTF-8 code point to fit. If the first unread code point cannot fit, the method
returns `io.ErrShortBuffer` and leaves that code point available for a retry.
The method returns `("", io.EOF)` after the last chunk.

```go
for {
	text, err := body.ReadStringContext(ctx, 32*1024)
	if err == io.EOF {
		break
	}
	if err != nil {
		return err
	}
	process(text)
}
```

String reads share the cursor with `Read`, `ReadContext`, and `ReadAll`.
If a byte read stops inside a UTF-8 code point, finish it with the byte API
before using `ReadString`, `ReadAll`, a text write, or `Trim`. These operations
return an error at that position and leave the unread bytes in place.
An overwrite in an existing CLOB or NCLOB must also end at a character boundary
in the stored text.

## Create and write a temporary LOB

Temporary LOBs belong to the session. Free them before closing their dedicated
connection.

```go
conn, err := db.Conn(ctx)
if err != nil {
	return err
}
defer conn.Close()

payload, err := lob.CreateTemporaryBlob(ctx, conn)
if err != nil {
	return err
}
defer payload.FreeContext(ctx)

if _, err := payload.WriteContext(ctx, []byte("payload")); err != nil {
	return err
}

if _, err := conn.ExecContext(ctx,
	"INSERT INTO documents (id, payload) VALUES (:1, :2)",
	int64(1), payload,
); err != nil {
	return err
}
return nil
```

Use `CreateTemporaryClob` or `CreateTemporaryNClob` for text values. Their
`Write` methods accept valid UTF-8 bytes, and `WriteString` is provided for
convenience. `Close` drops local Go state; `Free` queues cleanup of a temporary
LOB. For persistent query values, `Free` drops only local state and does not
delete database content. If `Open` succeeds, call `CloseServer` before local
`Close` or `Free`.

The driver currently validates text LOB behavior with database character set
`AL32UTF8` and national character set `AL16UTF16`. NCLOB locator binds require
the `AL16UTF16` national character set.

## Insert LOB values with SQL binds

When the complete value is already available in Go memory, pass a `[]byte` for
a BLOB or a `string` for a CLOB or NCLOB as an ordinary SQL bind value:

```go
_, err := db.ExecContext(ctx,
	"INSERT INTO documents (id, payload) VALUES (:1, :2)",
	id, blobBytes,
)
if err != nil {
	return err
}
```

For ordinary in-memory LOB bind values, use at most 1 GiB (1,073,741,824
bytes) per value. This is a practical usage limit for keeping application
memory bounded. For larger values, create a typed temporary LOB, write the
source in chunks with `WriteContext` or `WriteStringContext`, and bind its
locator in the `INSERT` or `UPDATE` statement. Free the temporary LOB before
closing its dedicated connection.

An ordinary Go bind value is sometimes called an “inline bind.” Oracle's
“inline LOB storage” refers to storing LOB data in the table row and is
controlled separately by the LOB column's storage settings. For Oracle 26ai,
in-row LOB storage can be configured up to 32,000 bytes; the default is 4,000
bytes. See Oracle's [LOB storage documentation](https://docs.oracle.com/en/database/oracle/oracle-database/26/adlob/creating-new-LOB-column.html).

Query prefetch size is controlled by
`oracle.OracleDriverProperties.DefaultLobPrefetchSize`. The default is 32 MiB;
the setting controls prefetched LOB data in bytes. A typed scanner retains the
prefetched bytes as the initial part of its sequential read.
