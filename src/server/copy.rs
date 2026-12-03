//! `COPY table FROM STDIN`: bulk loading over the connection, as `psql`'s
//! `\copy` and most loaders do it.
//!
//! The client sends the statement, then the data in PostgreSQL's text or CSV
//! copy format. Rows are parsed as they arrive and held as Arrow batches,
//! counted against the query memory pool; when the client says it is done
//! they are inserted in one statement, so a load either happens completely
//! or not at all.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringBuilder, new_null_array};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::{ScalarValue, TableReference};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::sql::sqlparser::ast::{
    CopyLegacyCsvOption, CopyLegacyOption, CopyOption, CopySource, CopyTarget, Ident, ObjectName,
    Statement,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use super::types;
use crate::engine::Engine;

/// Rows are turned into a batch once this many are parsed.
const BATCH_ROWS: usize = 32 * 1024;

/// A refusal, with the SQLSTATE that classifies it.
#[derive(Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

impl Refusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// The data does not follow the copy format.
    fn format(message: impl Into<String>) -> Self {
        Self::new("22P04", message) // bad_copy_file_format
    }

    fn unsupported(message: impl Into<String>) -> Self {
        Self::new("0A000", message) // feature_not_supported
    }
}

type Result<T> = std::result::Result<T, Refusal>;

/// A parsed `COPY ... FROM STDIN` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyIn {
    pub table: TableReference,
    /// The columns the data holds, in order; empty means all of the table's.
    pub columns: Vec<String>,
    pub layout: Layout,
}

/// How the data is laid out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// PostgreSQL's binary copy format; the other fields do not apply.
    binary: bool,
    csv: bool,
    delimiter: u8,
    /// The text that stands for NULL.
    null: Vec<u8>,
    /// The first line names the columns and is skipped.
    header: bool,
    quote: u8,
    escape: u8,
}

impl Layout {
    fn text() -> Self {
        Self {
            binary: false,
            csv: false,
            delimiter: b'\t',
            null: b"\\N".to_vec(),
            header: false,
            quote: b'"',
            escape: b'"',
        }
    }

    fn csv() -> Self {
        Self {
            csv: true,
            delimiter: b',',
            null: Vec::new(),
            ..Self::text()
        }
    }
}

/// A parsed `COPY (query) TO STDOUT` or `COPY table TO STDOUT` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyOut {
    /// The query whose rows are sent.
    pub query: String,
    pub layout: Layout,
}

/// A `COPY` statement that moves rows over the connection.
#[derive(Debug, PartialEq, Eq)]
pub enum Copy {
    In(CopyIn),
    Out(CopyOut),
}

impl Copy {
    /// Parses `sql` if it is a `COPY ... FROM STDIN` or `COPY ... TO STDOUT`
    /// statement and nothing else; `None` leaves it to the SQL engine.
    pub fn parse(sql: &str) -> Option<Result<Self>> {
        // Most statements are not a COPY, and need not be parsed to tell.
        let mentions_copy = sql
            .as_bytes()
            .windows(4)
            .any(|word| word.eq_ignore_ascii_case(b"copy"));
        if !mentions_copy {
            return None;
        }
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
        let over_the_connection = |statement: &Statement| {
            matches!(
                statement,
                Statement::Copy {
                    to: false,
                    target: CopyTarget::Stdin,
                    ..
                } | Statement::Copy {
                    to: true,
                    target: CopyTarget::Stdout,
                    ..
                }
            )
        };
        if !statements.iter().any(over_the_connection) {
            return None;
        }
        // The rows follow the statement on the connection, so nothing else
        // can share its message.
        let alone = Refusal::unsupported(
            "COPY FROM STDIN and COPY TO STDOUT must be sent as a statement of their own",
        );
        let (
            Some(Statement::Copy {
                source,
                to,
                options,
                legacy_options,
                values,
                ..
            }),
            true,
        ) = (statements.pop(), statements.is_empty())
        else {
            return Some(Err(alone));
        };
        // The parser takes whatever follows a COPY FROM STDIN for inline
        // data, and keeps only some of it.
        if !values.is_empty() || !ends_at_first_semicolon(sql) {
            return Some(Err(alone));
        }
        Some(Layout::of(&options, &legacy_options).and_then(|layout| {
            if to && layout.binary {
                Err(Refusal::unsupported(
                    "COPY TO STDOUT in the binary format is not supported; use text or csv",
                ))
            } else if to {
                Ok(Self::Out(CopyOut::of(source, layout)))
            } else {
                CopyIn::of(source, layout).map(Self::In)
            }
        }))
    }
}

impl CopyIn {
    fn of(source: CopySource, layout: Layout) -> Result<Self> {
        let CopySource::Table {
            table_name,
            columns,
        } = source
        else {
            return Err(Refusal::unsupported("COPY FROM needs a table to load"));
        };
        Ok(Self {
            table: table_reference(&table_name)?,
            columns: columns.iter().map(normalized).collect(),
            layout,
        })
    }
}

impl CopyOut {
    fn of(source: CopySource, layout: Layout) -> Self {
        // Identifiers print as they were written, quotes included.
        let query = match source {
            CopySource::Query(query) => query.to_string(),
            CopySource::Table {
                table_name,
                columns,
            } if columns.is_empty() => format!("SELECT * FROM {table_name}"),
            CopySource::Table {
                table_name,
                columns,
            } => {
                let columns: Vec<String> = columns.iter().map(Ident::to_string).collect();
                format!("SELECT {} FROM {table_name}", columns.join(", "))
            }
        };
        Self { query, layout }
    }
}

impl Layout {
    /// The layout a statement's options ask for.
    fn of(options: &[CopyOption], legacy_options: &[CopyLegacyOption]) -> Result<Self> {
        // The format decides the defaults the other options override.
        let mut csv = false;
        let mut binary = false;
        for option in options {
            if let CopyOption::Format(format) = option {
                match format.value.to_ascii_lowercase().as_str() {
                    "csv" => csv = true,
                    "text" => csv = false,
                    "binary" => binary = true,
                    other => {
                        return Err(Refusal::unsupported(format!(
                            "COPY format \"{other}\" is not supported; use text, csv or binary"
                        )));
                    }
                }
            }
        }
        for option in legacy_options {
            match option {
                CopyLegacyOption::Csv(_) => csv = true,
                CopyLegacyOption::Binary => binary = true,
                _ => {}
            }
        }
        if binary {
            let format_only = options
                .iter()
                .all(|option| matches!(option, CopyOption::Format(_)))
                && legacy_options
                    .iter()
                    .all(|option| matches!(option, CopyLegacyOption::Binary));
            if !format_only {
                return Err(Refusal::unsupported(
                    "COPY options other than FORMAT cannot be used with the binary format",
                ));
            }
            return Ok(Self {
                binary: true,
                ..Self::text()
            });
        }
        let mut layout = if csv { Layout::csv() } else { Layout::text() };

        for option in options {
            match option {
                CopyOption::Format(_) => {}
                CopyOption::Delimiter(delimiter) => layout.delimiter = single_byte(*delimiter)?,
                CopyOption::Null(null) => layout.null = null.clone().into_bytes(),
                CopyOption::Header(header) => layout.header = *header,
                CopyOption::Quote(quote) if csv => {
                    // Until ESCAPE says otherwise, the quote escapes itself.
                    if layout.escape == layout.quote {
                        layout.escape = single_byte(*quote)?;
                    }
                    layout.quote = single_byte(*quote)?;
                }
                CopyOption::Escape(escape) if csv => layout.escape = single_byte(*escape)?,
                CopyOption::Encoding(encoding)
                    if encoding.eq_ignore_ascii_case("utf8")
                        || encoding.eq_ignore_ascii_case("utf-8") => {}
                other => {
                    return Err(Refusal::unsupported(format!(
                        "COPY option {other} is not supported"
                    )));
                }
            }
        }
        for option in legacy_options {
            match option {
                CopyLegacyOption::Delimiter(delimiter) => {
                    layout.delimiter = single_byte(*delimiter)?;
                }
                CopyLegacyOption::Null(null) => layout.null = null.clone().into_bytes(),
                CopyLegacyOption::Header => layout.header = true,
                CopyLegacyOption::Csv(csv_options) => {
                    for option in csv_options {
                        match option {
                            CopyLegacyCsvOption::Header => layout.header = true,
                            CopyLegacyCsvOption::Quote(quote) => {
                                if layout.escape == layout.quote {
                                    layout.escape = single_byte(*quote)?;
                                }
                                layout.quote = single_byte(*quote)?;
                            }
                            CopyLegacyCsvOption::Escape(escape) => {
                                layout.escape = single_byte(*escape)?;
                            }
                            other => {
                                return Err(Refusal::unsupported(format!(
                                    "COPY option {other} is not supported"
                                )));
                            }
                        }
                    }
                }
                other => {
                    return Err(Refusal::unsupported(format!(
                        "COPY option {other} is not supported"
                    )));
                }
            }
        }

        Ok(layout)
    }

    /// The line of column names that starts the output, when a header was
    /// asked for.
    pub fn header_line<'a>(&self, names: impl Iterator<Item = &'a str>) -> Option<Bytes> {
        if !self.header {
            return None;
        }
        let mut line = BytesMut::new();
        let mut names = names.peekable();
        let mut first = true;
        while let Some(name) = names.next() {
            self.write_field(
                &mut line,
                first,
                names.peek().is_none(),
                Some(name.as_bytes()),
            );
            first = false;
        }
        Some(line.freeze())
    }

    /// Appends a field to a line being written: the delimiter before it,
    /// unless it is the first, and the end of the line after it if it is
    /// the last.
    pub fn write_field(&self, line: &mut BytesMut, first: bool, last: bool, value: Option<&[u8]>) {
        if !first {
            line.put_u8(self.delimiter);
        }
        match value {
            None => line.put_slice(&self.null),
            Some(value) if self.csv => self.write_csv(line, value),
            Some(value) => self.write_text(line, value),
        }
        if last {
            line.put_u8(b'\n');
        }
    }

    /// The text format: whatever would be taken for structure is escaped
    /// with a backslash.
    fn write_text(&self, line: &mut BytesMut, value: &[u8]) {
        for &byte in value {
            match byte {
                b'\\' => line.put_slice(b"\\\\"),
                b'\n' => line.put_slice(b"\\n"),
                b'\r' => line.put_slice(b"\\r"),
                b'\t' => line.put_slice(b"\\t"),
                0x08 => line.put_slice(b"\\b"),
                0x0c => line.put_slice(b"\\f"),
                0x0b => line.put_slice(b"\\v"),
                byte if byte == self.delimiter => {
                    line.put_u8(b'\\');
                    line.put_u8(byte);
                }
                byte => line.put_u8(byte),
            }
        }
    }

    /// CSV: a value is quoted when it could otherwise be misread, which
    /// includes being taken for NULL.
    fn write_csv(&self, line: &mut BytesMut, value: &[u8]) {
        let structural = |byte: &u8| {
            *byte == self.delimiter || *byte == self.quote || *byte == b'\n' || *byte == b'\r'
        };
        let plain = value != self.null && value != b"\\." && !value.iter().any(structural);
        if plain {
            line.put_slice(value);
            return;
        }
        line.put_u8(self.quote);
        for &byte in value {
            if byte == self.quote || byte == self.escape {
                line.put_u8(self.escape);
            }
            line.put_u8(byte);
        }
        line.put_u8(self.quote);
    }
}

/// Whether nothing but white space follows the first `;` of `sql`, if it
/// has one.
fn ends_at_first_semicolon(sql: &str) -> bool {
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return false;
    };
    tokens
        .iter()
        .skip_while(|token| **token != Token::SemiColon)
        .skip(1)
        .all(|token| matches!(token, Token::Whitespace(_)))
}

fn single_byte(character: char) -> Result<u8> {
    u8::try_from(character)
        .ok()
        .filter(u8::is_ascii)
        .ok_or_else(|| Refusal::unsupported("COPY delimiters and quotes must be single bytes"))
}

/// Unquoted identifiers fold to lower case, as everywhere in the engine.
fn normalized(identifier: &Ident) -> String {
    match identifier.quote_style {
        Some(_) => identifier.value.clone(),
        None => identifier.value.to_ascii_lowercase(),
    }
}

fn table_reference(name: &ObjectName) -> Result<TableReference> {
    let mut parts = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        match part.as_ident() {
            Some(identifier) => parts.push(normalized(identifier)),
            None => return Err(Refusal::unsupported(format!("table name {name}"))),
        }
    }
    let mut parts = parts.into_iter();
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(table), None, _, _) => Ok(TableReference::bare(table)),
        (Some(schema), Some(table), None, _) => Ok(TableReference::partial(schema, table)),
        (Some(catalog), Some(schema), Some(table), None) => {
            Ok(TableReference::full(catalog, schema, table))
        }
        _ => Err(Refusal::unsupported(format!("table name {name}"))),
    }
}

/// A load in progress: the rows received and not yet handed on.
pub struct Load {
    pub table: TableReference,
    /// The columns the data holds, as the table declares them.
    fields: Vec<Field>,
    /// Every column of the table, as it declares them.
    table_fields: Vec<Field>,
    /// For each column of the table, where it is among `fields`, if the
    /// data holds it.
    positions: Vec<Option<usize>>,
    records: Records,
    /// Whether rows come in the binary format.
    is_binary: bool,
    /// Parses binary rows instead of `records`. Taken out while it works.
    binary: Option<BinaryRecords>,
    /// The fields of the rows not yet in a batch, as text, by column.
    builders: Vec<StringBuilder>,
    /// The same for binary rows: decoded values, by column.
    scalars: Vec<Vec<ScalarValue>>,
    rows_building: usize,
    batches: Vec<RecordBatch>,
    /// The table's columns, all nullable: the schema of the batches.
    schema: SchemaRef,
    /// Accounts for `batches`.
    reservation: MemoryReservation,
    /// Accounts for what is held downstream, such as a row group being
    /// written.
    downstream: MemoryReservation,
    rows: u64,
}

impl Load {
    /// Starts a load of `columns` of a table with schema `table_schema`.
    pub fn new(copy: CopyIn, table_schema: &Schema, engine: &Engine) -> Result<Self> {
        let fields: Vec<Field> = if copy.columns.is_empty() {
            table_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect()
        } else {
            let mut fields = Vec::with_capacity(copy.columns.len());
            for column in &copy.columns {
                let field = table_schema.field_with_name(column).map_err(|_| {
                    Refusal::new(
                        "42703", // undefined_column
                        format!("column \"{column}\" of table {} does not exist", copy.table),
                    )
                })?;
                if fields.contains(field) {
                    return Err(Refusal::new(
                        "42701", // duplicate_column
                        format!("column \"{column}\" specified more than once"),
                    ));
                }
                fields.push(field.clone());
            }
            fields
        };
        let table_fields: Vec<Field> = table_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect();
        let positions = table_fields
            .iter()
            .map(|column| {
                fields
                    .iter()
                    .position(|field| field.name() == column.name())
            })
            .collect();
        // NOT NULL is checked as batches are made, with a clearer message
        // than the batch itself would give.
        let schema = Arc::new(Schema::new(
            table_fields
                .iter()
                .map(|field| field.clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let pool = &engine.context().runtime_env().memory_pool;
        Ok(Self {
            table: copy.table,
            builders: fields.iter().map(|_| StringBuilder::new()).collect(),
            scalars: fields.iter().map(|_| Vec::new()).collect(),
            is_binary: copy.layout.binary,
            binary: copy.layout.binary.then(BinaryRecords::default),
            fields,
            table_fields,
            positions,
            records: Records::new(copy.layout),
            rows_building: 0,
            batches: Vec::new(),
            schema,
            reservation: MemoryConsumer::new("COPY FROM STDIN").register(pool),
            downstream: MemoryConsumer::new("COPY FROM STDIN[writer]").register(pool),
            rows: 0,
        })
    }

    /// The batches made since the last call, each with every column of the
    /// table. Their memory stays accounted for until [`Self::release`].
    pub fn take_batches(&mut self) -> Vec<RecordBatch> {
        std::mem::take(&mut self.batches)
    }

    /// Stops accounting for a batch that has been handed on.
    pub fn release(&mut self, batch: &RecordBatch) {
        let size = batch.get_array_memory_size().min(self.reservation.size());
        self.reservation.shrink(size);
    }

    /// Accounts for `bytes` held downstream of the load.
    pub fn hold_downstream(&mut self, bytes: usize) -> Result<()> {
        self.downstream
            .try_resize(bytes)
            .map_err(|_| out_of_memory())
    }

    /// Ends the data stream: the last rows become a batch.
    pub fn end(&mut self) -> Result<()> {
        if let Some(mut binary) = self.binary.take() {
            let ended = binary.finish();
            self.binary = Some(binary);
            ended?;
            return self.flush();
        }
        let mut records = std::mem::take(&mut self.records);
        records.finish(&mut |row| self.push(row))?;
        self.flush()
    }

    /// Whether the client sends PostgreSQL's binary copy format.
    pub fn is_binary(&self) -> bool {
        self.is_binary
    }

    /// The number of columns the client is to send.
    pub fn columns(&self) -> usize {
        self.fields.len()
    }

    /// Takes in the next piece of the data stream.
    pub fn receive(&mut self, data: &[u8]) -> Result<()> {
        if let Some(mut binary) = self.binary.take() {
            let received = binary.feed(data, &mut |row| self.push(row));
            self.binary = Some(binary);
            return received;
        }
        let mut records = std::mem::take(&mut self.records);
        let received = records.feed(data, &mut |row| self.push(row));
        self.records = records;
        received
    }

    /// Ends the stream and returns all the rows as batches with every
    /// column of the table, and the memory reserved for them.
    pub fn finish(mut self) -> Result<(SchemaRef, Vec<RecordBatch>, MemoryReservation)> {
        self.end()?;
        Ok((self.schema, self.batches, self.reservation))
    }

    fn push(&mut self, row: &[Option<&[u8]>]) -> Result<()> {
        self.rows += 1;
        if row.len() != self.fields.len() {
            let problem = if row.len() < self.fields.len() {
                "missing data for column"
            } else {
                "extra data after the last expected column"
            };
            return Err(Refusal::format(format!(
                "row {}: {problem} (expected {} columns, found {})",
                self.rows,
                self.fields.len(),
                row.len()
            )));
        }
        if self.is_binary {
            for ((values, field), value) in self.scalars.iter_mut().zip(&self.fields).zip(row) {
                let decoded = match value {
                    Some(bytes) => types::decode_copy_field(bytes, field.data_type()),
                    None => ScalarValue::try_from(&types::copy_field_type(field.data_type())),
                };
                values.push(decoded.map_err(|error| {
                    Refusal::new(
                        "22P03", // invalid_binary_representation
                        format!(
                            "row {}, column \"{}\": {}",
                            self.rows,
                            field.name(),
                            error.strip_backtrace()
                        ),
                    )
                })?);
            }
            self.rows_building += 1;
            if self.rows_building >= BATCH_ROWS {
                self.flush()?;
            }
            return Ok(());
        }
        for (builder, value) in self.builders.iter_mut().zip(row) {
            match value {
                Some(bytes) => {
                    let text = std::str::from_utf8(bytes).map_err(|_| {
                        Refusal::new(
                            "22021", // character_not_in_repertoire
                            format!("row {}: invalid UTF-8", self.rows),
                        )
                    })?;
                    builder.append_value(text);
                }
                None => builder.append_null(),
            }
        }
        self.rows_building += 1;
        if self.rows_building >= BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    /// Turns the rows parsed so far into a batch of the columns' types.
    fn flush(&mut self) -> Result<()> {
        if self.rows_building == 0 {
            return Ok(());
        }
        let first_row = self.rows - self.rows_building as u64 + 1;
        // An unparseable value is an error, not a NULL.
        let strict = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        let mut loaded: Vec<ArrayRef> = Vec::with_capacity(self.fields.len());
        let binary = self.is_binary;
        for ((builder, values), field) in self
            .builders
            .iter_mut()
            .zip(&mut self.scalars)
            .zip(&self.fields)
        {
            let raw: ArrayRef = if binary {
                ScalarValue::iter_to_array(std::mem::take(values))
                    .map_err(|error| Refusal::new("22P03", error.strip_backtrace()))?
            } else {
                Arc::new(builder.finish())
            };
            let column = cast_with_options(&raw, field.data_type(), &strict).map_err(|error| {
                Refusal::new(
                    "22P02", // invalid_text_representation
                    format!(
                        "column \"{}\", in rows {first_row} to {}: {error}",
                        field.name(),
                        self.rows
                    ),
                )
            })?;
            loaded.push(column);
        }
        let rows = self.rows_building;
        self.rows_building = 0;

        // Every column of the table, NULL where the data has none.
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.table_fields.len());
        for (field, position) in self.table_fields.iter().zip(&self.positions) {
            let column = match position {
                Some(position) => loaded[*position].clone(),
                None => new_null_array(field.data_type(), rows),
            };
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(Refusal::new(
                    "23502", // not_null_violation
                    format!(
                        "null value in column \"{}\" of relation {} violates not-null \
                         constraint, in rows {first_row} to {}",
                        field.name(),
                        self.table,
                        self.rows
                    ),
                ));
            }
            columns.push(column);
        }
        let batch = RecordBatch::try_new(self.schema.clone(), columns)
            .map_err(|error| Refusal::new("XX000", error.to_string()))?;
        self.reservation
            .try_grow(batch.get_array_memory_size())
            .map_err(|_| out_of_memory())?;
        self.batches.push(batch);
        Ok(())
    }
}

fn out_of_memory() -> Refusal {
    Refusal::new(
        "53000", // insufficient_resources
        "the data does not fit in the query memory pool; load it in smaller pieces",
    )
}

/// Splits a stream in PostgreSQL's binary copy format, which arrives in
/// arbitrary pieces, into rows of raw field values.
#[derive(Default)]
struct BinaryRecords {
    /// Received bytes not yet part of a complete row.
    pending: Vec<u8>,
    header_read: bool,
    /// The trailer was seen; anything after it is ignored.
    ended: bool,
}

/// Starts every binary copy stream.
const BINARY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

impl BinaryRecords {
    fn feed(
        &mut self,
        data: &[u8],
        row: &mut impl FnMut(&[Option<&[u8]>]) -> Result<()>,
    ) -> Result<()> {
        if self.ended {
            return Ok(());
        }
        self.pending.extend_from_slice(data);
        let mut at = 0;
        if !self.header_read {
            // Signature, flags, and the length of a header extension.
            if self.pending.len() < 19 {
                return Ok(());
            }
            if &self.pending[..11] != BINARY_SIGNATURE {
                return Err(Refusal::format("COPY file signature not recognized"));
            }
            let extension = u32::from_be_bytes(read4(&self.pending, 15)) as usize;
            if self.pending.len() < 19 + extension {
                return Ok(());
            }
            at = 19 + extension;
            self.header_read = true;
        }
        let mut fields: Vec<Option<(usize, usize)>> = Vec::new();
        let outcome = loop {
            let start = at;
            if self.pending.len() < at + 2 {
                break Ok(());
            }
            let count = i16::from_be_bytes([self.pending[at], self.pending[at + 1]]);
            at += 2;
            if count == -1 {
                self.ended = true;
                at = self.pending.len();
                break Ok(());
            }
            if count < 0 {
                break Err(Refusal::format(format!("invalid field count {count}")));
            }
            fields.clear();
            let mut complete = true;
            for _ in 0..count {
                if self.pending.len() < at + 4 {
                    complete = false;
                    break;
                }
                let length = i32::from_be_bytes(read4(&self.pending, at));
                at += 4;
                if length == -1 {
                    fields.push(None);
                    continue;
                }
                let Ok(length) = usize::try_from(length) else {
                    return Err(Refusal::format(format!("invalid field length {length}")));
                };
                if self.pending.len() < at + length {
                    complete = false;
                    break;
                }
                fields.push(Some((at, at + length)));
                at += length;
            }
            if !complete {
                at = start;
                break Ok(());
            }
            let values: Vec<Option<&[u8]>> = fields
                .iter()
                .map(|field| field.map(|(from, to)| &self.pending[from..to]))
                .collect();
            if let Err(error) = row(&values) {
                break Err(error);
            }
        };
        self.pending.drain(..at);
        outcome
    }

    fn finish(&mut self) -> Result<()> {
        // An empty stream is an empty load; anything else must be whole.
        if self.pending.is_empty() || self.ended {
            return Ok(());
        }
        Err(Refusal::format(
            "the binary COPY data ends part way through a row",
        ))
    }
}

fn read4(bytes: &[u8], at: usize) -> [u8; 4] {
    [bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]
}

/// Splits a copy data stream, which arrives in arbitrary pieces, into rows.
#[derive(Default)]
struct Records {
    layout: Option<Layout>,
    /// Received bytes that are not yet a complete line.
    pending: Vec<u8>,
    /// How far `pending` has been searched for the end of its line, and the
    /// state of that search.
    scanned: usize,
    in_quotes: bool,
    escaped: bool,
    header_pending: bool,
    /// The end-of-data marker was seen; what follows is ignored.
    ended: bool,
}

impl Records {
    fn new(layout: Layout) -> Self {
        Self {
            header_pending: layout.header,
            layout: Some(layout),
            ..Self::default()
        }
    }

    fn feed(
        &mut self,
        data: &[u8],
        row: &mut impl FnMut(&[Option<&[u8]>]) -> Result<()>,
    ) -> Result<()> {
        let Some(layout) = self.layout.clone() else {
            return Ok(());
        };
        self.pending.extend_from_slice(data);
        let mut start = 0;
        let mut outcome = Ok(());
        while let (Some(end), true) = (self.line_end(&layout), outcome.is_ok()) {
            let line = &self.pending[start..end];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            outcome = line_fields(
                &layout,
                line,
                &mut self.ended,
                &mut self.header_pending,
                row,
            );
            start = end + 1;
        }
        self.pending.drain(..start);
        self.scanned -= start;
        outcome
    }

    /// The data is over: what is pending is the last line, if it is one.
    fn finish(&mut self, row: &mut impl FnMut(&[Option<&[u8]>]) -> Result<()>) -> Result<()> {
        let Some(layout) = self.layout.clone() else {
            return Ok(());
        };
        if self.in_quotes {
            return Err(Refusal::format("unterminated quoted field"));
        }
        let line = std::mem::take(&mut self.pending);
        if line.is_empty() {
            return Ok(());
        }
        let line = line.strip_suffix(b"\r").unwrap_or(&line);
        line_fields(
            &layout,
            line,
            &mut self.ended,
            &mut self.header_pending,
            row,
        )
    }

    /// The position of the newline that ends the line being received, once
    /// it has arrived. A newline inside a quoted CSV field, or after a
    /// backslash in the text format, is data.
    fn line_end(&mut self, layout: &Layout) -> Option<usize> {
        while self.scanned < self.pending.len() {
            let byte = self.pending[self.scanned];
            self.scanned += 1;
            if self.escaped {
                self.escaped = false;
            } else if layout.csv {
                if byte == layout.quote {
                    self.in_quotes = !self.in_quotes;
                } else if self.in_quotes && byte == layout.escape {
                    self.escaped = true;
                } else if byte == b'\n' && !self.in_quotes {
                    return Some(self.scanned - 1);
                }
            } else if byte == b'\\' {
                self.escaped = true;
            } else if byte == b'\n' {
                return Some(self.scanned - 1);
            }
        }
        None
    }
}

/// Hands one line's fields to `row`, unless the line is the header, the
/// end-of-data marker, or comes after it.
fn line_fields(
    layout: &Layout,
    line: &[u8],
    ended: &mut bool,
    header_pending: &mut bool,
    row: &mut impl FnMut(&[Option<&[u8]>]) -> Result<()>,
) -> Result<()> {
    if *ended {
        return Ok(());
    }
    if line == b"\\." {
        *ended = true;
        return Ok(());
    }
    if std::mem::take(header_pending) {
        return Ok(());
    }
    let mut fields = Vec::new();
    if layout.csv {
        csv_fields(layout, line, &mut fields)?;
    } else {
        text_fields(layout, line, &mut fields);
    }
    let fields: Vec<Option<&[u8]>> = fields.iter().map(Option::as_deref).collect();
    row(&fields)
}

/// Splits a line of the text format: fields separated by the delimiter, with
/// backslash escapes.
fn text_fields(layout: &Layout, line: &[u8], fields: &mut Vec<Option<Vec<u8>>>) {
    let mut start = 0;
    let mut position = 0;
    loop {
        let at_end = position >= line.len();
        if at_end || line[position] == layout.delimiter {
            let raw = &line[start..position.min(line.len())];
            fields.push((raw != layout.null).then(|| unescaped(raw)));
            if at_end {
                return;
            }
            start = position + 1;
            position += 1;
        } else if line[position] == b'\\' {
            position += 2;
        } else {
            position += 1;
        }
    }
}

/// Resolves the text format's backslash escapes.
fn unescaped(raw: &[u8]) -> Vec<u8> {
    let mut text = Vec::with_capacity(raw.len());
    let mut bytes = raw.iter().copied().peekable();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            text.push(byte);
            continue;
        }
        let Some(escape) = bytes.next() else {
            text.push(b'\\');
            break;
        };
        match escape {
            b'b' => text.push(0x08),
            b'f' => text.push(0x0c),
            b'n' => text.push(b'\n'),
            b'r' => text.push(b'\r'),
            b't' => text.push(b'\t'),
            b'v' => text.push(0x0b),
            b'0'..=b'7' => {
                // Up to three octal digits.
                let mut value = u32::from(escape - b'0');
                for _ in 0..2 {
                    match bytes.peek() {
                        Some(digit @ b'0'..=b'7') => {
                            value = value * 8 + u32::from(digit - b'0');
                            bytes.next();
                        }
                        _ => break,
                    }
                }
                text.push(value as u8);
            }
            b'x' if bytes.peek().is_some_and(u8::is_ascii_hexdigit) => {
                // Up to two hexadecimal digits.
                let mut value = 0;
                for _ in 0..2 {
                    match bytes.peek().and_then(|digit| (*digit as char).to_digit(16)) {
                        Some(digit) => {
                            value = value * 16 + digit;
                            bytes.next();
                        }
                        None => break,
                    }
                }
                text.push(value as u8);
            }
            // Any other character stands for itself, which is how the
            // delimiter, a newline and the backslash are written.
            other => text.push(other),
        }
    }
    text
}

/// Splits a CSV record. An unquoted field equal to the null text is NULL; a
/// quoted one never is.
fn csv_fields(layout: &Layout, line: &[u8], fields: &mut Vec<Option<Vec<u8>>>) -> Result<()> {
    let mut field = Vec::new();
    let mut quoted = false;
    let mut in_quotes = false;
    let mut position = 0;
    while position < line.len() {
        let byte = line[position];
        let next = line.get(position + 1).copied();
        position += 1;
        if in_quotes {
            if byte == layout.escape && (next == Some(layout.quote) || next == Some(layout.escape))
            {
                // An escaped quote or escape character.
                field.push(line[position]);
                position += 1;
            } else if byte == layout.quote {
                in_quotes = false;
            } else {
                field.push(byte);
            }
        } else if byte == layout.quote {
            in_quotes = true;
            quoted = true;
        } else if byte == layout.delimiter {
            let null = !quoted && field == layout.null;
            fields.push((!null).then(|| std::mem::take(&mut field)));
            field.clear();
            quoted = false;
        } else {
            field.push(byte);
        }
    }
    if in_quotes {
        return Err(Refusal::format("unterminated quoted field"));
    }
    let null = !quoted && field == layout.null;
    fields.push((!null).then_some(field));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> CopyIn {
        match Copy::parse(sql) {
            Some(Ok(Copy::In(copy))) => copy,
            other => panic!("{sql}: {other:?}"),
        }
    }

    fn parsed_out(sql: &str) -> CopyOut {
        match Copy::parse(sql) {
            Some(Ok(Copy::Out(copy))) => copy,
            other => panic!("{sql}: {other:?}"),
        }
    }

    /// One line written with `layout`.
    fn written(layout: &Layout, fields: &[Option<&str>]) -> String {
        let mut line = BytesMut::new();
        for (index, field) in fields.iter().enumerate() {
            layout.write_field(
                &mut line,
                index == 0,
                index + 1 == fields.len(),
                field.map(str::as_bytes),
            );
        }
        String::from_utf8(line.to_vec()).unwrap()
    }

    /// The rows of `data`, fed in pieces of `piece` bytes.
    fn rows(layout: &Layout, data: &[u8], piece: usize) -> Result<Vec<Vec<Option<String>>>> {
        let mut rows = Vec::new();
        let mut collect = |row: &[Option<&[u8]>]| {
            rows.push(
                row.iter()
                    .map(|field| field.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
                    .collect(),
            );
            Ok(())
        };
        let mut records = Records::new(layout.clone());
        for piece in data.chunks(piece) {
            records.feed(piece, &mut collect)?;
        }
        records.finish(&mut collect)?;
        Ok(rows)
    }

    fn row(fields: &[Option<&str>]) -> Vec<Option<String>> {
        fields
            .iter()
            .map(|field| field.map(str::to_string))
            .collect()
    }

    #[test]
    fn recognises_copy_from_stdin_only() {
        assert!(Copy::parse("SELECT 1").is_none());
        assert!(Copy::parse("COPY (SELECT 1) TO '/tmp/x' STORED AS PARQUET").is_none());
        assert!(Copy::parse("COPY t FROM '/tmp/x.csv'").is_none());
        assert!(Copy::parse("COPY t TO '/tmp/x.csv'").is_none());

        assert_eq!(
            parsed("COPY events FROM stdin;"),
            parsed("copy Events FROM STDIN")
        );
        let copy = parsed("copy Events FROM STDIN");
        assert_eq!(copy.table, TableReference::bare("events"));
        assert!(copy.columns.is_empty());
        assert_eq!(copy.layout, Layout::text());

        let copy = parsed(r#"COPY ops."Mixed" (id, "Name") FROM STDIN"#);
        assert_eq!(copy.table, TableReference::partial("ops", "Mixed"));
        assert_eq!(copy.columns, ["id", "Name"]);
    }

    #[test]
    fn reads_options_in_both_spellings() {
        // What `\copy t from 'file' csv header` sends.
        let legacy = parsed("COPY  t FROM STDIN csv header").layout;
        let modern = parsed("COPY t FROM STDIN WITH (FORMAT csv, HEADER true)").layout;
        assert_eq!(legacy, modern);
        assert!(legacy.csv && legacy.header);
        assert_eq!(legacy.delimiter, b',');
        assert!(legacy.null.is_empty());

        let layout =
            parsed("COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ';', NULL 'NA', QUOTE '''')")
                .layout;
        assert_eq!(layout.delimiter, b';');
        assert_eq!(layout.null, b"NA");
        assert_eq!((layout.quote, layout.escape), (b'\'', b'\''));

        let layout = parsed("COPY t FROM STDIN WITH (DELIMITER '|', NULL '')").layout;
        assert!(!layout.csv);
        assert_eq!(layout.delimiter, b'|');
    }

    #[test]
    fn refuses_what_it_cannot_read() {
        for sql in [
            "COPY t FROM STDIN WITH (FORMAT binary, DELIMITER ',')",
            "COPY t FROM STDIN WITH (FORMAT csv, FORCE_NULL (a))",
            "COPY t FROM STDIN; SELECT 1",
            "COPY t TO STDOUT; SELECT 1",
            "SELECT 1; COPY t TO STDOUT",
            "COPY t TO STDOUT WITH (FORMAT binary)",
        ] {
            let parsed = Copy::parse(sql);
            let Some(Err(refusal)) = parsed else {
                panic!("{sql}: {parsed:?}");
            };
            assert_eq!(refusal.code, "0A000", "{sql}");
        }
    }

    #[test]
    fn text_format_escapes_and_nulls() {
        let data =
            b"1\tplain\t\\N\n2\ttab\\there\tline\\nbreak\n3\t\\\\N\t\\x41\\101\\.\n\\.\nignored\n";
        let expected = vec![
            row(&[Some("1"), Some("plain"), None]),
            row(&[Some("2"), Some("tab\there"), Some("line\nbreak")]),
            row(&[Some("3"), Some("\\N"), Some("AA.")]),
        ];
        // However the stream is cut into messages.
        for piece in [1, 2, 3, 7, data.len()] {
            assert_eq!(
                rows(&Layout::text(), data, piece).unwrap(),
                expected,
                "{piece}"
            );
        }
    }

    #[test]
    fn text_format_keeps_empty_fields_and_a_last_line_without_newline() {
        assert_eq!(
            rows(&Layout::text(), b"a\t\tc\r\n\t\t\nx\ty\tz", 4).unwrap(),
            vec![
                row(&[Some("a"), Some(""), Some("c")]),
                row(&[Some(""), Some(""), Some("")]),
                row(&[Some("x"), Some("y"), Some("z")]),
            ]
        );
    }

    #[test]
    fn csv_quotes_nulls_and_embedded_newlines() {
        let layout = Layout {
            header: true,
            ..Layout::csv()
        };
        let data = b"id,name,note\n1,plain,\n2,\"quoted, with comma\",\"\"\n3,\"two\nlines\",\"say \"\"hi\"\"\"\n";
        let expected = vec![
            row(&[Some("1"), Some("plain"), None]),
            row(&[Some("2"), Some("quoted, with comma"), Some("")]),
            row(&[Some("3"), Some("two\nlines"), Some("say \"hi\"")]),
        ];
        for piece in [1, 2, 5, 11, data.len()] {
            assert_eq!(rows(&layout, data, piece).unwrap(), expected, "{piece}");
        }
    }

    #[test]
    fn csv_with_a_separate_escape_character() {
        let layout = Layout {
            escape: b'\\',
            ..Layout::csv()
        };
        assert_eq!(
            rows(&layout, b"\"a \\\"b\\\" c\",\"back\\\\slash\"\n", 3).unwrap(),
            vec![row(&[Some("a \"b\" c"), Some("back\\slash")])]
        );
    }

    #[test]
    fn csv_rejects_an_unterminated_quote() {
        let refusal = rows(&Layout::csv(), b"1,\"never closed\n", 4).unwrap_err();
        assert_eq!(refusal.code, "22P04");
    }

    #[test]
    fn copy_to_stdout_becomes_a_query() {
        let copy = parsed_out("COPY events TO STDOUT");
        assert_eq!(copy.query, "SELECT * FROM events");
        assert_eq!(copy.layout, Layout::text());

        let copy =
            parsed_out(r#"copy ops."Mixed" (id, "Name") to stdout with (format csv, header)"#);
        assert_eq!(copy.query, r#"SELECT id, "Name" FROM ops."Mixed""#);
        assert!(copy.layout.csv && copy.layout.header);

        // What `\copy (select ...) to 'file' csv` sends.
        let copy = parsed_out("COPY  ( SELECT a, count(*) FROM t GROUP BY a ) TO STDOUT csv");
        assert_eq!(copy.query, "SELECT a, count(*) FROM t GROUP BY a");
        assert!(copy.layout.csv);
    }

    #[test]
    fn written_lines_read_back_as_the_same_rows() {
        let rows: Vec<Vec<Option<&str>>> = vec![
            vec![Some("1"), Some("plain"), None],
            vec![Some(""), Some("tab\there, comma"), Some("two\nlines\r")],
            vec![Some("\\N"), Some("say \"hi\""), Some("back\\slash")],
            vec![Some("\\."), Some("NA"), Some("'single'")],
        ];
        let layouts = [
            Layout::text(),
            Layout::csv(),
            // In the text format a value equal to the null text cannot be
            // told from NULL, in PostgreSQL either; this one is not in the data.
            Layout {
                delimiter: b'|',
                null: b"<null>".to_vec(),
                ..Layout::text()
            },
            Layout {
                delimiter: b';',
                null: b"NA".to_vec(),
                quote: b'\'',
                escape: b'\\',
                ..Layout::csv()
            },
        ];
        for layout in layouts {
            let mut data = String::new();
            for fields in &rows {
                data.push_str(&written(&layout, fields));
            }
            let expected: Vec<Vec<Option<String>>> =
                rows.iter().map(|fields| row(fields)).collect();
            assert_eq!(
                super::tests::rows(&layout, data.as_bytes(), 5).unwrap(),
                expected,
                "{layout:?}\n{data}"
            );
        }
    }

    #[test]
    fn writes_what_postgres_writes() {
        assert_eq!(
            written(&Layout::text(), &[Some("a\tb"), None, Some("c\\d")]),
            "a\\tb\t\\N\tc\\\\d\n"
        );
        assert_eq!(
            written(
                &Layout::csv(),
                &[Some("a,b"), None, Some(""), Some("say \"hi\"")]
            ),
            "\"a,b\",,\"\",\"say \"\"hi\"\"\"\n"
        );
        let header = Layout {
            header: true,
            ..Layout::csv()
        };
        assert_eq!(
            header.header_line(["id", "full name"].into_iter()).unwrap(),
            "id,full name\n"
        );
        assert!(Layout::csv().header_line(["id"].into_iter()).is_none());
    }

    /// The two raw fields of a row.
    type RawRow = (Option<Vec<u8>>, Option<Vec<u8>>);

    /// A binary copy stream of rows of an INT8 and a TEXT column.
    fn binary_stream(rows: &[(Option<i64>, Option<&str>)]) -> Vec<u8> {
        let mut data = BINARY_SIGNATURE.to_vec();
        data.extend_from_slice(&0_i32.to_be_bytes());
        // A header extension, which is to be skipped.
        data.extend_from_slice(&3_i32.to_be_bytes());
        data.extend_from_slice(b"xyz");
        for (number, text) in rows {
            data.extend_from_slice(&2_i16.to_be_bytes());
            match number {
                Some(number) => {
                    data.extend_from_slice(&8_i32.to_be_bytes());
                    data.extend_from_slice(&number.to_be_bytes());
                }
                None => data.extend_from_slice(&(-1_i32).to_be_bytes()),
            }
            match text {
                Some(text) => {
                    data.extend_from_slice(&(text.len() as i32).to_be_bytes());
                    data.extend_from_slice(text.as_bytes());
                }
                None => data.extend_from_slice(&(-1_i32).to_be_bytes()),
            }
        }
        data.extend_from_slice(&(-1_i16).to_be_bytes());
        data
    }

    #[test]
    fn binary_copy_is_read_however_it_is_cut() {
        assert!(
            parsed("COPY t FROM STDIN WITH (FORMAT binary)")
                .layout
                .binary
        );
        assert!(parsed("COPY t FROM STDIN BINARY").layout.binary);

        let rows = [(Some(1), Some("one")), (None, Some("")), (Some(-7), None)];
        let data = binary_stream(&rows);
        for piece in [1, 2, 3, 7, 19, data.len()] {
            let mut seen: Vec<RawRow> = Vec::new();
            let mut records = BinaryRecords::default();
            for chunk in data.chunks(piece) {
                records
                    .feed(chunk, &mut |row| {
                        seen.push((row[0].map(<[u8]>::to_vec), row[1].map(<[u8]>::to_vec)));
                        Ok(())
                    })
                    .unwrap();
            }
            records.finish().unwrap();
            let expected: Vec<RawRow> = rows
                .iter()
                .map(|(number, text)| {
                    (
                        number.map(|number| number.to_be_bytes().to_vec()),
                        text.map(|text| text.as_bytes().to_vec()),
                    )
                })
                .collect();
            assert_eq!(seen, expected, "{piece}");
        }
    }

    #[test]
    fn broken_binary_copy_is_refused() {
        let mut records = BinaryRecords::default();
        let refused = records
            .feed(b"NOTCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0", &mut |_| Ok(()))
            .unwrap_err();
        assert_eq!(refused.code, "22P04");

        let data = binary_stream(&[(Some(1), Some("one"))]);
        let mut records = BinaryRecords::default();
        records
            .feed(&data[..data.len() - 6], &mut |_| Ok(()))
            .unwrap();
        assert_eq!(records.finish().unwrap_err().code, "22P04");
    }
}
