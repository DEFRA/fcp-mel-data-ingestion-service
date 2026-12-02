"use strict";

const { TextDecoder } = require("node:util");

const MAX_DATA_ROWS = 100_000;
const MAX_RECORD_BYTES = 1_000_000;
const MIN_COLUMNS = 2;
const HEADER_ROWS = 1;
const NEXT_CHARACTER = 1;
const SKIP_CHARACTER = 2;

function fail(code) {
  const error = new Error(code);
  error.pilotCode = code;
  throw error;
}

function decodeInput(buffer) {
  let text;

  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(buffer);
  } catch {
    fail("CSV_NOT_UTF8");
  }

  if (text.includes("\0")) {
    fail("CSV_CONTAINS_NUL");
  }

  return text.replace(/^\uFEFF/, "");
}

class CsvReader {
  constructor() {
    this.records = [];
    this.blankLines = 0;
    this.resetRow();
  }

  resetRow() {
    this.row = [];
    this.field = "";
    this.quoted = false;
    this.afterQuote = false;
    this.touched = false;
  }

  endField() {
    this.row.push(this.field);
    this.field = "";
    this.afterQuote = false;
  }

  isEmptyLine() {
    return !this.touched &&
      this.row.length === 0 &&
      this.field === "";
  }

  endRow() {
    if (this.isEmptyLine()) {
      this.blankLines++;
    } else {
      this.storeRow();
    }

    this.resetRow();
  }

  storeRow() {
    this.endField();
    this.records.push(this.row);

    if (this.records.length > MAX_DATA_ROWS + HEADER_ROWS) {
      fail("CSV_TOO_MANY_ROWS");
    }
  }

  readQuoted(character, nextCharacter) {
    if (character !== '"') {
      this.field += character;
      return NEXT_CHARACTER;
    }

    if (nextCharacter === '"') {
      this.field += '"';
      return SKIP_CHARACTER;
    }

    this.quoted = false;
    this.afterQuote = true;
    return NEXT_CHARACTER;
  }

  startQuotedField() {
    if (this.field !== "") {
      fail("CSV_UNEXPECTED_QUOTE");
    }

    this.quoted = true;
    this.touched = true;
  }

  readFieldCharacter(character) {
    if (this.afterQuote) {
      fail("CSV_CHARACTERS_AFTER_QUOTE");
    }

    if (character === '"') {
      this.startQuotedField();
    } else {
      this.field += character;
      this.touched = true;
    }

    return NEXT_CHARACTER;
  }

  readUnquoted(character, nextCharacter) {
    switch (character) {
      case "\r":
        this.endRow();
        return nextCharacter === "\n"
          ? SKIP_CHARACTER
          : NEXT_CHARACTER;

      case "\n":
        this.endRow();
        return NEXT_CHARACTER;

      case ",":
        this.touched = true;
        this.endField();
        return NEXT_CHARACTER;

      default:
        return this.readFieldCharacter(character);
    }
  }

  readCharacter(character, nextCharacter) {
    if (this.quoted) {
      return this.readQuoted(character, nextCharacter);
    }

    return this.readUnquoted(character, nextCharacter);
  }

  finish() {
    if (this.quoted) {
      fail("CSV_UNCLOSED_QUOTE");
    }

    if (!this.isEmptyLine()) {
      this.endRow();
    }

    return {
      records: this.records,
      blankLines: this.blankLines
    };
  }

  read(text) {
    let index = 0;

    while (index < text.length) {
      index += this.readCharacter(text[index], text[index + 1]);
    }

    return this.finish();
  }
}

function isUnsupportedHeader(name) {
  return name.trim() === "" ||
    name.includes(".") ||
    name.startsWith("$");
}

function validateHeaders(headers) {
  if (headers.length < MIN_COLUMNS) {
    fail("CSV_SEPARATOR_OR_HEADER_UNEXPECTED");
  }

  if (headers.some(isUnsupportedHeader)) {
    fail("CSV_UNSUPPORTED_HEADER");
  }

  const normalisedHeaders = headers.map(name => name.trim());

  if (new Set(normalisedHeaders).size !== headers.length) {
    fail("CSV_DUPLICATE_HEADERS");
  }
}

function createDocument(headers, values) {
  if (values.length !== headers.length) {
    fail("CSV_ROW_WIDTH_MISMATCH");
  }

  const entries = headers.map((name, index) => [name, values[index]]);
  const document = Object.fromEntries(entries);
  const size = Buffer.byteLength(JSON.stringify(document), "utf8");

  if (size > MAX_RECORD_BYTES) {
    fail("CSV_RECORD_TOO_LARGE");
  }

  return document;
}

function parseCsv(buffer) {
  const text = decodeInput(buffer);
  const reader = new CsvReader();
  const { records, blankLines } = reader.read(text);

  if (records.length <= HEADER_ROWS) {
    fail("CSV_HAS_NO_DATA_ROWS");
  }

  const [headers, ...dataRecords] = records;
  validateHeaders(headers);

  const rows = dataRecords.map(values => createDocument(headers, values));

  return { headers, rows, blankLines };
}

module.exports = { parseCsv };