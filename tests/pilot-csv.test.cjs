"use strict";

const assert = require("node:assert/strict");
const { describe, it } = require("node:test");
const { parseCsv } = require("../scripts/pilot-csv.cjs");

const MAX_DATA_ROWS = 100_000;
const MAX_RECORD_BYTES = 1_000_000;

function parse(text) {
  return parseCsv(Buffer.from(text, "utf8"));
}

function expectError(text, code) {
  assert.throws(
    () => parse(text),
    error => {
      assert.equal(error.message, code);
      assert.equal(error.pilotCode, code);
      return true;
    }
  );
}

describe("CSV value preservation", () => {
  it("preserves identifiers, zeros, blanks and ambiguous dates as strings", () => {
    const result = parse(
      "id,value,note,date\n00123,0,,01/02/2025\n"
    );

    assert.deepEqual(result.rows, [{
      id: "00123",
      value: "0",
      note: "",
      date: "01/02/2025"
    }]);
  });

  it("preserves headings and does not rename business fields", () => {
    const result = parse(
      "Row_Key,Statistical_Unit\nBOO-SPE-0004,Summer\n"
    );

    assert.deepEqual(result.headers, ["Row_Key", "Statistical_Unit"]);
    assert.equal(result.rows[0].Statistical_Unit, "Summer");
    assert.equal(
      Object.hasOwn(result.rows[0], "Temporal_Unit"),
      false
    );
  });

  it("preserves surrounding whitespace in accepted values and headings", () => {
    const result = parse(" id ,note\n 001 , text \n");

    assert.deepEqual(result.rows, [{
      " id ": " 001 ",
      note: " text "
    }]);
  });

  it("preserves Unicode characters", () => {
    const result = parse("id,note\n1,Forêt 🌳\n");

    assert.equal(result.rows[0].note, "Forêt 🌳");
  });
});

describe("CSV quoting and record boundaries", () => {
  it("parses quoted commas and escaped quotes", () => {
    const result = parse('id,note\n1,"a,b ""quoted"""\n');

    assert.equal(result.rows[0].note, 'a,b "quoted"');
  });

  it("preserves embedded line breaks inside quoted fields", () => {
    const result = parse('id,note\n1,"line one\nline two"\n');

    assert.equal(result.rows.length, 1);
    assert.equal(result.rows[0].note, "line one\nline two");
  });

  it("accepts a byte-order mark and CRLF record endings", () => {
    const result = parse("\uFEFFid,value\r\n1,2\r\n");

    assert.deepEqual(result.headers, ["id", "value"]);
    assert.deepEqual(result.rows, [{ id: "1", value: "2" }]);
  });

  it("accepts CR record endings and a missing final newline", () => {
    const result = parse("id,value\r1,2\r3,4");

    assert.equal(result.rows.length, 2);
    assert.equal(result.rows[1].value, "4");
  });

  it("counts blank lines separately from rows containing empty fields", () => {
    const result = parse("id,value\n\n1,2\n,\n");

    assert.equal(result.blankLines, 1);
    assert.equal(result.rows.length, 2);
    assert.deepEqual(result.rows[1], { id: "", value: "" });
  });
});

describe("CSV structural rejection", () => {
  it("rejects invalid UTF-8", () => {
    const invalidByte = 0xff;

    assert.throws(
      () => parseCsv(Buffer.from([invalidByte])),
      { message: "CSV_NOT_UTF8", pilotCode: "CSV_NOT_UTF8" }
    );
  });

  it("rejects NUL characters", () => {
    expectError("id,value\n1,\0\n", "CSV_CONTAINS_NUL");
  });

  it("rejects empty and header-only files", () => {
    expectError("", "CSV_HAS_NO_DATA_ROWS");
    expectError("id,value\n", "CSV_HAS_NO_DATA_ROWS");
  });

  it("rejects an unsupported separator", () => {
    expectError(
      "id;value\n1;2\n",
      "CSV_SEPARATOR_OR_HEADER_UNEXPECTED"
    );
  });

  it("rejects duplicate headings, including surrounding whitespace", () => {
    expectError("id,id\n1,2\n", "CSV_DUPLICATE_HEADERS");
    expectError("id, id \n1,2\n", "CSV_DUPLICATE_HEADERS");
  });

  it("rejects empty, dotted and dollar-prefixed headings", () => {
    expectError("id, \n1,2\n", "CSV_UNSUPPORTED_HEADER");
    expectError("id,survey.date\n1,2\n", "CSV_UNSUPPORTED_HEADER");
    expectError("id,$value\n1,2\n", "CSV_UNSUPPORTED_HEADER");
  });

  it("rejects rows with extra or missing fields", () => {
    expectError("id,value\n1,2,3\n", "CSV_ROW_WIDTH_MISMATCH");
    expectError("id,value\n1\n", "CSV_ROW_WIDTH_MISMATCH");
  });

  it("rejects unclosed or misplaced quotes", () => {
    expectError('id,value\n1,"abc', "CSV_UNCLOSED_QUOTE");
    expectError('id,value\n1,a"b\n', "CSV_UNEXPECTED_QUOTE");
  });

  it("rejects characters after a closing quote", () => {
    expectError(
      'id,value\n1,"abc"x\n',
      "CSV_CHARACTERS_AFTER_QUOTE"
    );
  });
});

describe("CSV resource limits", () => {
  it("accepts the maximum permitted number of data rows", () => {
    const result = parse("id,value\n" + "1,2\n".repeat(MAX_DATA_ROWS));

    assert.equal(result.rows.length, MAX_DATA_ROWS);
  });

  it("rejects records beyond the maximum data-row count", () => {
    expectError(
      "id,value\n" + "1,2\n".repeat(MAX_DATA_ROWS + 1),
      "CSV_TOO_MANY_ROWS"
    );
  });

  it("rejects an oversized parsed document", () => {
    expectError(
      "id,note\n1," + "x".repeat(MAX_RECORD_BYTES) + "\n",
      "CSV_RECORD_TOO_LARGE"
    );
  });
});