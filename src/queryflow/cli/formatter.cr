require "json"
require "queryflow-engine"

module QueryFlow
  # Interactive multiline SQL REPL (`App`), columnar result renderer
  # (`TableFormatter`), and cloud object-store URI routers for QueryFlow.
  #
  # ```
  # require "queryflow-cli"
  #
  # session = QueryFlow::Session.new
  # session.register_builtin_functions
  # plan = session.sql("SELECT 'queryflow' AS engine, 42 AS answer")
  # batches = session.collect(plan)
  # puts QueryFlow::CLI::TableFormatter.format(plan.schema, batches)
  # batches.each(&.release)
  # ```
  module CLI
    # Supported tabular rendering formats for CLI and REPL output.
    enum OutputFormat
      # Unicode box-drawing table (`┌─┬─┐`).
      Table
      # GitHub-flavored Markdown pipe table.
      Markdown
      # RFC 4180 comma-separated values.
      Csv
      # Tab-separated values with escaped control characters.
      Tsv
      # Newline-delimited JSON objects (NDJSON / JSONL).
      Json
      # Compact single-line JSON array of row objects.
      JsonArray
      # Indented multi-line JSON array of row objects.
      JsonPretty
      # Vertical record-per-block display (`\x` style).
      Expanded

      # Parses a CLI format name or alias (e.g. `"table"`, `"md"`, `"ndjson"`,
      # `"vertical"`) into an `OutputFormat`, or returns `nil` if unrecognized.
      #
      # ```
      # QueryFlow::CLI::OutputFormat.parse?("md")      # => QueryFlow::CLI::OutputFormat::Markdown
      # QueryFlow::CLI::OutputFormat.parse?("ndjson")  # => QueryFlow::CLI::OutputFormat::Json
      # QueryFlow::CLI::OutputFormat.parse?("unknown") # => nil
      # ```
      def self.parse?(name : String) : OutputFormat?
        case name.strip.downcase
        when "table", "box"              then Table
        when "markdown", "md"            then Markdown
        when "csv"                       then Csv
        when "tsv"                       then Tsv
        when "json", "ndjson", "jsonl"   then Json
        when "json-array", "jsonarray"   then JsonArray
        when "json-pretty", "jsonpretty" then JsonPretty
        when "expanded", "vertical"      then Expanded
        else                                  nil
        end
      end

      # Writes the canonical CLI name for this output format to `io`.
      def to_s(io : IO) : Nil
        case self
        when Table      then io << "table"
        when Markdown   then io << "markdown"
        when Csv        then io << "csv"
        when Tsv        then io << "tsv"
        when Json       then io << "json"
        when JsonArray  then io << "json-array"
        when JsonPretty then io << "json-pretty"
        when Expanded   then io << "expanded"
        end
      end
    end

    # Pure-Crystal columnar result formatter for `Arrow::Schema` + `Array(Arrow::RecordBatch)`
    # and live `MaterializedView` snapshots, supporting all Arrow primitive,
    # temporal, decimal, binary, interval, null, and nested types.
    #
    # ```
    # output = QueryFlow::CLI::TableFormatter.format(
    #   plan.schema,
    #   batches,
    #   format: QueryFlow::CLI::OutputFormat::Markdown,
    # )
    # puts output
    # ```
    module TableFormatter
      extend self

      # Default display string rendered for SQL `NULL` values in tabular formats.
      NULL_DISPLAY = "NULL"

      # ANSI escape sequence resetting terminal styling.
      ANSI_RESET = "\e[0m"
      # ANSI escape sequence enabling bold text.
      ANSI_BOLD = "\e[1m"
      # ANSI escape sequence enabling dim text (used for `NULL` and borders).
      ANSI_DIM = "\e[2m"
      # ANSI escape sequence enabling cyan foreground text (used for headers).
      ANSI_CYAN = "\e[36m"
      # ANSI escape sequence enabling yellow foreground text.
      ANSI_YELLOW = "\e[33m"

      # Formats `batches` according to `format` and returns the rendered string.
      def format(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        format : OutputFormat = OutputFormat::Table,
        color : Bool = false,
        max_rows : Int64 = 0_i64,
        truncated : Bool = false,
      ) : String
        String.build do |io|
          write(schema, batches, io, format, color: color, max_rows: max_rows, truncated: truncated)
        end
      end

      # Writes formatted `batches` to `io` and returns the total logical row count written.
      def write(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        io : IO,
        format : OutputFormat = OutputFormat::Table,
        color : Bool = false,
        max_rows : Int64 = 0_i64,
        truncated : Bool = false,
      ) : Int64
        case format
        when .csv?
          write_csv_batches(schema, batches, io, max_rows)
        when .tsv?
          write_tsv_batches(schema, batches, io, max_rows)
        when .json?
          write_json_batches(schema, batches, io, max_rows)
        when .json_array?
          write_json_array_batches(schema, batches, io, max_rows, pretty: false)
        when .json_pretty?
          write_json_array_batches(schema, batches, io, max_rows, pretty: true)
        when .expanded?
          rows, was_truncated = extract_display_rows(schema, batches, max_rows)
          write_expanded_records(schema.column_names, rows, io, color: color, truncated: truncated || was_truncated)
          rows.size.to_i64
        when .markdown?, .table?
          rows, was_truncated = extract_display_rows(schema, batches, max_rows)
          right_aligned = schema.fields.map(&.data_type.numeric?)
          headers = schema.column_names
          if format.table?
            write_box_table(headers, rows, right_aligned, io, color: color, truncated: truncated || was_truncated)
          else
            write_markdown_table(headers, rows, right_aligned, io)
          end
          rows.size.to_i64
        else
          0_i64
        end
      end

      # Formats pre-materialized string rows (e.g. `\dt` or `\d <table>` metadata).
      def write_rows(
        headers : Array(String),
        rows : Array(Array(String)),
        io : IO,
        format : OutputFormat = OutputFormat::Table,
        right_aligned : Array(Bool)? = nil,
        color : Bool = false,
      ) : Int64
        align = right_aligned || Array(Bool).new(headers.size, false)
        case format
        when .table?
          write_box_table(headers, rows, align, io, color: color)
        when .markdown?
          write_markdown_table(headers, rows, align, io)
        when .csv?
          write_csv_row(headers, io)
          rows.each { |r| write_csv_row(r, io) }
        when .tsv?
          write_tsv_row(headers, io)
          rows.each { |r| write_tsv_row(r, io) }
        when .json?
          rows.each do |row|
            JSON.build(io) do |json|
              json.object do
                headers.each_with_index do |h, idx|
                  json.field(h, row[idx]? || "")
                end
              end
            end
            io << '\n'
          end
        when .json_array?, .json_pretty?
          indent = format.json_pretty? ? 2 : nil
          JSON.build(io, indent: indent) do |json|
            json.array do
              rows.each do |row|
                json.object do
                  headers.each_with_index do |h, idx|
                    json.field(h, row[idx]? || "")
                  end
                end
              end
            end
          end
          io << '\n'
        when .expanded?
          write_expanded_records(headers, rows, io, color: color)
        end
        rows.size.to_i64
      end

      # Renders a live `EMIT CHANGES` `MaterializedView` snapshot to `io`,
      # optionally clearing the terminal screen for live TUI updates.
      def render_materialized_view(
        view : MaterializedView,
        io : IO,
        clear_screen : Bool = false,
        format : OutputFormat = OutputFormat::Table,
        color : Bool = false,
      ) : Nil
        io << "\e[2J\e[H" if clear_screen

        schema = view.schema
        active_rows = view.rows
        headers = schema.column_names
        right_aligned = schema.fields.map(&.data_type.numeric?)

        case format
        when .json?
          active_rows.each do |row_hash|
            JSON.build(io) do |json|
              json.object do
                schema.fields.each do |field|
                  write_json_scalar(json, field.name, row_hash[field.name]?, field.data_type)
                end
              end
            end
            io << '\n'
          end
        when .json_array?, .json_pretty?
          indent = format.json_pretty? ? 2 : nil
          JSON.build(io, indent: indent) do |json|
            json.array do
              active_rows.each do |row_hash|
                json.object do
                  schema.fields.each do |field|
                    write_json_scalar(json, field.name, row_hash[field.name]?, field.data_type)
                  end
                end
              end
            end
          end
          io << '\n'
        when .csv?
          write_csv_row(headers, io)
          active_rows.each do |row_hash|
            vals = schema.fields.map do |field|
              raw = row_hash[field.name]?
              raw.nil? ? "" : format_scalar_value(raw, field.data_type)
            end
            write_csv_row(vals, io)
          end
        when .tsv?
          write_tsv_row(headers, io)
          active_rows.each do |row_hash|
            vals = schema.fields.map do |field|
              raw = row_hash[field.name]?
              raw.nil? ? "" : format_scalar_value(raw, field.data_type)
            end
            write_tsv_row(vals, io)
          end
        when .expanded?
          str_rows = active_rows.map do |row_hash|
            schema.fields.map do |field|
              raw = row_hash[field.name]?
              raw.nil? ? NULL_DISPLAY : format_scalar_value(raw, field.data_type)
            end
          end
          write_expanded_records(headers, str_rows, io, color: color)
        when .markdown?, .table?
          str_rows = active_rows.map do |row_hash|
            schema.fields.map do |field|
              raw = row_hash[field.name]?
              raw.nil? ? NULL_DISPLAY : format_scalar_value(raw, field.data_type)
            end
          end
          if format.table?
            write_box_table(headers, str_rows, right_aligned, io, color: color)
          else
            write_markdown_table(headers, str_rows, right_aligned, io)
          end
        end
      end

      # ------------------------------------------------------------------
      # Box-Drawing Table Rendering
      # ------------------------------------------------------------------

      # Renders `headers` and `rows` as a Unicode box-drawing table to `io`.
      private def write_box_table(
        headers : Array(String),
        rows : Array(Array(String)),
        right_aligned : Array(Bool),
        io : IO,
        color : Bool = false,
        truncated : Bool = false,
      ) : Nil
        if headers.empty?
          io << "(0 columns, " << rows.size << (rows.size == 1 ? " row" : " rows")
          io << ", truncated" if truncated
          io << ")\n"
          return
        end

        widths = compute_widths(headers, rows)

        # Top border
        write_horizontal_rule(io, widths, '┌', '┬', '┐', color)

        # Header row
        write_border_char(io, '│', color)
        headers.each_with_index do |h, idx|
          io << ' '
          if color
            io << ANSI_BOLD << ANSI_CYAN
            write_padded(io, h, widths[idx], right_align: false)
            io << ANSI_RESET
          else
            write_padded(io, h, widths[idx], right_align: false)
          end
          io << ' '
          write_border_char(io, '│', color)
        end
        io << '\n'

        # Header separator
        write_horizontal_rule(io, widths, '├', '┼', '┤', color)

        # Data rows
        rows.each do |row|
          write_border_char(io, '│', color)
          widths.each_with_index do |w, idx|
            val = row[idx]? || NULL_DISPLAY
            io << ' '
            if color && val == NULL_DISPLAY
              io << ANSI_DIM << ANSI_YELLOW
              write_padded(io, val, w, right_align: right_aligned[idx]? || false)
              io << ANSI_RESET
            else
              write_padded(io, val, w, right_align: right_aligned[idx]? || false)
            end
            io << ' '
            write_border_char(io, '│', color)
          end
          io << '\n'
        end

        # Bottom border
        write_horizontal_rule(io, widths, '└', '┴', '┘', color)
        io << '(' << rows.size << (rows.size == 1 ? " row" : " rows")
        io << ", truncated" if truncated
        io << ")\n"
      end

      # Writes a single box-drawing border character, optionally dimmed with ANSI styling.
      private def write_border_char(io : IO, ch : Char, color : Bool) : Nil
        if color
          io << ANSI_DIM << ch << ANSI_RESET
        else
          io << ch
        end
      end

      # Writes a horizontal box-drawing divider line spanning all column `widths`.
      private def write_horizontal_rule(
        io : IO,
        widths : Array(Int32),
        left : Char,
        mid : Char,
        right : Char,
        color : Bool = false,
      ) : Nil
        io << ANSI_DIM if color
        io << left
        widths.each_with_index do |w, idx|
          io << mid if idx > 0
          (w + 2).times { io << '─' }
        end
        io << right
        io << ANSI_RESET if color
        io << '\n'
      end

      # Writes `text` padded with spaces to `width`, either left- or right-aligned.
      private def write_padded(io : IO, text : String, width : Int32, right_align : Bool) : Nil
        pad = width - text.size
        if pad <= 0
          io << text
        elsif right_align
          pad.times { io << ' ' }
          io << text
        else
          io << text
          pad.times { io << ' ' }
        end
      end

      # ------------------------------------------------------------------
      # Expanded (\x) Vertical Record Rendering
      # ------------------------------------------------------------------

      # Renders rows vertically as `─[ RECORD N ]─` key/value blocks (`\x` mode).
      private def write_expanded_records(
        headers : Array(String),
        rows : Array(Array(String)),
        io : IO,
        color : Bool = false,
        truncated : Bool = false,
      ) : Nil
        if rows.empty?
          io << "(0 rows"
          io << ", truncated" if truncated
          io << ")\n"
          return
        end

        key_width = headers.empty? ? 0 : headers.max_of(&.size)
        rows.each_with_index do |row, r_idx|
          banner = "─[ RECORD #{r_idx + 1} ]"
          io << ANSI_DIM if color
          io << banner
          pad_len = Math.max(4, key_width + 12 - banner.size)
          pad_len.times { io << '─' }
          io << ANSI_RESET if color
          io << '\n'

          headers.each_with_index do |h, c_idx|
            val = row[c_idx]? || NULL_DISPLAY
            if color
              io << ANSI_BOLD << ANSI_CYAN
              write_padded(io, h, key_width, right_align: false)
              io << ANSI_RESET << ' ' << ANSI_DIM << '│' << ANSI_RESET << ' '
              if val == NULL_DISPLAY
                io << ANSI_DIM << ANSI_YELLOW << val << ANSI_RESET
              else
                io << val
              end
            else
              write_padded(io, h, key_width, right_align: false)
              io << " │ " << val
            end
            io << '\n'
          end
        end

        io << '(' << rows.size << (rows.size == 1 ? " row" : " rows")
        io << ", truncated" if truncated
        io << ")\n"
      end

      # ------------------------------------------------------------------
      # Markdown Pipe Table Rendering
      # ------------------------------------------------------------------

      # Renders `headers` and `rows` as a GitHub-flavored Markdown pipe table.
      private def write_markdown_table(
        headers : Array(String),
        rows : Array(Array(String)),
        right_aligned : Array(Bool),
        io : IO,
      ) : Nil
        return if headers.empty?

        escaped_headers = headers.map { |h| escape_markdown(h) }
        escaped_rows = rows.map { |r| r.map { |cell| escape_markdown(cell) } }
        widths = compute_widths(escaped_headers, escaped_rows)
        widths.map! { |w| Math.max(w, 3) }

        # Header
        io << '|'
        escaped_headers.each_with_index do |h, idx|
          io << ' '
          write_padded(io, h, widths[idx], right_align: false)
          io << " |"
        end
        io << '\n'

        # Alignment rule
        io << '|'
        widths.each_with_index do |w, idx|
          io << ' '
          if right_aligned[idx]?
            (w - 1).times { io << '-' }
            io << ':'
          else
            w.times { io << '-' }
          end
          io << " |"
        end
        io << '\n'

        # Rows
        escaped_rows.each do |row|
          io << '|'
          widths.each_with_index do |w, idx|
            val = row[idx]? || NULL_DISPLAY
            io << ' '
            write_padded(io, val, w, right_align: right_aligned[idx]? || false)
            io << " |"
          end
          io << '\n'
        end
      end

      # Escapes pipe characters and collapses newlines for Markdown table cells.
      private def escape_markdown(text : String) : String
        text.gsub('|', "\\|").gsub('\n', ' ').gsub('\r', "")
      end

      # ------------------------------------------------------------------
      # RFC 4180 CSV & TSV Rendering
      # ------------------------------------------------------------------

      # Streams `batches` directly to `io` in RFC 4180 CSV format and returns the row count written.
      private def write_csv_batches(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        io : IO,
        max_rows : Int64 = 0_i64,
      ) : Int64
        write_csv_row(schema.column_names, io)
        count = 0_i64
        row_buf = Array(String).new(schema.size, "")

        each_batch_row(batches) do |batch, r|
          break if max_rows > 0 && count >= max_rows
          schema.fields.each_with_index do |field, c|
            col = batch[c]
            row_buf[c] = col.null?(r) ? "" : format_cell(col, r, field.data_type)
          end
          write_csv_row(row_buf, io)
          count += 1
        end
        count
      end

      # Streams `batches` directly to `io` in TSV format and returns the row count written.
      private def write_tsv_batches(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        io : IO,
        max_rows : Int64 = 0_i64,
      ) : Int64
        write_tsv_row(schema.column_names, io)
        count = 0_i64
        row_buf = Array(String).new(schema.size, "")

        each_batch_row(batches) do |batch, r|
          break if max_rows > 0 && count >= max_rows
          schema.fields.each_with_index do |field, c|
            col = batch[c]
            row_buf[c] = col.null?(r) ? "" : format_cell(col, r, field.data_type)
          end
          write_tsv_row(row_buf, io)
          count += 1
        end
        count
      end

      # Writes a single RFC 4180 CSV row to `io`, quoting cells containing delimiters or quotes.
      private def write_csv_row(cells : Array(String), io : IO) : Nil
        cells.each_with_index do |cell, idx|
          io << ',' if idx > 0
          if needs_csv_quoting?(cell)
            io << '"'
            cell.each_char do |ch|
              if ch == '"'
                io << "\"\""
              else
                io << ch
              end
            end
            io << '"'
          else
            io << cell
          end
        end
        io << '\n'
      end

      # Writes a single TSV row to `io`, escaping embedded tabs and newlines.
      private def write_tsv_row(cells : Array(String), io : IO) : Nil
        cells.each_with_index do |cell, idx|
          io << '\t' if idx > 0
          cell.each_char do |ch|
            case ch
            when '\t' then io << "\\t"
            when '\n' then io << "\\n"
            when '\r' then io << "\\r"
            else           io << ch
            end
          end
        end
        io << '\n'
      end

      # Returns `true` if `value` contains characters requiring RFC 4180 CSV double-quoting.
      private def needs_csv_quoting?(value : String) : Bool
        value.each_char do |ch|
          return true if ch == ',' || ch == '"' || ch == '\n' || ch == '\r'
        end
        false
      end

      # ------------------------------------------------------------------
      # NDJSON, JSON Array, & Pretty JSON Rendering
      # ------------------------------------------------------------------

      # Streams `batches` to `io` as newline-delimited JSON (NDJSON) objects and returns the row count written.
      private def write_json_batches(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        io : IO,
        max_rows : Int64 = 0_i64,
      ) : Int64
        count = 0_i64
        each_batch_row(batches) do |batch, r|
          break if max_rows > 0 && count >= max_rows
          JSON.build(io) do |json|
            json.object do
              schema.fields.each_with_index do |field, c|
                write_json_cell(json, field.name, batch[c], r, field.data_type)
              end
            end
          end
          io << '\n'
          count += 1
        end
        count
      end

      # Streams `batches` to `io` as a compact or indented JSON array and returns the row count written.
      private def write_json_array_batches(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        io : IO,
        max_rows : Int64 = 0_i64,
        pretty : Bool = false,
      ) : Int64
        count = 0_i64
        indent = pretty ? 2 : nil
        JSON.build(io, indent: indent) do |json|
          json.array do
            each_batch_row(batches) do |batch, r|
              break if max_rows > 0 && count >= max_rows
              json.object do
                schema.fields.each_with_index do |field, c|
                  write_json_cell(json, field.name, batch[c], r, field.data_type)
                end
              end
              count += 1
            end
          end
        end
        io << '\n'
        count
      end

      # Emits a named JSON object field for the value at row `r` in column `col`.
      private def write_json_cell(
        json : JSON::Builder,
        name : String,
        col : Arrow::ColumnArray,
        r : Int32,
        data_type : Arrow::DataType,
      ) : Nil
        json.field(name) do
          write_json_value(json, col, r, data_type)
        end
      end

      # Encodes the Arrow cell at row `r` in `col` into `json` according to `data_type`.
      private def write_json_value(
        json : JSON::Builder,
        col : Arrow::ColumnArray,
        r : Int32,
        data_type : Arrow::DataType,
      ) : Nil
        if col.is_a?(Arrow::ConstantArray)
          write_json_value(json, col.value, 0, data_type)
          return
        end

        if col.is_a?(Arrow::NullColumnArray) || col.null?(r)
          json.null
          return
        end

        case col
        when Arrow::BooleanArray then json.bool(col.raw_value(r))
        when Arrow::Int8Array    then json.number(col.raw_value(r))
        when Arrow::Int16Array   then json.number(col.raw_value(r))
        when Arrow::Int32Array
          if data_type.kind.date32?
            json.string(format_date32(col.raw_value(r)))
          else
            json.number(col.raw_value(r))
          end
        when Arrow::Int64Array
          if data_type.kind.timestamp?
            json.string(format_timestamp(col.raw_value(r), data_type.time_unit))
          elsif data_type.kind.duration?
            json.string(format_duration(col.raw_value(r), data_type.time_unit))
          else
            json.number(col.raw_value(r))
          end
        when Arrow::UInt8Array  then json.number(col.raw_value(r))
        when Arrow::UInt16Array then json.number(col.raw_value(r))
        when Arrow::UInt32Array then json.number(col.raw_value(r))
        when Arrow::UInt64Array then json.number(col.raw_value(r))
        when Arrow::Float32Array
          v = col.raw_value(r)
          (v.nan? || v.infinite?) ? json.null : json.number(v)
        when Arrow::Float64Array
          v = col.raw_value(r)
          (v.nan? || v.infinite?) ? json.null : json.number(v)
        when Arrow::Decimal128Array
          json.raw(col.format_value(r))
        when Arrow::Utf8ViewArray
          json.string(String.new(col.raw_bytes(r)))
        when Arrow::BinaryViewArray
          json.string("0x#{col.raw_bytes(r).hexstring}")
        when Arrow::IntervalArray
          json.string(format_interval(col, r))
        when Arrow::ListArray
          s, e = col.value_range(r)
          elem_dt = col.values.data_type
          json.array do
            (s...e).each do |idx|
              write_json_value(json, col.values, idx, elem_dt)
            end
          end
        when Arrow::StructArray
          json.object do
            col.field_names.each_with_index do |fname, fi|
              child = col.children[fi]
              json.field(fname) do
                write_json_value(json, child, r, child.data_type)
              end
            end
          end
        when Arrow::MapArray
          s, e = col.entry_range(r)
          keys_col = col.keys
          vals_col = col.values
          key_dt = keys_col.data_type
          val_dt = vals_col.data_type
          json.object do
            (s...e).each do |idx|
              key_str = keys_col.null?(idx) ? NULL_DISPLAY : format_cell(keys_col, idx, key_dt)
              json.field(key_str) do
                write_json_value(json, vals_col, idx, val_dt)
              end
            end
          end
        when Arrow::DictionaryArray
          k = col.keys.raw_value(r)
          write_json_value(json, col.values, k, col.values.data_type)
        else
          json.string(format_cell(col, r, data_type))
        end
      end

      # Encodes a `ScalarValue::RawValue` field into `json` using `data_type` for temporal and decimal formatting.
      private def write_json_scalar(
        json : JSON::Builder,
        name : String,
        val : ScalarValue::RawValue,
        data_type : Arrow::DataType,
      ) : Nil
        case val
        when Nil   then json.field(name) { json.null }
        when Bool  then json.field(name, val)
        when Int8  then json.field(name, val)
        when Int16 then json.field(name, val)
        when Int32
          if data_type.kind.date32?
            json.field(name, format_date32(val))
          else
            json.field(name, val)
          end
        when Int64
          if data_type.kind.timestamp?
            json.field(name, format_timestamp(val, data_type.time_unit))
          elsif data_type.kind.duration?
            json.field(name, format_duration(val, data_type.time_unit))
          else
            json.field(name, val)
          end
        when Int128
          if data_type.decimal128?
            json.field(name) { json.raw(Arrow::Decimal128Array.format_i128(val, data_type.decimal_scale)) }
          else
            json.field(name, val.to_s)
          end
        when UInt8  then json.field(name, val)
        when UInt16 then json.field(name, val)
        when UInt32 then json.field(name, val)
        when UInt64 then json.field(name, val)
        when Float32
          (val.nan? || val.infinite?) ? json.field(name) { json.null } : json.field(name, val)
        when Float64
          (val.nan? || val.infinite?) ? json.field(name) { json.null } : json.field(name, val)
        when String then json.field(name, val)
        when Bytes  then json.field(name, "0x#{val.hexstring}")
        when Arrow::IntervalMonthDayNano
          json.field(name, val.to_s)
        end
      end

      # ------------------------------------------------------------------
      # Cell Extraction & Formatting Helpers
      # ------------------------------------------------------------------

      # Materializes formatted display strings from `batches` up to `max_rows`, returning `{rows, truncated}`.
      private def extract_display_rows(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        max_rows : Int64 = 0_i64,
      ) : {Array(Array(String)), Bool}
        rows = [] of Array(String)
        truncated = false
        each_batch_row(batches) do |batch, r|
          if max_rows > 0 && rows.size.to_i64 >= max_rows
            truncated = true
            break
          end
          row = Array(String).new(schema.size) do |c|
            col = batch[c]
            col.null?(r) ? NULL_DISPLAY : format_cell(col, r, schema.fields[c].data_type)
          end
          rows << row
        end
        {rows, truncated}
      end

      # Yields each active `{batch, physical_row_index}` across `batches`, respecting selection vectors.
      private def each_batch_row(batches : Array(Arrow::RecordBatch), &) : Nil
        batches.each do |batch|
          next if batch.empty?
          if sel = batch.selection
            sel_ptr = sel.indices_ptr
            sel.length.times do |k|
              yield batch, sel_ptr[k].to_i32
            end
          else
            batch.physical_row_count.times do |r|
              yield batch, r
            end
          end
        end
      end

      # Computes the maximum display width for each column across `headers` and `rows`.
      private def compute_widths(headers : Array(String), rows : Array(Array(String))) : Array(Int32)
        widths = headers.map(&.size)
        rows.each do |row|
          row.each_with_index do |cell, idx|
            if idx < widths.size && cell.size > widths[idx]
              widths[idx] = cell.size
            end
          end
        end
        widths
      end

      # Formats a single cell at row `r` in `col` into a human-readable string.
      private def format_cell(
        col : Arrow::ColumnArray,
        r : Int32,
        data_type : Arrow::DataType,
      ) : String
        if col.is_a?(Arrow::ConstantArray)
          return col.value.null?(0) ? NULL_DISPLAY : format_cell(col.value, 0, data_type)
        end

        return NULL_DISPLAY if col.is_a?(Arrow::NullColumnArray) || col.null?(r)

        case col
        when Arrow::BooleanArray then col.raw_value(r) ? "true" : "false"
        when Arrow::Int8Array    then col.raw_value(r).to_s
        when Arrow::Int16Array   then col.raw_value(r).to_s
        when Arrow::Int32Array
          v = col.raw_value(r)
          data_type.kind.date32? ? format_date32(v) : v.to_s
        when Arrow::Int64Array
          v = col.raw_value(r)
          if data_type.kind.timestamp?
            format_timestamp(v, data_type.time_unit)
          elsif data_type.kind.duration?
            format_duration(v, data_type.time_unit)
          else
            v.to_s
          end
        when Arrow::UInt8Array      then col.raw_value(r).to_s
        when Arrow::UInt16Array     then col.raw_value(r).to_s
        when Arrow::UInt32Array     then col.raw_value(r).to_s
        when Arrow::UInt64Array     then col.raw_value(r).to_s
        when Arrow::Float32Array    then col.raw_value(r).to_s
        when Arrow::Float64Array    then col.raw_value(r).to_s
        when Arrow::Decimal128Array then col.format_value(r)
        when Arrow::Utf8ViewArray
          String.new(col.raw_bytes(r))
        when Arrow::BinaryViewArray
          "0x#{col.raw_bytes(r).hexstring}"
        when Arrow::IntervalArray
          format_interval(col, r)
        when Arrow::ListArray
          s, e = col.value_range(r)
          elem_dt = col.values.data_type
          String.build do |io|
            io << '['
            (s...e).each do |idx|
              io << ", " if idx > s
              io << (col.values.null?(idx) ? NULL_DISPLAY : format_cell(col.values, idx, elem_dt))
            end
            io << ']'
          end
        when Arrow::StructArray
          String.build do |io|
            io << '{'
            col.field_names.each_with_index do |fname, fi|
              io << ", " if fi > 0
              child = col.children[fi]
              val_s = child.null?(r) ? NULL_DISPLAY : format_cell(child, r, child.data_type)
              io << fname << ": " << val_s
            end
            io << '}'
          end
        when Arrow::MapArray
          s, e = col.entry_range(r)
          keys_col = col.keys
          vals_col = col.values
          key_dt = keys_col.data_type
          val_dt = vals_col.data_type
          String.build do |io|
            io << '{'
            (s...e).each do |idx|
              io << ", " if idx > s
              ks = keys_col.null?(idx) ? NULL_DISPLAY : format_cell(keys_col, idx, key_dt)
              vs = vals_col.null?(idx) ? NULL_DISPLAY : format_cell(vals_col, idx, val_dt)
              io << ks << ": " << vs
            end
            io << '}'
          end
        when Arrow::DictionaryArray
          k = col.keys.raw_value(r)
          col.values.null?(k) ? NULL_DISPLAY : format_cell(col.values, k, col.values.data_type)
        else
          "<#{col.data_type}>"
        end
      end

      # Formats an Arrow interval cell at row `r` according to its interval unit.
      private def format_interval(col : Arrow::IntervalArray, r : Int32) : String
        case col.unit
        when .year_month?
          "#{col.raw_year_month(r)}m"
        when .day_time?
          col.raw_day_time(r).to_s
        when .month_day_nano?
          col.raw_month_day_nano(r).to_s
        else
          col[r].to_s
        end
      end

      # Formats a `ScalarValue::RawValue` into a display string using `data_type` metadata.
      private def format_scalar_value(val : ScalarValue::RawValue, data_type : Arrow::DataType) : String
        case val
        when Nil   then NULL_DISPLAY
        when Bool  then val ? "true" : "false"
        when Int32 then data_type.kind.date32? ? format_date32(val) : val.to_s
        when Int64
          if data_type.kind.timestamp?
            format_timestamp(val, data_type.time_unit)
          elsif data_type.kind.duration?
            format_duration(val, data_type.time_unit)
          else
            val.to_s
          end
        when Int128
          data_type.decimal128? ? Arrow::Decimal128Array.format_i128(val, data_type.decimal_scale) : val.to_s
        when Bytes
          "0x#{val.hexstring}"
        when Arrow::IntervalMonthDayNano
          val.to_s
        else
          val.to_s
        end
      end

      # Formats an Arrow `Date32` day offset from the Unix epoch as `YYYY-MM-DD`.
      private def format_date32(days : Int32) : String
        Time.unix(days.to_i64 * 86_400_i64).to_utc.to_s("%Y-%m-%d")
      rescue
        days.to_s
      end

      # Formats an Arrow timestamp integer with `unit` as an RFC 3339 UTC string.
      private def format_timestamp(value : Int64, unit : Arrow::TimeUnit?) : String
        u = unit || Arrow::TimeUnit::Nanosecond
        t = case u
            when .second?      then Time.unix(value).to_utc
            when .millisecond? then Time.unix_ms(value).to_utc
            when .microsecond? then Time.unix_ns(value * 1_000_i64).to_utc
            else                    Time.unix_ns(value).to_utc
            end
        t.to_rfc3339
      rescue
        value.to_s
      end

      # Formats an Arrow duration integer with its unit suffix (`s`, `ms`, `us`, or `ns`).
      private def format_duration(value : Int64, unit : Arrow::TimeUnit?) : String
        u = unit || Arrow::TimeUnit::Nanosecond
        suffix = case u
                 when .second?      then "s"
                 when .millisecond? then "ms"
                 when .microsecond? then "us"
                 else                    "ns"
                 end
        "#{value}#{suffix}"
      end
    end
  end
end
