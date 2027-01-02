require "reply"
require "./formatter"
require "./object_stores"
require "queryflow-engine"
require "arrow-parquet"
require "arrow-delta"
require "queryflow-functions"
require "queryflow-connectors"
require "arrow-vortex"
require "object-store-s3"
require "object-store-gcs"
require "object-store-azure"

module QueryFlow
  module CLI
    # Interactive multiline SQL & meta-command reader backed by `I3oris/reply`.
    #
    # - Displays `queryflow> ` on the primary prompt and `       -> ` on continuation lines.
    # - Continues multiline input until a SQL statement terminates with `;`
    #   (while executing `\` meta-commands, `exit`, and `quit` immediately).
    # - Provides tab-completion for SQL keywords, meta-commands, registered tables, and functions.
    class SqlReplyReader < Reply::Reader
      # Built-in SQL keywords and REPL meta-commands offered by tab completion.
      SQL_KEYWORDS = [
        "SELECT", "FROM", "WHERE", "GROUP BY", "HAVING", "ORDER BY", "LIMIT",
        "OFFSET", "JOIN", "INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN",
        "CROSS JOIN", "ON", "AS", "AND", "OR", "NOT", "IN", "BETWEEN", "LIKE",
        "ILIKE", "IS", "NULL", "TRUE", "FALSE", "CASE", "WHEN", "THEN", "ELSE",
        "END", "CAST", "DISTINCT", "WITH", "EXPLAIN", "EMIT CHANGES", "UNION",
        "INTERSECT", "EXCEPT", "SUM", "COUNT", "AVG", "MIN", "MAX", "OVER",
        "PARTITION BY", "ROW_NUMBER", "RANK", "DENSE_RANK",
        "\\help", "\\dt", "\\d", "\\df", "\\l", "\\timing", "\\format", "\\load",
        "\\set", "\\o", "\\i", "\\x", "\\maxrows", "\\!", "\\s", "\\q",
      ]

      @session : Session?

      # Creates a multiline SQL reader optionally bound to `session` for table and UDF tab completion.
      def initialize(@session : Session? = nil)
        super()
      end

      # Writes the primary `queryflow> ` prompt or the `       -> ` continuation prompt to `io`.
      def prompt(io : IO, line_number : Int32, color : Bool)
        if line_number == @line_number
          io << "queryflow> "
        else
          io << "       -> "
        end
      end

      # Returns `true` when `expression` is an incomplete SQL statement awaiting a terminating `;`.
      def continue?(expression : String) : Bool
        trimmed = expression.strip
        return false if trimmed.empty?
        return false if trimmed.starts_with?('\\')
        lower = trimmed.downcase
        return false if lower == "exit" || lower == "quit"
        !SqlLexer.ends_with_statement_semicolon?(trimmed)
      end

      # Returns `true` for non-blank expressions so they are appended to REPL history.
      def save_in_history?(expression : String) : Bool
        !expression.blank?
      end

      # Returns tab-completion candidates matching `current_word` from SQL keywords, meta-commands, tables, and UDFs.
      def auto_complete(current_word : String, expression_before : String)
        return "", [] of String if current_word.empty?

        upper = current_word.upcase
        lower = current_word.downcase
        candidates = [] of String

        SQL_KEYWORDS.each do |kw|
          if kw.starts_with?('\\')
            candidates << kw if kw.starts_with?(lower)
          elsif kw.starts_with?(upper)
            candidates << kw
          end
        end

        if sess = @session
          sess.default_catalog.schema_names.each do |sch_name|
            if sch = sess.default_catalog.schema?(sch_name)
              sch.table_names.each do |tname|
                candidates << tname if tname.downcase.starts_with?(lower)
              end
            end
          end
          sess.registered_udf_names.each do |fname|
            candidates << fname if fname.downcase.starts_with?(lower)
          end
        end

        candidates.uniq!.sort!
        {"SQL", candidates}
      end
    end

    # Comment-, quote-, and dollar-quote-aware SQL & script lexer/splitter.
    #
    # Handles:
    # - `-- ... \n` single-line comments
    # - `/* ... */` (including nested) block comments
    # - `'...'` single-quoted strings with `''` escaping
    # - `"..."` double-quoted identifiers with `""` escaping
    # - `$tag$...$tag$` PostgreSQL-style dollar-quoted strings (including `$$...$$`)
    # - Interleaved `\` meta-commands and SQL statements in exact source order!
    module SqlLexer
      extend self

      # Splits SQL text into individual statements, ignoring semicolons inside
      # `--` line comments, `/* ... */` block comments, single/double quotes, and
      # `$tag$...$tag$` dollar-quoted strings. Drops comment-only/blank fragments.
      def split_sql_statements(input : String) : Array(String)
        stmts = [] of String
        buf = String::Builder.new
        has_code = false
        i = 0
        len = input.bytesize

        while i < len
          ch = input.byte_at(i).chr

          # Single-line comment `-- ...`
          if ch == '-' && i + 1 < len && input.byte_at(i + 1) == '-'.ord
            start = i
            i += 2
            while i < len && input.byte_at(i) != '\n'.ord
              i += 1
            end
            # Preserve comment text if already inside a statement (keeps offsets/context),
            # but do NOT mark `has_code = true`.
            buf << input.byte_slice(start, i - start) if has_code
            if i < len && input.byte_at(i) == '\n'.ord
              buf << '\n' if has_code
              i += 1
            end
            next
          end

          # Block comment `/* ... */` (supports nesting)
          if ch == '/' && i + 1 < len && input.byte_at(i + 1) == '*'.ord
            start = i
            i += 2
            depth = 1
            while i < len && depth > 0
              if input.byte_at(i) == '/'.ord && i + 1 < len && input.byte_at(i + 1) == '*'.ord
                depth += 1
                i += 2
              elsif input.byte_at(i) == '*'.ord && i + 1 < len && input.byte_at(i + 1) == '/'.ord
                depth -= 1
                i += 2
              else
                i += 1
              end
            end
            buf << input.byte_slice(start, i - start) if has_code
            next
          end

          # Single-quoted string `'...'`
          if ch == '\''
            has_code = true
            start = i
            i += 1
            while i < len
              if input.byte_at(i) == '\''.ord
                if i + 1 < len && input.byte_at(i + 1) == '\''.ord
                  i += 2
                else
                  i += 1
                  break
                end
              else
                i += 1
              end
            end
            buf << input.byte_slice(start, i - start)
            next
          end

          # Double-quoted identifier `"..."`
          if ch == '"'
            has_code = true
            start = i
            i += 1
            while i < len
              if input.byte_at(i) == '"'.ord
                if i + 1 < len && input.byte_at(i + 1) == '"'.ord
                  i += 2
                else
                  i += 1
                  break
                end
              else
                i += 1
              end
            end
            buf << input.byte_slice(start, i - start)
            next
          end

          # Dollar-quoted string `$tag$...$tag$`
          if ch == '$' && (tag = match_dollar_tag(input, i))
            has_code = true
            start = i
            i += tag.bytesize
            if close_pos = input.byte_index(tag, i)
              i = close_pos + tag.bytesize
            else
              i = len
            end
            buf << input.byte_slice(start, i - start)
            next
          end

          # Statement delimiter `;`
          if ch == ';'
            if has_code
              stmt = buf.to_s.strip
              stmts << stmt unless stmt.empty?
            end
            buf = String::Builder.new
            has_code = false
            i += 1
            next
          end

          if !ch.ascii_whitespace?
            has_code = true
          end
          buf << ch if has_code
          i += 1
        end

        if has_code
          tail = buf.to_s.strip
          stmts << tail unless tail.empty?
        end
        stmts
      end

      # Parses a script containing interleaved `\` meta-commands and SQL statements
      # in exact source order, returning `{kind, text}` tuples where `kind` is
      # `:meta` or `:sql`.
      #
      # Supports BOTH newline-delimited meta-commands:
      #   \format csv
      #   SELECT 1;
      # AND inline semicolon-delimited scripts:
      #   SELECT 1; \format csv; SELECT 2;
      def parse_script_items(input : String) : Array({Symbol, String})
        items = [] of {Symbol, String}
        buf = String::Builder.new
        has_code = false
        i = 0
        len = input.bytesize

        while i < len
          ch = input.byte_at(i).chr

          # Single-line comment `-- ...`
          if ch == '-' && i + 1 < len && input.byte_at(i + 1) == '-'.ord
            start = i
            i += 2
            while i < len && input.byte_at(i) != '\n'.ord
              i += 1
            end
            buf << input.byte_slice(start, i - start) if has_code
            if i < len && input.byte_at(i) == '\n'.ord
              buf << '\n' if has_code
              i += 1
            end
            next
          end

          # Block comment `/* ... */`
          if ch == '/' && i + 1 < len && input.byte_at(i + 1) == '*'.ord
            start = i
            i += 2
            depth = 1
            while i < len && depth > 0
              if input.byte_at(i) == '/'.ord && i + 1 < len && input.byte_at(i + 1) == '*'.ord
                depth += 1
                i += 2
              elsif input.byte_at(i) == '*'.ord && i + 1 < len && input.byte_at(i + 1) == '/'.ord
                depth -= 1
                i += 2
              else
                i += 1
              end
            end
            buf << input.byte_slice(start, i - start) if has_code
            next
          end

          # Meta-command `\` starting outside an in-progress SQL statement
          if ch == '\\' && !has_code
            start = i
            is_shell = (i + 1 < len && input.byte_at(i + 1) == '!'.ord)
            in_sq = false
            in_dq = false
            i += 1
            while i < len
              c = input.byte_at(i).chr
              if c == '\n'
                i += 1
                break
              elsif !is_shell && c == '\'' && !in_dq
                in_sq = !in_sq
                i += 1
              elsif !is_shell && c == '"' && !in_sq
                in_dq = !in_dq
                i += 1
              elsif !is_shell && c == ';' && !in_sq && !in_dq
                i += 1
                break
              else
                i += 1
              end
            end
            raw_meta = input.byte_slice(start, i - start).strip
            raw_meta = raw_meta.rstrip(';').strip unless is_shell
            items << {:meta, raw_meta} unless raw_meta.empty?
            next
          end

          # Single-quoted string
          if ch == '\''
            has_code = true
            start = i
            i += 1
            while i < len
              if input.byte_at(i) == '\''.ord
                if i + 1 < len && input.byte_at(i + 1) == '\''.ord
                  i += 2
                else
                  i += 1
                  break
                end
              else
                i += 1
              end
            end
            buf << input.byte_slice(start, i - start)
            next
          end

          # Double-quoted identifier
          if ch == '"'
            has_code = true
            start = i
            i += 1
            while i < len
              if input.byte_at(i) == '"'.ord
                if i + 1 < len && input.byte_at(i + 1) == '"'.ord
                  i += 2
                else
                  i += 1
                  break
                end
              else
                i += 1
              end
            end
            buf << input.byte_slice(start, i - start)
            next
          end

          # Dollar-quoted string
          if ch == '$' && (tag = match_dollar_tag(input, i))
            has_code = true
            start = i
            i += tag.bytesize
            if close_pos = input.byte_index(tag, i)
              i = close_pos + tag.bytesize
            else
              i = len
            end
            buf << input.byte_slice(start, i - start)
            next
          end

          if ch == ';'
            if has_code
              stmt = buf.to_s.strip
              items << {:sql, stmt} unless stmt.empty?
            end
            buf = String::Builder.new
            has_code = false
            i += 1
            next
          end

          if !ch.ascii_whitespace?
            has_code = true
          end
          buf << ch if has_code
          i += 1
        end

        if has_code
          tail = buf.to_s.strip
          items << {:sql, tail} unless tail.empty?
        end

        items
      end

      # Returns `true` if `sql` ends with an unquoted, uncommented `;`.
      def ends_with_statement_semicolon?(sql : String) : Bool
        last_significant : Char? = nil
        i = 0
        len = sql.bytesize

        while i < len
          ch = sql.byte_at(i).chr

          if ch == '-' && i + 1 < len && sql.byte_at(i + 1) == '-'.ord
            i += 2
            while i < len && sql.byte_at(i) != '\n'.ord
              i += 1
            end
            next
          end

          if ch == '/' && i + 1 < len && sql.byte_at(i + 1) == '*'.ord
            i += 2
            depth = 1
            while i < len && depth > 0
              if sql.byte_at(i) == '/'.ord && i + 1 < len && sql.byte_at(i + 1) == '*'.ord
                depth += 1
                i += 2
              elsif sql.byte_at(i) == '*'.ord && i + 1 < len && sql.byte_at(i + 1) == '/'.ord
                depth -= 1
                i += 2
              else
                i += 1
              end
            end
            return false if depth > 0
            next
          end

          if ch == '\''
            i += 1
            closed = false
            while i < len
              if sql.byte_at(i) == '\''.ord
                if i + 1 < len && sql.byte_at(i + 1) == '\''.ord
                  i += 2
                else
                  i += 1
                  closed = true
                  break
                end
              else
                i += 1
              end
            end
            return false unless closed
            last_significant = '\''
            next
          end

          if ch == '"'
            i += 1
            closed = false
            while i < len
              if sql.byte_at(i) == '"'.ord
                if i + 1 < len && sql.byte_at(i + 1) == '"'.ord
                  i += 2
                else
                  i += 1
                  closed = true
                  break
                end
              else
                i += 1
              end
            end
            return false unless closed
            last_significant = '"'
            next
          end

          if ch == '$' && (tag = match_dollar_tag(sql, i))
            i += tag.bytesize
            if close_pos = sql.byte_index(tag, i)
              i = close_pos + tag.bytesize
              last_significant = '$'
              next
            else
              return false
            end
          end

          last_significant = ch unless ch.ascii_whitespace?
          i += 1
        end

        last_significant == ';'
      end

      # Matches a PostgreSQL dollar-quote delimiter (`$$` or `$tag$`) at byte offset `pos`.
      def match_dollar_tag(input : String, pos : Int32) : String?
        len = input.bytesize
        return nil unless pos < len && input.byte_at(pos) == '$'.ord

        j = pos + 1
        if j < len && input.byte_at(j) == '$'.ord
          return "$$"
        end
        return nil unless j < len
        first = input.byte_at(j).chr
        return nil unless first.ascii_letter? || first == '_'

        j += 1
        while j < len
          c = input.byte_at(j).chr
          if c == '$'
            return input.byte_slice(pos, j - pos + 1)
          elsif c.ascii_alphanumeric? || c == '_'
            j += 1
          else
            return nil
          end
        end
        nil
      end
    end

    # Interactive & batch CLI application for QueryFlow (`datafusion-cli` parity).
    #
    # Accepts explicit `IO` handles (default `STDOUT` / `STDIN`) so every
    # meta-command, piped batch script, query execution, and CLI flag can be
    # tested deterministically without a TTY.
    #
    # ```
    # require "queryflow-cli"
    #
    # out = IO::Memory.new
    # app = QueryFlow::CLI::App.new(io: out)
    # app.execute_input("SELECT 1 + 2 AS answer;")
    # app.close
    # puts out.to_s
    # ```
    class App
      # Maximum number of commands retained in interactive REPL history.
      MAX_HISTORY_LINES = 2000

      # File extensions auto-detected when querying or loading direct file paths.
      SUPPORTED_FILE_EXTS = {
        ".parquet", ".pq", ".csv", ".tsv", ".qipc", ".ipc", ".arrow",
        ".ndjson", ".jsonl", ".json", ".vortex", ".vx", ".delta",
      }

      # Supported transparent compression suffixes stripped when detecting file formats.
      COMPRESSION_EXTS = {".gz", ".gzip", ".zst", ".zstd"}

      # Built-in SQL aggregate, scalar, and window function metadata shown by `\df`.
      BUILTIN_SQL_FUNCS = [
        {"COUNT", "aggregate"},
        {"SUM", "aggregate"},
        {"AVG", "aggregate"},
        {"MIN", "aggregate"},
        {"MAX", "aggregate"},
        {"FIRST", "aggregate"},
        {"LAST", "aggregate"},
        {"PERCENTILE", "aggregate"},
        {"APPROX_COUNT_DISTINCT", "aggregate"},
        {"APPROX_PERCENTILE", "aggregate"},
        {"STDDEV_POP", "aggregate"},
        {"STDDEV_SAMP", "aggregate"},
        {"VAR_POP", "aggregate"},
        {"VAR_SAMP", "aggregate"},
        {"STRING_AGG", "aggregate"},
        {"ARRAY_AGG", "aggregate"},
        {"COALESCE", "scalar"},
        {"NULLIF", "scalar"},
        {"ROW_NUMBER", "window"},
        {"RANK", "window"},
        {"DENSE_RANK", "window"},
        {"LAG", "window"},
        {"LEAD", "window"},
        {"FIRST_VALUE", "window"},
        {"LAST_VALUE", "window"},
      ]

      # Active `QueryFlow::Session` backing SQL execution and catalog registration.
      getter session : Session
      # Current tabular output format rendered by `TableFormatter`.
      property format : OutputFormat
      # Whether per-statement execution elapsed time is printed after results.
      property? timing : Bool
      # Output `IO` destination for formatted query results and REPL messages.
      property io : IO
      # Maximum number of rows rendered per query (`0` means unlimited).
      property max_rows : Int64
      # Whether banner, prompt, and informational output are suppressed.
      property? quiet : Bool
      # Whether ANSI color styling is enabled for tabular output.
      property? color : Bool
      # Optional default directory searched for relative data files.
      property data_path : String?
      # Filesystem path used to persist interactive command history.
      property history_file : String
      # In-memory list of recorded interactive commands.
      getter history : Array(String)

      @previous_format : OutputFormat = OutputFormat::Table
      @output_file : File? = nil
      @output_file_path : String? = nil
      @direct_file_counter : Int32 = 0

      # Creates the session used by the `queryflow` binary, which runs each query
      # across every available CPU core.
      #
      # The partition count lives in `Session#config`, not in the `RuntimeEnv`:
      # planning uses the larger of the two, so a count set on the environment
      # would override a lower `--threads` or `\set threads`.
      #
      # ```
      # session = QueryFlow::CLI::App.parallel_session
      # session.config.target_partitions # => System.cpu_count
      # ```
      def self.parallel_session : Session
        parallel = RuntimeEnv.default_parallel
        Session.new(
          RuntimeEnv.new(execution_context: parallel.execution_context),
          config: SessionConfig.new(target_partitions: parallel.target_partitions),
        )
      end

      # Creates a new CLI/REPL application configured with `session`, output `format`,
      # `io`, display flags, and history settings.
      #
      # ```
      # out = IO::Memory.new
      # app = QueryFlow::CLI::App.new(format: QueryFlow::CLI::OutputFormat::Csv, io: out, quiet: true)
      # app.execute_input("SELECT 1 AS a, 'ok' AS status;")
      # app.close
      # ```
      def initialize(
        @session : Session = Session.new,
        @format : OutputFormat = OutputFormat::Table,
        @timing : Bool = false,
        @io : IO = STDOUT,
        @max_rows : Int64 = 0_i64,
        @quiet : Bool = false,
        @color : Bool = false,
        @data_path : String? = nil,
        history_file : String? = nil,
      )
        @history_file = history_file || default_history_path
        @history = [] of String
        @previous_format = @format.expanded? ? OutputFormat::Table : @format
        setup_session_defaults
      end

      # Closes any redirected output file handle opened via `\o <file>`.
      def close : Nil
        close_output_file
      end

      # Loads persistent history from `@history_file` (up to `MAX_HISTORY_LINES`).
      def load_history(path : String = @history_file) : Nil
        return unless File.exists?(path)
        @history.clear
        File.each_line(path) do |line|
          entry = decode_history_line(line)
          @history << entry unless entry.blank?
        end
        trim_history!
      rescue
        # Ignore unreadable history files cleanly
      end

      # Saves persistent history to `@history_file` (capped at `MAX_HISTORY_LINES`).
      def save_history(path : String = @history_file) : Nil
        trim_history!
        parent = File.dirname(path)
        Dir.mkdir_p(parent) unless parent.empty? || Dir.exists?(parent)
        File.open(path, "w") do |f|
          @history.each do |entry|
            f.puts(encode_history_line(entry))
          end
        end
      rescue
        # Ignore unwritable history paths cleanly
      end

      # Records a single command in the in-memory history list (capped at `MAX_HISTORY_LINES`).
      def record_history(entry : String) : Nil
        trimmed = entry.strip
        return if trimmed.empty?
        @history << trimmed
        trim_history!
      end

      # Parses a human-readable memory size string (e.g. `512m`, `2g`, `64k`, `1048576`) into bytes.
      def self.parse_memory_limit(raw : String) : Int64
        s = raw.strip.downcase
        raise ArgumentError.new("Empty memory limit") if s.empty?

        if m = /\A(\d+(?:\.\d+)?)\s*(b|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)?\z/.match(s)
          num = m[1].to_f64
          unit = m[2]? || "b"
          mult = case unit
                 when "b"              then 1_i64
                 when "k", "kb", "kib" then 1024_i64
                 when "m", "mb", "mib" then 1024_i64 * 1024_i64
                 when "g", "gb", "gib" then 1024_i64 * 1024_i64 * 1024_i64
                 when "t", "tb", "tib" then 1024_i64 * 1024_i64 * 1024_i64 * 1024_i64
                 else                       raise ArgumentError.new("Unknown memory unit #{unit.inspect}")
                 end
          bytes = (num * mult).to_i64
          raise ArgumentError.new("Memory limit must be positive, got #{raw.inspect}") if bytes <= 0
          bytes
        else
          raise ArgumentError.new("Invalid memory limit #{raw.inspect} (examples: 512m, 2g, 1048576)")
        end
      end

      # Executes a single REPL input line (meta-command, SQL statement(s), or
      # interleaved meta-commands & SQL statements in exact source order).
      # Returns `false` when the user requests exit (`\q`, `exit`, `quit`),
      # and `true` otherwise.
      def execute_input(
        line : String,
        io : IO = @io,
        raise_on_error : Bool = false,
      ) : Bool
        trimmed = line.strip
        return true if trimmed.empty?

        lower = trimmed.rstrip(';').strip.downcase
        return false if trimmed == "\\q" || lower == "exit" || lower == "quit"

        if trimmed.starts_with?('\\') && !trimmed.includes?('\n')
          # Fast-path single meta-command (unless inline multi-statement script like `\format csv; SELECT 1;`)
          items = SqlLexer.parse_script_items(trimmed)
          if items.size <= 1
            return execute_meta_command(trimmed, io, raise_on_error)
          end
        end

        execute_script(trimmed, io, raise_on_error: raise_on_error)
      rescue ex
        raise ex if raise_on_error
        io << "Error: " << (ex.message || ex.class.name) << '\n'
        true
      end

      # Executes an arbitrary script containing interleaved `\` meta-commands
      # and SQL statements in exact source order.
      # Returns `false` if `\q` / `exit` / `quit` is encountered, `true` otherwise.
      def execute_script(
        script : String,
        io : IO = @io,
        raise_on_error : Bool = false,
      ) : Bool
        items = SqlLexer.parse_script_items(script)
        items.each do |kind, text|
          case kind
          when :meta
            return false unless execute_meta_command(text, io, raise_on_error)
          when :sql
            lower = text.rstrip(';').strip.downcase
            return false if lower == "exit" || lower == "quit"
            execute_sql(text, io)
          end
        end
        true
      rescue ex
        raise ex if raise_on_error
        io << "Error: " << (ex.message || ex.class.name) << '\n'
        true
      end

      # Runs the interactive multiline REPL using `SqlReplyReader`, with
      # persistent history loaded from and saved to `@history_file`.
      def run_repl(io : IO = @io) : Nil
        unless @quiet
          io << "QueryFlow v" << QueryFlow::VERSION << " — Interactive SQL & Streaming REPL\n"
          io << "Type \\help for commands, or \\q to quit.\n"
        end

        load_history
        reader = SqlReplyReader.new(@session)
        reader.output = io
        reader.history.max_size = MAX_HISTORY_LINES
        @history.each { |h| reader.history << h.split('\n') }

        begin
          reader.read_loop do |expr|
            record_history(expr)
            break unless execute_input(expr, io)
          end
        ensure
          save_history
          close_output_file
        end
      end

      # Parses CLI arguments and executes RC scripts, commands, files, piped STDIN,
      # or the interactive REPL.
      # Returns process exit status (`0` on success, `1` on error).
      def run_argv(args : Array(String), io : IO = @io, input : IO = STDIN, error_io : IO? = nil) : Int32
        err = error_io || (io.same?(STDOUT) ? STDERR : io)
        commands = [] of String
        files = [] of String
        loads = [] of String
        rc_files = [] of String
        idx = 0

        while idx < args.size
          arg = args[idx]
          case arg
          when "-h", "--help"
            write_cli_help(io)
            return 0
          when "-v", "--version"
            io << "queryflow " << QueryFlow::VERSION << '\n'
            return 0
          when "-t", "--timing"
            @timing = true
            idx += 1
          when "-q", "--quiet"
            @quiet = true
            idx += 1
          when "--color"
            @color = true
            idx += 1
          when "--no-color"
            @color = false
            idx += 1
          when "-c", "--command"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a SQL argument\n"
              return 1
            end
            commands << args[idx]
            idx += 1
          when "-f", "--file"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a file path argument\n"
              return 1
            end
            files << args[idx]
            idx += 1
          when "-F", "--format"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a format argument\n"
              return 1
            end
            unless set_format_from_string(args[idx], err)
              return 1
            end
            idx += 1
          when "-l", "--load"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a file path argument\n"
              return 1
            end
            loads << args[idx]
            idx += 1
          when "-m", "--memory-limit"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a memory limit argument (e.g. 512m, 2g)\n"
              return 1
            end
            return 1 unless apply_memory_limit_arg(args[idx], err)
            idx += 1
          when "-b", "--batch-size"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires an integer batch size\n"
              return 1
            end
            return 1 unless apply_batch_size_arg(args[idx], err)
            idx += 1
          when "--maxrows", "-r"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a non-negative integer argument\n"
              return 1
            end
            return 1 unless apply_maxrows_arg(args[idx], err)
            idx += 1
          when "-p", "--data-path"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a directory path argument\n"
              return 1
            end
            @data_path = args[idx]
            idx += 1
          when "--rc"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a file path argument\n"
              return 1
            end
            rc_files << args[idx]
            idx += 1
          when "--threads"
            idx += 1
            if idx >= args.size
              err << "Error: #{arg} requires a positive integer thread count\n"
              return 1
            end
            return 1 unless apply_threads_arg(args[idx], err)
            idx += 1
          else
            if arg.starts_with?("--command=")
              commands << arg.lchop("--command=")
              idx += 1
            elsif arg.starts_with?("--file=")
              files << arg.lchop("--file=")
              idx += 1
            elsif arg.starts_with?("--format=")
              return 1 unless set_format_from_string(arg.lchop("--format="), err)
              idx += 1
            elsif arg.starts_with?("--load=")
              loads << arg.lchop("--load=")
              idx += 1
            elsif arg.starts_with?("--memory-limit=")
              return 1 unless apply_memory_limit_arg(arg.lchop("--memory-limit="), err)
              idx += 1
            elsif arg.starts_with?("--batch-size=")
              return 1 unless apply_batch_size_arg(arg.lchop("--batch-size="), err)
              idx += 1
            elsif arg.starts_with?("--maxrows=")
              return 1 unless apply_maxrows_arg(arg.lchop("--maxrows="), err)
              idx += 1
            elsif arg.starts_with?("--data-path=")
              @data_path = arg.lchop("--data-path=")
              idx += 1
            elsif arg.starts_with?("--rc=")
              rc_files << arg.lchop("--rc=")
              idx += 1
            elsif arg.starts_with?("--threads=")
              return 1 unless apply_threads_arg(arg.lchop("--threads="), err)
              idx += 1
            elsif !arg.starts_with?('-')
              # Positional `.sql` script file argument (datafusion-cli parity)
              files << arg
              idx += 1
            else
              err << "Error: Unknown argument #{arg.inspect}\n"
              return 1
            end
          end
        end

        begin
          loads.each do |spec|
            load_cli_spec(spec)
          end

          rc_files.each do |rc_path|
            content = File.read(rc_path)
            unless execute_script(content, io, raise_on_error: true)
              return 0
            end
          end

          if commands.empty? && files.empty?
            if !input.tty?
              # Non-TTY stdin / piped batch mode
              piped = input.gets_to_end
              unless piped.blank?
                execute_script(piped, io, raise_on_error: true)
              end
              return 0
            end
            run_repl(io)
            return 0
          end

          files.each do |path|
            content = File.read(path)
            unless execute_script(content, io, raise_on_error: true)
              return 0
            end
          end

          commands.each do |cmd|
            unless execute_input(cmd, io, raise_on_error: true)
              return 0
            end
          end

          0
        rescue ex
          err << "Error: " << (ex.message || ex.class.name) << '\n'
          1
        ensure
          close_output_file
        end
      end

      # ------------------------------------------------------------------
      # Meta-Command Handlers
      # ------------------------------------------------------------------

      # Dispatches a single `\` REPL meta-command and returns `false` on `\q`, `true` otherwise.
      private def execute_meta_command(cmd : String, io : IO, raise_on_error : Bool) : Bool
        # Special case: `\! <shell cmd>` where `!` may immediately follow `\` without space
        if cmd.starts_with?("\\!")
          shell_cmd = cmd[2..].strip
          handle_shell_command(shell_cmd, io, raise_on_error)
          return true
        end

        parts = cmd.split(/\s+/, 2)
        op = parts[0].downcase
        rest = (parts[1]? || "").strip

        case op
        when "\\help", "\\?"
          write_repl_help(io)
        when "\\dt"
          list_tables(effective_output_io(io))
        when "\\d"
          if rest.empty?
            list_tables(effective_output_io(io))
          else
            describe_table(rest.rstrip(';').strip, effective_output_io(io))
          end
        when "\\df"
          list_functions(rest.rstrip(';').strip, effective_output_io(io))
        when "\\l"
          list_catalogs_and_schemas(effective_output_io(io))
        when "\\timing"
          case rest.downcase
          when ""
            @timing = !@timing
          when "on", "true", "1"
            @timing = true
          when "off", "false", "0"
            @timing = false
          else
            msg = "Usage: \\timing [on|off]"
            raise Error.new(msg) if raise_on_error
            io << msg << '\n'
            return true
          end
          io << "Timing is " << (@timing ? "on" : "off") << ".\n" unless @quiet
        when "\\format"
          if rest.empty?
            io << "Current output format: " << @format << '\n'
          else
            if fmt = OutputFormat.parse?(rest)
              @previous_format = fmt unless fmt.expanded?
              @format = fmt
              io << "Output format set to " << @format << ".\n" unless @quiet
            else
              msg = "Unknown output format #{rest.inspect}. Expected one of: table, markdown, csv, tsv, json, json-array, json-pretty, expanded"
              raise Error.new(msg) if raise_on_error
              io << "Error: " << msg << '\n'
            end
          end
        when "\\x"
          case rest.downcase
          when ""
            if @format.expanded?
              @format = @previous_format
            else
              @previous_format = @format
              @format = OutputFormat::Expanded
            end
          when "on", "true", "1"
            @previous_format = @format unless @format.expanded?
            @format = OutputFormat::Expanded
          when "off", "false", "0"
            @format = @previous_format if @format.expanded?
          else
            msg = "Usage: \\x [on|off]"
            raise Error.new(msg) if raise_on_error
            io << msg << '\n'
            return true
          end
          io << "Expanded display is " << (@format.expanded? ? "on" : "off") << ".\n" unless @quiet
        when "\\maxrows"
          if rest.empty?
            io << "maxrows = " << (@max_rows == 0 ? "unlimited (0)" : @max_rows.to_s) << '\n'
          else
            val = rest.to_i64?
            if val.nil? || val < 0
              msg = "Usage: \\maxrows <non-negative integer> (0 = unlimited)"
              raise Error.new(msg) if raise_on_error
              io << "Error: " << msg << '\n'
            else
              @max_rows = val
              io << "maxrows set to " << (@max_rows == 0 ? "unlimited (0)" : @max_rows.to_s) << ".\n" unless @quiet
            end
          end
        when "\\set"
          handle_set_command(rest, io, raise_on_error)
        when "\\o"
          handle_output_redirect(rest, io)
        when "\\i"
          handle_include_command(rest, io, raise_on_error)
        when "\\s"
          handle_history_command(rest, io)
        when "\\load"
          handle_load_command(rest, io)
        when "\\q"
          return false
        else
          msg = "Unknown command #{op.inspect}. Type \\help for available commands."
          raise Error.new(msg) if raise_on_error
          io << "Error: " << msg << '\n'
        end

        true
      end

      # Renders all registered tables across every catalog and schema (`\dt`).
      private def list_tables(io : IO) : Nil
        rows = [] of Array(String)
        @session.registered_catalog_names.each do |cat_name|
          cat = @session.catalog?(cat_name)
          next unless cat
          cat.schema_names.sort!.each do |sch_name|
            sch = cat.schema?(sch_name)
            next unless sch
            sch.table_names.sort!.each do |tname|
              provider = sch.table?(tname)
              next unless provider
              rows << [
                sch_name,
                tname,
                provider.boundedness.to_s,
                provider.schema.size.to_s,
              ]
            end
          end
        end

        if rows.empty?
          io << "No tables registered.\n"
        else
          TableFormatter.write_rows(
            ["schema", "table", "mode", "columns"],
            rows,
            io,
            @format,
            right_aligned: [false, false, false, true],
            color: @color,
          )
        end
      end

      # Renders column names, types, and nullability for `table_name` (`\d <table>`).
      private def describe_table(table_name : String, io : IO) : Nil
        provider = @session.resolve_table(TableReference.parse(table_name))
        rows = provider.schema.fields.map do |field|
          [
            field.name,
            field.data_type.to_s,
            field.nullable? ? "YES" : "NO",
          ]
        end

        TableFormatter.write_rows(
          ["column", "type", "nullable"],
          rows,
          io,
          @format,
          right_aligned: [false, false, false],
          color: @color,
        )
      end

      # Renders registered UDFs and built-in SQL functions, optionally filtered by `pattern` (`\df`).
      private def list_functions(pattern : String, io : IO) : Nil
        rows = [] of Array(String)
        seen = Set(String).new

        @session.registered_udf_names.each do |fname|
          next unless pattern.empty? || fname.downcase.includes?(pattern.downcase)
          seen << fname.upcase
          rows << [fname, "scalar (UDF)"]
        end

        BUILTIN_SQL_FUNCS.each do |fname, kind|
          next if seen.includes?(fname.upcase)
          next unless pattern.empty? || fname.downcase.includes?(pattern.downcase)
          rows << [fname.downcase, kind]
        end

        rows.sort_by! { |r| r[0] }
        TableFormatter.write_rows(
          ["function", "kind"],
          rows,
          io,
          @format,
          right_aligned: [false, false],
          color: @color,
        )
      end

      # Renders all registered catalogs, schemas, and their table counts (`\l`).
      private def list_catalogs_and_schemas(io : IO) : Nil
        rows = [] of Array(String)
        @session.registered_catalog_names.each do |cat_name|
          cat = @session.catalog?(cat_name)
          next unless cat
          cat.schema_names.sort!.each do |sch_name|
            sch = cat.schema?(sch_name)
            tcount = sch ? sch.table_names.size : 0
            rows << [cat_name, sch_name, tcount.to_s]
          end
        end

        TableFormatter.write_rows(
          ["catalog", "schema", "tables"],
          rows,
          io,
          @format,
          right_aligned: [false, false, true],
          color: @color,
        )
      end

      # Displays or updates session and CLI configuration settings (`\set`).
      private def handle_set_command(args : String, io : IO, raise_on_error : Bool) : Nil
        cfg = @session.config
        if args.empty?
          rows = [
            ["batch_size", cfg.batch_size.to_s],
            ["target_partitions", cfg.target_partitions.to_s],
            ["memory_limit_bytes", cfg.memory_limit_bytes ? cfg.memory_limit_bytes.to_s : "unlimited"],
            ["max_groups", cfg.max_groups ? cfg.max_groups.to_s : "unlimited"],
            ["scan_bytes_limit", cfg.scan_bytes_limit ? cfg.scan_bytes_limit.to_s : "unlimited"],
            ["format", @format.to_s],
            ["maxrows", @max_rows == 0 ? "unlimited" : @max_rows.to_s],
            ["timing", @timing ? "on" : "off"],
            ["color", @color ? "on" : "off"],
            ["quiet", @quiet ? "on" : "off"],
            ["data_path", @data_path || ""],
          ]
          TableFormatter.write_rows(["setting", "value"], rows, effective_output_io(io), @format, color: @color)
          return
        end

        parts = args.split(/[\s=]+/, 2)
        key = parts[0].strip.downcase
        val = parts[1]?.try(&.strip)

        if val.nil? || val.empty?
          current = case key
                    when "batch_size"                         then cfg.batch_size.to_s
                    when "target_partitions", "threads"       then cfg.target_partitions.to_s
                    when "memory_limit", "memory_limit_bytes" then cfg.memory_limit_bytes ? cfg.memory_limit_bytes.to_s : "unlimited"
                    when "max_groups"                         then cfg.max_groups ? cfg.max_groups.to_s : "unlimited"
                    when "scan_bytes_limit"                   then cfg.scan_bytes_limit ? cfg.scan_bytes_limit.to_s : "unlimited"
                    when "format"                             then @format.to_s
                    when "maxrows"                            then @max_rows.to_s
                    when "timing"                             then @timing ? "on" : "off"
                    when "color"                              then @color ? "on" : "off"
                    when "quiet"                              then @quiet ? "on" : "off"
                    when "data_path"                          then @data_path || ""
                    else
                      msg = "Unknown setting #{key.inspect}"
                      raise Error.new(msg) if raise_on_error
                      io << "Error: " << msg << '\n'
                      return
                    end
          io << key << " = " << current << '\n'
          return
        end

        case key
        when "batch_size"
          n = val.to_i32?
          if n.nil? || n < 1
            msg = "batch_size must be a positive integer"
            raise Error.new(msg) if raise_on_error
            io << "Error: " << msg << '\n'
            return
          end
          update_session_config(batch_size: n)
        when "target_partitions", "threads"
          n = val.to_i32?
          if n.nil? || n < 1
            msg = "#{key} must be a positive integer"
            raise Error.new(msg) if raise_on_error
            io << "Error: " << msg << '\n'
            return
          end
          update_session_config(target_partitions: n)
        when "memory_limit", "memory_limit_bytes"
          if val.downcase == "unlimited" || val.downcase == "none" || val == "0"
            update_session_config(memory_limit_bytes: nil, set_memory_limit: true)
          else
            bytes = App.parse_memory_limit(val)
            update_session_config(memory_limit_bytes: bytes, set_memory_limit: true)
          end
        when "max_groups"
          if val.downcase == "unlimited" || val.downcase == "none"
            update_session_config(max_groups: nil, set_max_groups: true)
          else
            n = val.to_i64?
            raise ArgumentError.new("max_groups must be a positive integer") if n.nil? || n < 1
            update_session_config(max_groups: n, set_max_groups: true)
          end
        when "scan_bytes_limit"
          if val.downcase == "unlimited" || val.downcase == "none"
            update_session_config(scan_bytes_limit: nil, set_scan_bytes: true)
          else
            bytes = App.parse_memory_limit(val)
            update_session_config(scan_bytes_limit: bytes, set_scan_bytes: true)
          end
        when "format"
          fmt = OutputFormat.parse?(val) || raise ArgumentError.new("Unknown output format #{val.inspect}")
          @previous_format = fmt unless fmt.expanded?
          @format = fmt
        when "maxrows"
          n = val.to_i64?
          raise ArgumentError.new("maxrows must be a non-negative integer") if n.nil? || n < 0
          @max_rows = n
        when "timing"
          @timing = parse_bool_setting(val)
        when "color"
          @color = parse_bool_setting(val)
        when "quiet"
          @quiet = parse_bool_setting(val)
        when "data_path"
          @data_path = unquote_ident(val)
        else
          msg = "Unknown setting #{key.inspect}"
          raise Error.new(msg) if raise_on_error
          io << "Error: " << msg << '\n'
          return
        end

        io << "Set " << key << " = " << val << ".\n" unless @quiet
      end

      # Redirects query output to a file path or resets output back to stdout (`\o`).
      private def handle_output_redirect(args : String, io : IO) : Nil
        if args.empty?
          close_output_file
          io << "Output redirected back to stdout.\n" unless @quiet
        else
          path = unquote_ident(args.rstrip(';').strip)
          close_output_file
          @output_file = File.open(path, "w")
          @output_file_path = path
          io << "Output redirected to " << path.inspect << ".\n" unless @quiet
        end
      end

      # Reads and executes a SQL/meta-command script file (`\i`).
      private def handle_include_command(args : String, io : IO, raise_on_error : Bool) : Nil
        if args.empty?
          msg = "Usage: \\i <script_path>"
          raise Error.new(msg) if raise_on_error
          io << "Error: " << msg << '\n'
          return
        end
        path = resolve_local_path(unquote_ident(args.rstrip(';').strip))
        content = File.read(path)
        execute_script(content, io, raise_on_error: raise_on_error)
      end

      # Executes a subshell command and writes its output to the active output destination (`\!`).
      private def handle_shell_command(shell_cmd : String, io : IO, raise_on_error : Bool) : Nil
        if shell_cmd.empty?
          msg = "Usage: \\! <shell command>"
          raise Error.new(msg) if raise_on_error
          io << "Error: " << msg << '\n'
          return
        end

        out_buf = IO::Memory.new
        err_buf = IO::Memory.new
        status = Process.run(shell_cmd, shell: true, output: out_buf, error: err_buf)
        target = effective_output_io(io)
        target << out_buf.to_s unless out_buf.empty?
        target << err_buf.to_s unless err_buf.empty?
        if !status.success? && raise_on_error
          raise Error.new("Shell command exited with status #{status.exit_code}")
        end
      end

      # Prints recorded command history entries, optionally limited to the last `N` commands (`\s`).
      private def handle_history_command(args : String, io : IO) : Nil
        if @history.empty?
          io << "No history entries.\n"
          return
        end
        limit = args.empty? ? @history.size : (args.to_i? || @history.size).clamp(1, @history.size)
        start_idx = Math.max(0, @history.size - limit)
        (start_idx...@history.size).each do |idx|
          io << sprintf("%4d  ", idx + 1) << @history[idx].gsub('\n', " ") << '\n'
        end
      end

      # Loads a file, directory, or glob pattern as a registered SQL table (`\load`).
      private def handle_load_command(args : String, io : IO) : Nil
        if args.empty?
          raise Error.new("Usage: \\load <path> [as <table_name>]")
        end

        path, table_name = parse_load_args(args)
        resolved = resolve_local_path(path)
        tname = table_name || derive_table_name(resolved)
        col_count = register_file_table(resolved, tname)
        io << "Loaded " << path << " as table " << tname.inspect << " (" << col_count << " columns).\n" unless @quiet
      end

      # Parses a CLI `--load <[name=]path>` specification and registers the resulting table.
      private def load_cli_spec(spec : String) : Nil
        if eq_idx = spec.index('=')
          tname = spec[0...eq_idx].strip
          path = resolve_local_path(spec[(eq_idx + 1)..].strip)
          tname = derive_table_name(path) if tname.empty?
          register_file_table(path, tname)
        else
          path = resolve_local_path(spec.strip)
          register_file_table(path, derive_table_name(path))
        end
      end

      # Parses `\load <path> [as <table_name>]` arguments into `{path, optional_table_name}`.
      private def parse_load_args(raw : String) : {String, String?}
        str = raw.rstrip(';').strip
        path = ""
        rest = ""

        if str.starts_with?('"') || str.starts_with?('\'')
          quote = str[0]
          close = str.index(quote, 1) || raise Error.new("Unterminated quote in \\load path")
          path = str[1...close]
          rest = str[(close + 1)..].strip
        else
          parts = str.split(/\s+/, 2)
          path = parts[0]
          rest = (parts[1]? || "").strip
        end

        table_name : String? = nil
        unless rest.empty?
          rest_parts = rest.split(/\s+/, 2)
          if rest_parts[0].downcase == "as"
            tname = (rest_parts[1]? || "").strip
            raise Error.new("Expected table name after AS in \\load") if tname.empty?
            table_name = unquote_ident(tname)
          else
            table_name = unquote_ident(rest)
          end
        end

        {path, table_name}
      end

      # Strips matching single or double quotes surrounding an identifier or path.
      private def unquote_ident(s : String) : String
        if s.size >= 2 && ((s.starts_with?('"') && s.ends_with?('"')) || (s.starts_with?('\'') && s.ends_with?('\'')))
          s[1...-1]
        else
          s
        end
      end

      # Resolves a relative local path against `@data_path` when it does not exist in the current directory.
      private def resolve_local_path(path : String) : String
        return path if path.includes?("://")
        return path if Path.new(path).absolute?
        return path if File.exists?(path) || Dir.exists?(path)
        if dp = @data_path
          candidate = File.join(dp, path)
          return candidate if File.exists?(candidate) || Dir.exists?(candidate)
        end
        path
      end

      # Removes a trailing transparent compression extension (`.gz`, `.zst`, etc.) from `path`.
      private def strip_compression_ext(path : String) : String
        ext = File.extname(path).downcase
        if COMPRESSION_EXTS.includes?(ext)
          path[0...(path.size - ext.size)]
        else
          path
        end
      end

      # Derives a sanitized SQL table name from a file path or URI basename.
      private def derive_table_name(path : String) : String
        clean = if idx = path.index("://")
                  path[(idx + 3)..]
                else
                  path
                end
        clean = clean.rstrip('/')
        uncompressed = strip_compression_ext(clean)
        ext = File.extname(uncompressed)
        base = File.basename(uncompressed, ext)
        sanitized = base.gsub(/[^A-Za-z0-9_]/, "_")
        sanitized.empty? ? "table_data" : sanitized
      end

      # Registers a local or remote file, glob, listing directory, or Delta table under `table_name` and returns its column count.
      private def register_file_table(path : String, table_name : String) : Int32
        uncompressed = strip_compression_ext(path)
        ext = File.extname(uncompressed).downcase
        bs = @session.config.batch_size

        # Delta Lake directory detection (`_delta_log` inside local directory)
        if !path.includes?("://") && Dir.exists?(path)
          if Dir.exists?(File.join(path, "_delta_log")) || ext == ".delta"
            tbl = @session.register_delta(table_name, path)
            return tbl.schema.size
          else
            tbl = @session.register_listing(table_name, path, batch_size: bs)
            return tbl.schema.size
          end
        end

        # Glob pattern detection
        if path.includes?('*') || path.includes?('?')
          tbl = @session.register_listing(table_name, path, batch_size: bs)
          return tbl.schema.size
        end

        provider : TableProvider = case ext
        when ".parquet", ".pq"
          @session.register_parquet(table_name, path)
        when ".vortex", ".vx"
          @session.register_vortex(table_name, path)
        when ".delta"
          @session.register_delta(table_name, path)
        when ".csv"
          @session.register_csv(table_name, path, options: IOFormat::CsvOptions.new(batch_size: bs))
        when ".tsv"
          @session.register_csv(table_name, path, options: IOFormat::CsvOptions.new(delimiter: '\t', batch_size: bs))
        when ".qipc", ".ipc", ".arrow"
          @session.register_ipc(table_name, path)
        when ".ndjson", ".jsonl", ".json"
          @session.register_ndjson(table_name, path, batch_size: bs)
        else
          raise UnsupportedError.new(
            "Unsupported file extension #{ext.inspect} for #{path.inspect} " \
            "(supported: .parquet, .vortex, .delta, .csv, .tsv, .qipc, .ndjson, .jsonl, .json, .gz, .zst)"
          )
        end
        provider.schema.size
      end

      # ------------------------------------------------------------------
      # Direct File Querying (`FROM 'path/to/file.parquet'`)
      # ------------------------------------------------------------------

      # Rewrites DataFusion-style direct file queries (`FROM 'file.parquet'`,
      # `JOIN 'other.csv'`) by registering ephemeral tables on `@session` and
      # returning `{rewritten_sql, ephemeral_table_names}`.
      private def rewrite_direct_file_queries(sql : String) : {String, Array(String)}
        ephemeral = [] of String
        out = String::Builder.new
        i = 0
        len = sql.bytesize
        prev_keyword = ""

        while i < len
          ch = sql.byte_at(i).chr

          # Copy `--` line comments verbatim
          if ch == '-' && i + 1 < len && sql.byte_at(i + 1) == '-'.ord
            start = i
            i += 2
            while i < len && sql.byte_at(i) != '\n'.ord
              i += 1
            end
            out << sql.byte_slice(start, i - start)
            next
          end

          # Copy `/* ... */` block comments verbatim
          if ch == '/' && i + 1 < len && sql.byte_at(i + 1) == '*'.ord
            start = i
            i += 2
            depth = 1
            while i < len && depth > 0
              if sql.byte_at(i) == '/'.ord && i + 1 < len && sql.byte_at(i + 1) == '*'.ord
                depth += 1
                i += 2
              elsif sql.byte_at(i) == '*'.ord && i + 1 < len && sql.byte_at(i + 1) == '/'.ord
                depth -= 1
                i += 2
              else
                i += 1
              end
            end
            out << sql.byte_slice(start, i - start)
            next
          end

          # Convert PostgreSQL dollar-quoted string (`$$...$$` or `$tag$...$tag$`)
          # into a standard SQL single-quoted literal so the core SQL parser accepts it.
          if ch == '$' && (tag = SqlLexer.match_dollar_tag(sql, i))
            body_start = i + tag.bytesize
            if close_pos = sql.byte_index(tag, body_start)
              body = sql.byte_slice(body_start, close_pos - body_start)
              out << '\''
              body.each_char do |bc|
                if bc == '\''
                  out << "''"
                else
                  out << bc
                end
              end
              out << '\''
              i = close_pos + tag.bytesize
            else
              out << sql.byte_slice(i, len - i)
              i = len
            end
            prev_keyword = ""
            next
          end

          # Copy double-quoted identifier verbatim
          if ch == '"'
            start = i
            i += 1
            while i < len
              if sql.byte_at(i) == '"'.ord
                if i + 1 < len && sql.byte_at(i + 1) == '"'.ord
                  i += 2
                else
                  i += 1
                  break
                end
              else
                i += 1
              end
            end
            out << sql.byte_slice(start, i - start)
            prev_keyword = ""
            next
          end

          # Single-quoted string literal: check if immediately preceded by `FROM` or `JOIN`
          if ch == '\''
            start = i
            i += 1
            raw_val = String::Builder.new
            while i < len
              if sql.byte_at(i) == '\''.ord
                if i + 1 < len && sql.byte_at(i + 1) == '\''.ord
                  raw_val << '\''
                  i += 2
                else
                  i += 1
                  break
                end
              else
                raw_val << sql.byte_at(i).chr
                i += 1
              end
            end

            if prev_keyword == "FROM" || prev_keyword == "JOIN"
              file_spec = raw_val.to_s
              resolved = resolve_local_path(file_spec)
              if looks_like_file_source?(resolved)
                @direct_file_counter += 1
                ephem_name = "__queryflow_file_#{@direct_file_counter}"
                register_file_table(resolved, ephem_name)
                ephemeral << ephem_name
                out << '"' << ephem_name << '"'
                prev_keyword = ""
                next
              end
            end

            out << sql.byte_slice(start, i - start)
            prev_keyword = ""
            next
          end

          # Identifier / SQL keyword
          if ch.ascii_letter? || ch == '_'
            start = i
            i += 1
            while i < len
              c = sql.byte_at(i).chr
              break unless c.ascii_alphanumeric? || c == '_'
              i += 1
            end
            word = sql.byte_slice(start, i - start)
            out << word
            prev_keyword = word.upcase
            next
          end

          if !ch.ascii_whitespace?
            prev_keyword = ""
          end
          out << ch
          i += 1
        end

        {out.to_s, ephemeral}
      end

      # Returns `true` if `path` looks like a URI, existing path, glob pattern, or supported data file extension.
      private def looks_like_file_source?(path : String) : Bool
        return true if path.includes?("://")
        return true if File.exists?(path) || Dir.exists?(path)
        return true if path.includes?('*') || path.includes?('?')
        uncompressed = strip_compression_ext(path)
        ext = File.extname(uncompressed).downcase
        SUPPORTED_FILE_EXTS.includes?(ext)
      end

      # ------------------------------------------------------------------
      # SQL Execution (with streaming --maxrows truncation)
      # ------------------------------------------------------------------

      # Executes a single SQL statement, streaming batches up to `@max_rows`, formatting output, and cleaning up ephemeral tables.
      private def execute_sql(sql : String, io : IO) : Nil
        t0 = Time.instant
        rewritten_sql, ephemeral_tables = rewrite_direct_file_queries(sql)
        target_io = effective_output_io(io)

        begin
          plan = @session.sql(rewritten_sql)
          stream = @session.execute_stream(plan)
          batches = [] of Arrow::RecordBatch
          truncated = false

          begin
            if @max_rows > 0
              collected = 0_i64
              stream.each_batch do |batch|
                if collected >= @max_rows
                  truncated = true if batch.row_count > 0
                  batch.release
                  break
                end

                rc = batch.row_count.to_i64
                if collected + rc > @max_rows
                  keep = (@max_rows - collected).to_i32
                  if keep > 0
                    begin
                      sliced = batch.slice(0, keep)
                      batches << sliced
                    ensure
                      batch.release
                    end
                    collected += keep
                  else
                    batch.release
                  end
                  truncated = true
                  break
                else
                  batches << batch
                  collected += rc
                end
              end
            else
              batches = stream.collect_batches
            end

            TableFormatter.write(
              stream.schema,
              batches,
              target_io,
              @format,
              color: @color,
              max_rows: @max_rows,
              truncated: truncated,
            )
            target_io.flush if @output_file
          ensure
            batches.each(&.release)
          end
        ensure
          ephemeral_tables.each do |tname|
            @session.deregister_table(tname)
          end
        end

        if @timing
          elapsed_ms = (Time.instant - t0).total_milliseconds
          io << "Time: " << sprintf("%.2f", elapsed_ms) << " ms\n"
        end
      end

      # Delegates to comment- and quote-safe `SqlLexer.split_sql_statements`.
      def split_sql_statements(input : String) : Array(String)
        SqlLexer.split_sql_statements(input)
      end

      # ------------------------------------------------------------------
      # Internal Helpers
      # ------------------------------------------------------------------

      # Registers built-in SQL functions and default cloud/HTTP object stores on `@session`.
      private def setup_session_defaults : Nil
        @session.register_builtin_functions
        register_default_object_stores
      end

      # Registers default `http://`, `https://`, `s3://`, `gs://`, `az://`, `abfs://`, and `abfss://` object stores.
      private def register_default_object_stores : Nil
        # Register http://, https://, and s3:// object stores if not already configured
        {"http", "https"}.each do |scheme|
          begin
            @session.object_stores.resolve("#{scheme}://probe")
          rescue
            @session.register_object_store(scheme, UriSchemeHttpStore.new(scheme))
          end
        end

        begin
          @session.object_stores.resolve("s3://probe/key")
        rescue
          @session.register_object_store("s3", S3UriRouterStore.new)
          @session.register_object_store("gs", GCSUriRouterStore.new)
          @session.register_object_store("az", AzureUriRouterStore.new)
          @session.register_object_store("abfs", AzureUriRouterStore.new)
          @session.register_object_store("abfss", AzureUriRouterStore.new)
        end
      end

      # Returns the active `\o` redirected output file if open, otherwise `fallback`.
      private def effective_output_io(fallback : IO) : IO
        @output_file || fallback
      end

      # Closes and clears any open `\o` redirected output file handle.
      private def close_output_file : Nil
        if f = @output_file
          @output_file = nil
          @output_file_path = nil
          f.close rescue nil
        end
      end

      # Validates and applies the CLI `--memory-limit` argument, returning `false` on error.
      private def apply_memory_limit_arg(raw : String, io : IO) : Bool
        bytes = App.parse_memory_limit(raw)
        update_session_config(memory_limit_bytes: bytes, set_memory_limit: true)
        true
      rescue ex : ArgumentError
        io << "Error: " << ex.message << '\n'
        false
      end

      # Validates and applies the CLI `--batch-size` argument, returning `false` on error.
      private def apply_batch_size_arg(raw : String, io : IO) : Bool
        n = raw.to_i32?
        if n.nil? || n < 1
          io << "Error: --batch-size requires a positive integer, got #{raw.inspect}\n"
          return false
        end
        update_session_config(batch_size: n)
        true
      end

      # Validates and applies the CLI `--maxrows` argument, returning `false` on error.
      private def apply_maxrows_arg(raw : String, io : IO) : Bool
        n = raw.to_i64?
        if n.nil? || n < 0
          io << "Error: --maxrows requires a non-negative integer, got #{raw.inspect}\n"
          return false
        end
        @max_rows = n
        true
      end

      # Validates and applies the CLI `--threads` argument, returning `false` on error.
      private def apply_threads_arg(raw : String, io : IO) : Bool
        n = raw.to_i32?
        if n.nil? || n < 1
          io << "Error: --threads requires a positive integer, got #{raw.inspect}\n"
          return false
        end
        update_session_config(target_partitions: n)
        true
      end

      # Rebuilds `@session.config` with the specified overridden configuration fields.
      private def update_session_config(
        batch_size : Int32? = nil,
        target_partitions : Int32? = nil,
        memory_limit_bytes : Int64? = nil,
        set_memory_limit : Bool = false,
        max_groups : Int64? = nil,
        set_max_groups : Bool = false,
        scan_bytes_limit : Int64? = nil,
        set_scan_bytes : Bool = false,
      ) : Nil
        c = @session.config
        @session.config = SessionConfig.new(
          query_timeout: c.query_timeout,
          max_groups: set_max_groups ? max_groups : c.max_groups,
          spill_memory_budget: c.spill_memory_budget,
          batch_size: batch_size || c.batch_size,
          target_partitions: target_partitions || c.target_partitions,
          scan_bytes_limit: set_scan_bytes ? scan_bytes_limit : c.scan_bytes_limit,
          memory_limit_bytes: set_memory_limit ? memory_limit_bytes : c.memory_limit_bytes,
        )
      end

      # Parses a boolean setting string (`on`/`off`, `true`/`false`, `1`/`0`, `yes`/`no`).
      private def parse_bool_setting(val : String) : Bool
        case val.strip.downcase
        when "on", "true", "1", "yes"  then true
        when "off", "false", "0", "no" then false
        else                                raise ArgumentError.new("Expected boolean (on/off/true/false), got #{val.inspect}")
        end
      end

      # Parses and applies a CLI `--format` string, returning `false` if unrecognized.
      private def set_format_from_string(raw : String, io : IO) : Bool
        if fmt = OutputFormat.parse?(raw)
          @previous_format = fmt unless fmt.expanded?
          @format = fmt
          true
        else
          io << "Error: Unknown output format " << raw.inspect << " (expected: table, markdown, csv, tsv, json, json-array, json-pretty, expanded)\n"
          false
        end
      end

      # Returns the default history file path from `QUERYFLOW_HISTORY_FILE` or `~/.queryflow_history`.
      private def default_history_path : String
        ENV["QUERYFLOW_HISTORY_FILE"]? || File.join(Path.home.to_s, ".queryflow_history")
      end

      # Truncates `@history` in place to keep at most `MAX_HISTORY_LINES` most recent entries.
      private def trim_history! : Nil
        if @history.size > MAX_HISTORY_LINES
          @history = @history[(@history.size - MAX_HISTORY_LINES)..]
        end
      end

      # Escapes backslashes and newlines so a multiline history entry fits on a single file line.
      private def encode_history_line(entry : String) : String
        entry.gsub('\\', "\\\\").gsub('\n', "\\n")
      end

      # Unescapes a single history file line back into its original multiline command string.
      private def decode_history_line(line : String) : String
        out = String::Builder.new
        i = 0
        while i < line.size
          ch = line[i]
          if ch == '\\' && i + 1 < line.size
            nxt = line[i + 1]
            if nxt == 'n'
              out << '\n'
              i += 2
              next
            elsif nxt == '\\'
              out << '\\'
              i += 2
              next
            end
          end
          out << ch
          i += 1
        end
        out.to_s
      end

      # Writes the interactive REPL `\help` command reference to `io`.
      private def write_repl_help(io : IO) : Nil
        io << <<-HELP
        QueryFlow REPL Commands:
          \\help, \\?                      Show this help message
          \\dt                            List registered tables across schemas
          \\d <table>                     Describe table columns, types, and nullability
          \\df [pattern]                  List registered scalar, aggregate, and window functions
          \\l                             List registered catalogs and schemas
          \\timing [on|off]               Toggle query execution timing display
          \\format <fmt>                  Set output format (table|markdown|csv|tsv|json|json-array|json-pretty|expanded)
          \\x [on|off]                    Toggle expanded (vertical) record display
          \\maxrows [N]                   Show or set maximum displayed rows (0 = unlimited)
          \\set [key [val]]               Show or update session/CLI settings
          \\o [file]                      Redirect query output to file (or reset to stdout)
          \\i <file>                      Include and execute a SQL/command script file
          \\load <path> [as <table>]      Load .parquet, .vortex, .delta, .csv, .tsv, .qipc, .ndjson, .json (.gz/.zst)
          \\s [N]                         Show command history
          \\! <cmd>                       Execute a shell command
          \\q, exit, quit                 Exit the REPL
        HELP
        io << '\n'
      end

      # Writes the CLI `--help` usage and option reference to `io`.
      private def write_cli_help(io : IO) : Nil
        io << <<-HELP
        Usage: queryflow [options] [script.sql ...]

        Options:
          -c, --command <sql>            Execute SQL command and exit
          -f, --file <path>              Execute SQL script file and exit
          -l, --load <[name=]path>       Preload a file/directory table (.parquet, .vortex, .delta, .csv, .tsv, .json, .ndjson, .qipc, .gz, .zst)
          -F, --format <fmt>             Output format: table, markdown, csv, tsv, json, json-array, json-pretty, expanded
          -m, --memory-limit <size>      Set query memory limit (e.g. 512m, 2g)
          -b, --batch-size <N>           Set execution batch size
          -r, --maxrows <N>              Limit displayed rows per query (0 = unlimited)
          -p, --data-path <dir>          Base directory for relative data file paths
              --rc <file>                Execute startup RC script before queries/REPL
              --threads <N>              Set target execution partitions/threads
              --color / --no-color       Enable/disable ANSI colorized table output
          -q, --quiet                    Suppress banner and informational messages
          -t, --timing                   Show query execution time in milliseconds
          -v, --version                  Print version and exit
          -h, --help                     Show this help message and exit
        HELP
        io << '\n'
      end
    end
  end
end
