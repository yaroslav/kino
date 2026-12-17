# frozen_string_literal: true

module Kino
  # Server log lines: the lifecycle notices, crash and respawn reports,
  # hook failures, the failed-request report, and whatever apps write to
  # `rack.errors`, all in one shape:
  #
  #   kino[4213] worker-3: after_worker_boot hook raised RuntimeError: boom
  #
  # The label is syslog's `ident[pid]` tag plus the source that spoke: the
  # worker ractor and/or thread by name, `main` for neither. On color
  # terminals the label is dim, yellow, or red by level; the message stays
  # plain. Notes go to stdout, warnings and errors to stderr.
  #
  # Hooks may log through here too (`Kino::Log.info "cache warm"`). Every
  # method is safe inside a worker ractor: the line is handed to the
  # native layer, which owns the streams, so no ractor touches `$stdout`
  # or `$stderr` itself.
  module Log
    # Frames shown in a failed-request report before the rest are folded.
    FRAMES = 12

    # The working directory at boot, stripped from backtrace frames so the
    # app's own code reads `app/controllers/x.rb:9` rather than an
    # absolute path (frozen: worker ractors read it).
    WORKING_DIR = File.join(Dir.pwd, "").freeze

    # The control characters escape spells by name; the rest read `\xNN`.
    NAMED_ESCAPES = Ractor.make_shareable({"\n" => "\\n", "\r" => "\\r", "\t" => "\\t"})
    private_constant :NAMED_ESCAPES

    module_function

    # Any String is written: bytes that are not UTF-8 read `\xNN` (see utf8).
    # @param message [#to_s]
    # @return [void]
    def info(message)
      Native.log_line("info", source, utf8(message))
    end

    # @param message [#to_s]
    # @return [void]
    def warn(message)
      Native.log_line("warn", source, utf8(message))
    end

    # @param message [#to_s]
    # @return [void]
    def error(message)
      Native.log_line("error", source, utf8(message))
    end

    # The failed-request report: the request line, the error, and where it
    # raised in the app, then the backtrace with the app's own frames
    # first (relative to the working directory) and the rest folded.
    #
    #   500 GET /boom · RuntimeError: kaboom (app.rb:12:in 'explode')
    #       app.rb:12:in 'explode'
    #       /gems/rack-3.2.7/lib/rack/builder.rb:...
    #       … 38 more
    #
    # @param error [Exception]
    # @param env [Hash] the Rack env of the failed request
    # @param status [Integer] the status the client got
    # @return [void]
    def exception(error, env, status: 500)
      failure("#{status} #{env["REQUEST_METHOD"]} #{env["PATH_INFO"]}", error)
    end

    # @private
    # The failed-request report: `subject` (a request line, a socket's callback), the error and
    # where it raised, then the backtrace. Never raises: its callers abort a request, run on_error
    # or keep a worker alive after it. An error that defeats even describe (a class name or a
    # backtrace of the app's that raises) is logged as the subject alone.
    def failure(subject, error)
      frames, depth = trace(error)
      site = frames.first ? " (#{frames.first})" : ""
      lines = ["#{escape(subject)} · #{describe(error)}#{site}"]
      frames.each { |frame| lines << "    #{frame}" }
      lines << "    … #{depth - frames.size} more" if depth > frames.size
      error(lines.join("\n"))
    rescue
      error("#{escape(subject)} · (its error could not be reported)")
    end

    # @private
    # An error as one line of the log: `Class: message`, escaped. The message is the app's code
    # and may raise; then what it raised stands in.
    # @param error [Exception]
    # @return [String]
    def describe(error)
      name = escape(error.class)
      begin
        "#{name}: #{escape(error.message)}"
      rescue => e
        "#{name} (its message raised #{escape(e.class)})"
      end
    end

    # @private
    # `text` as one line of valid UTF-8, for a log line built from what an app or a client
    # wrote (an error's message, its class name): control characters (C0, DEL, C1) read `\n`,
    # `\r`, `\t` or `\xNN` (ESC is `\x1B`), so the text can neither forge a line nor drive the
    # terminal; bytes that are not UTF-8 read `\xNN` too (see utf8). Anything printable, quotes
    # and backslashes included, stays as written.
    # @param text [#to_s]
    # @return [String]
    def escape(text)
      utf8(text).gsub(/[[:cntrl:]]/) { |char| NAMED_ESCAPES.fetch(char) { hex(char) } }
    end

    # @private
    # `text` as valid UTF-8, all the native log takes: text in another encoding is converted;
    # binary bytes, and any that will not convert, are read as UTF-8, each byte that is not
    # written `\xNN`. Control characters are left alone (rack.errors writes lines of its own).
    # @param text [#to_s]
    # @return [String]
    def utf8(text)
      text = text.to_s
      unless text.encoding == Encoding::UTF_8
        text = begin
          text.encode(Encoding::UTF_8)
        rescue EncodingError
          text.b.force_encoding(Encoding::UTF_8)
        end
      end
      text.valid_encoding? ? text : text.scrub { |bytes| hex(bytes) }
    end

    # The `kino[<pid>] <source>:` tag a line from here carries.
    # @return [String]
    def label
      "kino[#{Process.pid}] #{source}:"
    end

    # Who is speaking: the ractor's name, the thread's name, both joined
    # with a slash, or `main` when neither is named. Kino names its
    # worker ractors and threads `worker-N`.
    # @return [String]
    def source
      parts = [Ractor.current.name, Thread.current.name].compact
      parts.empty? ? "main" : parts.join("/")
    end

    # The backtrace as [frames, depth]: each frame relativized to the
    # working directory, the app's own frames floated to the front (the
    # raise site in your code reads first; gem and stdlib frames keep
    # their order below), capped at FRAMES; depth is the real length.
    # Frames are escaped as well: a path in any encoding still logs.
    def trace(error)
      raw = error.backtrace || []
      dir = escape(WORKING_DIR)
      app, rest = raw.map { |frame| escape(frame).delete_prefix(dir) }.partition { |frame| app_frame?(frame) }
      [(app + rest).first(FRAMES), raw.size]
    end

    # Each byte of `bytes` as `\xNN`.
    def hex(bytes)
      bytes.each_byte.map { |byte| format("\\x%02X", byte) }.join
    end

    # A project-relative path (the working-directory prefix came off, so
    # it does not start with `/`) that is not a synthetic frame (`(eval)`,
    # `<internal:...>`). Gem and stdlib frames stay absolute.
    def app_frame?(frame)
      !frame.start_with?("/", "<", "(")
    end

    private_class_method :trace, :hex, :app_frame?
  end
end
