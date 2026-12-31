# frozen_string_literal: true

# skaidb — Ruby driver.
#
# A small, dependency-free client for skaidb's binary wire protocol. The API is
# modelled on the {https://github.com/ged/ruby-pg ruby-pg} gem (`PG`), so if you
# have used Postgres from Ruby it should feel familiar: +Skaidb.connect+ returns
# a connection, +exec+ / +exec_params+ run statements, and the result behaves
# like +PG::Result+ (Enumerable of row Hashes, plus +rows+, +fields+,
# +ntuples+, +cmd_tuples+).
#
# Pure standard library — only +socket+, +openssl+, +securerandom+ and
# +bigdecimal+. No gems.
#
#   require "skaidb"
#
#   conn = Skaidb.connect(host: "localhost", port: 7000,
#                         user: "skaidb", password: "secret")
#   conn.exec("CREATE TABLE users (PRIMARY KEY (id))")
#   conn.exec_params("INSERT INTO users (id, name) VALUES ($1, $2)", [1, "Ada"])
#   res = conn.exec_params("SELECT id, name FROM users WHERE id = $1", [1])
#   res.each { |row| puts row["name"] }    # => "Ada"
#   conn.close
#
# Placeholders use the pg-style +$1+, +$2+, ... . They are sent as TYPED values
# through a server-side prepared statement where the server accepts one, and
# interpolated into the SQL client-side, with correct quoting, where it does not
# (old servers, and statement kinds that cannot be prepared). +stream+ sends
# its parameters typed in the stream request itself and never interpolates.
require "socket"
require "openssl"
require "securerandom"
require "bigdecimal"
begin
  require "fiber" # Fiber.current, before Ruby 3.1 made it core
rescue LoadError
  nil
end

module Skaidb
  # The package version — the single source of truth. The gemspec reads it,
  # and it is what the driver reports to the server in the Hello frame.
  VERSION = "1.7.0"

  # Base class for every error raised by this driver.
  class Error < StandardError; end

  # A connection / transport problem (socket, framing, handshake). When this is
  # raised mid-stream the connection is dead and must be discarded.
  class ConnectionError < Error; end

  # A statement failed (bad SQL, constraint violation, ...). The connection
  # stays usable for the next query.
  class QueryError < Error
    # Classifies a server reply. A code alone never authorizes replaying a write.
    def server_code
      msg = message
      if msg.start_with?("batch row ") && msg.end_with?(" rows applied before it)")
        return "partial_write" unless msg.end_with?(" (0 rows applied before it)")

        msg = msg.partition(": ").last
      end
      return "partial_write" if msg.include?("; rows of this statement that were written before that and stay: ") ||
                                msg.include?("statement had already written part of its rows")

      msg = msg.delete_prefix("cluster error: ")
      return "outcome_unknown" if msg.start_with?("CAS outcome unknown:", "COMMIT outcome unknown:", "write outcome unknown:", "write quorum not met: 0/")
      return "partial_write" if msg.start_with?("CAS partial outcome:")
      return "under_replicated" if msg.start_with?("write quorum not met:")
      return "applied" if msg.start_with?("CAS applied;", "search wait not met: the write is applied")
      return "not_applied" if msg.include?("not applied; safe to retry") ||
                              (msg.start_with?("COMMIT ") && msg.include?("nothing was applied"))
      return "read_quorum" if msg.start_with?("read quorum not met:", "search incomplete:", "the members do not have the same rows for this search yet")
      return "search_index_behind" if msg.start_with?("the search index is behind")
      return "scan_budget" if msg.start_with?("resource limit: scan budget exceeded", "scan budget exceeded")
      return "duplicate_key" if msg.start_with?("unique violation:")
      return "check_violation" if msg.start_with?("check violation:")
      return "not_ready" if msg.start_with?("unsupported: search index '") &&
                            msg.end_with?("' is not served yet: this member is confirming at start-up whether it is resyncing — retry shortly")
      return "not_ready" if msg.start_with?("resyncing:", "not ready:")
      return "transaction_conflict" if msg.start_with?("transaction conflict:")

      nil
    end
  end

  # The server refused a COMMIT because another writer changed a row the
  # transaction writes after its BEGIN. Nothing was applied and the
  # transaction is over: the connection is back in autocommit and stays
  # usable, and running the whole transaction again from BEGIN is safe —
  # which is what Connection#transaction does. A QueryError like any other
  # statement error, so +rescue Skaidb::QueryError+ catches it too; the
  # message is the server's.
  class TransactionConflict < QueryError
    # What the server's message starts with (PROTOCOL.md §6 rule 6). Only the
    # prefix is matched: the rest of the text may change.
    PREFIX = "transaction conflict:"
  end

  # Internal: the error for a server Error frame's message — a
  # TransactionConflict when it starts with the conflict prefix, a QueryError
  # otherwise, the message unchanged either way.
  def self.statement_error(message)
    (message.start_with?(TransactionConflict::PREFIX) ? TransactionConflict : QueryError).new(message)
  end

  # Internal: the argument checks of Connection#transaction and
  # Pool#transaction, made before anything is sent.
  def self.check_transaction_arguments(attempts, has_block)
    raise ArgumentError, "transaction needs a block" unless has_block
    return if attempts.is_a?(Integer) && attempts >= 1

    raise ArgumentError, "attempts must be an Integer >= 1, got #{attempts.inspect}"
  end

  # Consistency levels — how many replicas must acknowledge/answer.
  module Consistency
    ONE = 0
    QUORUM = 1
    ALL = 2

    BY_NAME = { "one" => 0, "quorum" => 1, "all" => 2 }.freeze

    # Resolve a symbol/string/integer into the 0/1/2 wire value.
    def self.resolve(value)
      case value
      when Integer
        return value if [0, 1, 2].include?(value)

        raise Error, "invalid consistency #{value.inspect}"
      when String, Symbol
        v = BY_NAME[value.to_s.downcase]
        return v if v

        raise Error, "invalid consistency #{value.inspect}"
      else
        raise Error, "invalid consistency #{value.inspect}"
      end
    end
  end

  # Login mechanisms (the optional last byte of AuthStart, PROTOCOL.md §2.4).
  module AuthMechanism
    # SCRAM-SHA-256 with +user+ / +password+ (the default).
    SCRAM = :scram
    # EXTERNAL: the TLS client certificate is the credential.
    CERTIFICATE = :certificate

    WIRE = { SCRAM => 0, CERTIFICATE => 2 }.freeze
    ALIASES = {
      "scram" => SCRAM, "password" => SCRAM,
      "certificate" => CERTIFICATE, "external" => CERTIFICATE, "x509" => CERTIFICATE
    }.freeze

    # Resolve +:scram+ / +:certificate+ (or a String, or an alias:
    # "password", "external", "x509") into +:scram+ or +:certificate+.
    def self.resolve(value)
      m = ALIASES[value.to_s.downcase] if value.is_a?(String) || value.is_a?(Symbol)
      return m if m

      raise Error, "unknown auth_mechanism #{value.inspect} (use :scram or :certificate)"
    end
  end

  # Value type tags (§4 of PROTOCOL.md).
  module Tags
    NULL = 0
    BOOL = 1
    INT = 2
    FLOAT = 3
    DECIMAL = 4
    STRING = 5
    BYTES = 6
    UUID = 7
    TIMESTAMP = 8
    ARRAY = 9
    DOCUMENT = 10
  end

  # A UUID parameter. Results decode Uuid cells to their canonical lowercase
  # String, and a String binds as a String, so wrap a value in +Uuid+ to bind
  # it with the Uuid type tag: +Skaidb::Uuid.new("6ba7b810-9dad-11d1-80b4-00c04fd430c8")+.
  # Compares equal to another Uuid, or to a String, with the same canonical form.
  class Uuid
    HEX32 = /\A\h{32}\z/.freeze

    # @return [String] canonical lowercase 8-4-4-4-12 form
    attr_reader :to_s

    # @param str [String] 32 hex digits, with or without the usual dashes
    def initialize(str)
      hex = str.to_s.delete("-").downcase
      raise ArgumentError, "not a UUID: #{str.inspect}" unless HEX32.match?(hex)

      @to_s = Skaidb.format_uuid([hex].pack("H*")).freeze
    end

    # Build from the 16 raw bytes.
    def self.from_bytes(bytes)
      raise ArgumentError, "a UUID is 16 bytes" unless bytes.bytesize == 16

      new(bytes.unpack1("H*"))
    end

    # A random (version 4) UUID.
    def self.random
      new(SecureRandom.uuid)
    end

    # @return [String] the 16 raw bytes (RFC 4122 order)
    def bytes
      [@to_s.delete("-")].pack("H*")
    end

    def ==(other)
      case other
      when Uuid then @to_s == other.to_s
      when String
        hex = other.delete("-").downcase
        HEX32.match?(hex) && @to_s == Skaidb.format_uuid([hex].pack("H*"))
      else false
      end
    end
    alias eql? ==

    def hash
      @to_s.hash
    end

    def inspect
      "#<Skaidb::Uuid #{@to_s}>"
    end
  end

  # ---- byte reader ---------------------------------------------------------
  #
  # All integers here are little-endian (the frame length prefix, handled in
  # Connection, is the sole big-endian field).
  class Reader
    def initialize(buf)
      @buf = buf
      @pos = 0
    end

    def take(n)
      raise ConnectionError, "truncated server message" if @pos + n > @buf.bytesize

      s = @buf.byteslice(@pos, n)
      @pos += n
      s
    end

    def u8
      take(1).unpack1("C")
    end

    def u16
      take(2).unpack1("v")
    end

    def u32
      take(4).unpack1("V")
    end

    def i64
      take(8).unpack1("q<")
    end

    def u64
      take(8).unpack1("Q<")
    end

    def f64
      take(8).unpack1("E")
    end

    # signed little-endian 128-bit integer (16 bytes), assembled manually.
    def i128
      bytes = take(16)
      lo = bytes.byteslice(0, 8).unpack1("Q<")
      hi = bytes.byteslice(8, 8).unpack1("q<") # high half is signed
      (hi << 64) | lo
    end

    def blob
      take(u32)
    end

    def text
      blob.force_encoding("UTF-8")
    end
  end

  # Decode one self-describing Value (§4) from the reader.
  def self.decode_value(r)
    tag = r.u8
    case tag
    when Tags::NULL then nil
    when Tags::BOOL then r.u8 != 0
    when Tags::INT then r.i64
    when Tags::FLOAT then r.f64
    when Tags::DECIMAL
      mantissa = r.i128
      scale = r.u32
      # value = mantissa / 10^scale, built exactly via BigDecimal("<mantissa>e-<scale>")
      BigDecimal("#{mantissa}e-#{scale}")
    when Tags::STRING then r.text
    when Tags::BYTES then r.blob.force_encoding("BINARY")
    when Tags::UUID then format_uuid(r.take(16))
    when Tags::TIMESTAMP
      ms = r.i64
      # preserve millisecond precision; Time in UTC
      Time.at(ms / 1000, (ms % 1000) * 1000, :usec).utc
    when Tags::ARRAY
      Array.new(r.u32) { decode_value(r) }
    when Tags::DOCUMENT
      out = {}
      r.u32.times do
        key = r.text
        out[key] = decode_value(r)
      end
      out
    else
      raise ConnectionError, "unknown value tag #{tag}"
    end
  end

  # 16 raw bytes -> canonical lowercase 8-4-4-4-12 UUID string.
  def self.format_uuid(bytes)
    hex = bytes.unpack1("H*")
    "#{hex[0, 8]}-#{hex[8, 4]}-#{hex[12, 4]}-#{hex[16, 4]}-#{hex[20, 12]}"
  end

  # ---- client-side parameter binding (§5) ----------------------------------

  # Quote a single Ruby value into a SQL literal.
  def self.quote(arg)
    case arg
    when nil
      "NULL"
    when true
      "TRUE"
    when false
      "FALSE"
    when Integer
      arg.to_s
    when Float
      raise QueryError, "cannot bind NaN/Infinity" if arg.nan? || arg.infinite?

      # round-trip-safe representation
      arg.to_s
    when BigDecimal
      arg.to_s("F")
    when String
      if arg.encoding == Encoding::BINARY
        # raw binary bytes (ASCII-8BIT) -> hex literal, mirroring Python's bytes
        "'" + arg.unpack1("H*") + "'"
      else
        # text string -> single-quoted, doubling embedded quotes
        "'" + arg.gsub("'", "''") + "'"
      end
    when Symbol
      "'" + arg.to_s.gsub("'", "''") + "'"
    when Uuid
      "'" + arg.to_s + "'"
    when Time
      time_ms(arg).to_s
    else
      raise QueryError, "cannot bind value of type #{arg.class}"
    end
  end

  # Interpolate +params+ into +sql+, replacing $1, $2, ... placeholders that
  # appear outside single-quoted string literals.
  # Rewrite pg-style +$N+ placeholders to the positional +?+ the server's
  # prepared statements use, returning [sql, params_in_wire_order]. A
  # parameter referenced twice is sent twice — +?+ is positional and cannot
  # say "the same one again". +$N+ inside a string literal is left alone.
  # Like +bind+, a parameter no placeholder references is an error: the
  # server only ever sees the referenced values, so without this check an
  # extra value (a batch row one column too long, say) would vanish silently.
  def self.to_qmark(sql, params)
    params ||= []
    out = +""
    order = []
    max_used = 0
    in_str = false
    i = 0
    n = sql.length
    while i < n
      ch = sql[i]
      if in_str
        out << ch
        if ch == "'"
          if i + 1 < n && sql[i + 1] == "'"
            out << "'"
            i += 2
            next
          end
          in_str = false
        end
        i += 1
        next
      end
      if ch == "'"
        in_str = true
        out << ch
        i += 1
        next
      end
      if ch == "$" && i + 1 < n && sql[i + 1] =~ /[0-9]/
        j = i + 1
        j += 1 while j < n && sql[j] =~ /[0-9]/
        idx = sql[(i + 1)...j].to_i
        raise QueryError, "invalid placeholder $0" if idx < 1
        raise QueryError, "placeholder $#{idx} has no parameter" if idx > params.length

        order << params[idx - 1]
        max_used = idx if idx > max_used
        out << "?"
        i = j
        next
      end
      if ch == "?" && !params.empty?
        # A `?` here would reach the server as ITS placeholder and fail late
        # with a confusing arity error; say what the driver's syntax is.
        raise QueryError, "this driver uses $1, $2, ... placeholders; '?' is not a placeholder"
      end

      out << ch
      i += 1
    end
    if params.length > max_used
      raise QueryError, "more parameters (#{params.length}) than placeholders ($#{max_used})"
    end

    [out, order]
  end

  I64_MIN = -(2**63)
  I64_MAX = 2**63 - 1
  I128_MIN = -(2**127)
  I128_MAX = 2**127 - 1
  U128_MASK = 2**128 - 1
  U64_MASK = 2**64 - 1

  # A BigDecimal as [mantissa, scale] with value = mantissa / 10^scale,
  # matching the wire codec. The scale is unsigned, so a positive exponent is
  # folded into the mantissa.
  def self.decimal_parts(d)
    raise QueryError, "cannot bind non-finite BigDecimal" if d.nan? || d.infinite?

    sign, digits, _base, exponent = d.split # value = sign * 0.<digits> * 10^exponent
    digits = digits.sub(/0+\z/, "")
    digits = "0" if digits.empty?
    mantissa = digits.to_i
    mantissa = -mantissa if sign.negative?
    scale = digits.length - exponent
    if scale.negative?
      mantissa *= 10**-scale
      scale = 0
    end
    if mantissa < I128_MIN || mantissa > I128_MAX
      raise QueryError, "BigDecimal mantissa does not fit a signed 128-bit integer"
    end

    [mantissa, scale]
  end

  # A Ruby Time as Unix milliseconds — exact (via Rational), truncated
  # towards negative infinity so that decoding gives the same millisecond.
  def self.time_ms(t)
    (t.to_r * 1000).floor
  end

  # Encode a Ruby value as a TYPED skaidb value (tag + payload), the inverse
  # of decode_value. Arrays become Array and Hashes become Document — the
  # point of the prepared path, since neither has a SQL literal form.
  def self.encode_value(v)
    case v
    when nil then [0].pack("C")
    when true then [1, 1].pack("CC")
    when false then [1, 0].pack("CC")
    when Integer
      raise QueryError, "integer #{v} does not fit a signed 64-bit Int" if v < I64_MIN || v > I64_MAX

      [2].pack("C") + [v].pack("q<")
    when Float
      raise QueryError, "cannot bind NaN/Infinity" if v.nan? || v.infinite?

      [3].pack("C") + [v].pack("E")
    when BigDecimal
      mantissa, scale = decimal_parts(v)
      m = mantissa & U128_MASK
      [4].pack("C") + [m & U64_MASK, m >> 64].pack("Q<Q<") + [scale].pack("V")
    when String
      if v.encoding == Encoding::BINARY
        # ASCII-8BIT is how Ruby says "raw bytes": bind as Bytes.
        [6].pack("C") + [v.bytesize].pack("V") + v
      else
        b = v.dup.force_encoding(Encoding::BINARY)
        [5].pack("C") + [b.bytesize].pack("V") + b
      end
    when Symbol
      encode_value(v.to_s)
    when Uuid
      [7].pack("C") + v.bytes
    when Time
      [8].pack("C") + [time_ms(v)].pack("q<")
    when Array
      out = +([9].pack("C") + [v.length].pack("V"))
      v.each { |item| out << encode_value(item) }
      out
    when Hash
      out = +([10].pack("C") + [v.length].pack("V"))
      v.each do |k, val|
        ks = k.to_s.dup.force_encoding(Encoding::BINARY)
        out << [ks.bytesize].pack("V") << ks << encode_value(val)
      end
      out
    else
      raise QueryError, "cannot bind value of type #{v.class}"
    end
  end

  def self.bind(sql, params)
    params ||= []
    out = +""
    in_str = false
    i = 0
    n = sql.length
    max_used = 0
    while i < n
      ch = sql[i]
      if in_str
        out << ch
        if ch == "'"
          if i + 1 < n && sql[i + 1] == "'"
            out << "'"
            i += 2
            next
          end
          in_str = false
        end
        i += 1
        next
      end

      if ch == "'"
        in_str = true
        out << ch
        i += 1
        next
      end

      if ch == "$" && i + 1 < n && sql[i + 1] =~ /[0-9]/
        j = i + 1
        j += 1 while j < n && sql[j] =~ /[0-9]/
        idx = sql[(i + 1)...j].to_i
        raise QueryError, "invalid placeholder $0" if idx < 1
        raise QueryError, "placeholder $#{idx} has no parameter" if idx > params.length

        out << quote(params[idx - 1])
        max_used = idx if idx > max_used
        i = j
        next
      end

      out << ch
      i += 1
    end

    if params.length > max_used
      raise QueryError, "more parameters (#{params.length}) than placeholders ($#{max_used})"
    end

    out
  end

  # ---- SCRAM-SHA-256 (§2) --------------------------------------------------

  # The SaltedPassword: PBKDF2-HMAC-SHA-256 of the UTF-8 password, 32 bytes.
  def self.salted_password(password, salt, iterations)
    OpenSSL::KDF.pbkdf2_hmac(
      password.to_s.dup.force_encoding("UTF-8"), salt: salt, iterations: iterations, length: 32, hash: "sha256"
    )
  end

  # The AuthMessage both sides sign: username, client nonce, server nonce,
  # lowercase-hex salt and decimal iteration count, joined with NUL bytes.
  def self.auth_message(username, client_nonce, server_nonce, salt, iterations)
    [username, client_nonce, server_nonce, salt.unpack1("H*"), iterations.to_s]
      .map { |part| part.to_s.dup.force_encoding("UTF-8") }
      .join("\0")
  end

  # Compute the client proof and the expected server signature.
  def self.scram(password, salt, iterations, auth_message)
    digest = OpenSSL::Digest::SHA256
    salted = salted_password(password, salt, iterations)
    client_key = OpenSSL::HMAC.digest(digest.new, salted, "Client Key")
    stored_key = OpenSSL::Digest::SHA256.digest(client_key)
    client_sig = OpenSSL::HMAC.digest(digest.new, stored_key, auth_message)
    proof = xor_bytes(client_key, client_sig)
    server_key = OpenSSL::HMAC.digest(digest.new, salted, "Server Key")
    server_sig = OpenSSL::HMAC.digest(digest.new, server_key, auth_message)
    [proof, server_sig]
  end

  def self.xor_bytes(a, b)
    a.bytes.zip(b.bytes).map { |x, y| x ^ y }.pack("C*")
  end

  # Constant-time comparison for the server signature.
  def self.secure_compare(a, b)
    return false unless a.bytesize == b.bytesize

    res = 0
    a.bytes.zip(b.bytes) { |x, y| res |= x ^ y }
    res.zero?
  end

  # encode a string field: u32 LE length + UTF-8 bytes
  def self.enc_str(str)
    b = str.to_s.dup.force_encoding("UTF-8")
    bytes = b.bytesize
    [bytes].pack("V") + b.b
  end

  # AuthStart for the certificate login (mechanism EXTERNAL): username (may
  # be empty), an empty client nonce, mechanism byte 2.
  def self.certificate_auth_start(user)
    [10].pack("C") + enc_str(user) + enc_str("") + [AuthMechanism::WIRE[AuthMechanism::CERTIFICATE]].pack("C")
  end

  # Check the AuthOutcome that answers a certificate AuthStart: returns on
  # Ok (the signature is deliberately not checked), raises ConnectionError
  # with the server's reason on Denied.
  def self.parse_certificate_outcome(payload)
    r = Reader.new(payload)
    raise ConnectionError, "bad handshake outcome" unless r.u8 == 13
    raise ConnectionError, "authentication denied: #{r.text}" unless r.u8 == 1

    nil
  end

  # ---- Result --------------------------------------------------------------

  # A query result, shaped like +PG::Result+. Enumerable over row Hashes
  # (String column-name keys); also exposes positional +rows+, +fields+,
  # +ntuples+ and +cmd_tuples+.
  class Result
    include Enumerable

    # @return [Array<String>] column names, in order
    attr_reader :fields
    # @return [Array<Array>] rows as arrays of values
    attr_reader :rows
    # @return [Integer] number of rows affected by a mutation (0 otherwise)
    attr_reader :cmd_tuples
    # @return [Array<Result>] every result set of a multi-set reply (a CALL
    #   whose body EMITted), in order; this Result is the LAST of them.
    #   Empty for an ordinary single-set reply.
    attr_reader :result_sets
    # @return [Symbol] what the server answered: +:rows+ (a result set, or
    #   several — see +result_sets+), +:mutation+ (an affected-row count in
    #   +cmd_tuples+), +:ddl+ (a bare acknowledgement: no rows, no count), or
    #   +:stream+ (returned by Connection#stream once every row was yielded:
    #   +fields+ holds the column names, +rows+ is empty).
    attr_reader :kind

    def initialize(fields:, rows:, cmd_tuples: 0, result_sets: [], kind: :rows)
      @kind = kind
      @result_sets = result_sets
      @fields = fields
      @rows = rows
      @cmd_tuples = cmd_tuples
    end

    # pg alias for the column names.
    alias columns fields

    # @return [Integer] number of result rows
    def ntuples
      @rows.length
    end
    alias num_tuples ntuples

    # @return [Integer] number of columns
    def nfields
      @fields.length
    end
    alias num_fields nfields

    # Yield each row as a Hash keyed by column name (String keys).
    def each
      return enum_for(:each) unless block_given?

      @rows.each do |row|
        h = {}
        @fields.each_with_index { |name, idx| h[name] = row[idx] }
        yield h
      end
      self
    end

    # Row +i+ as a Hash keyed by column name.
    def [](i)
      row = @rows[i]
      return nil if row.nil?

      h = {}
      @fields.each_with_index { |name, idx| h[name] = row[idx] }
      h
    end

    # A single field value by row index and column (name or index).
    def getvalue(row, col)
      r = @rows[row]
      return nil if r.nil?

      col = @fields.index(col) if col.is_a?(String)
      col.nil? ? nil : r[col]
    end

    # All rows as Hashes.
    def values
      to_a
    end
  end

  # ---- Connection ----------------------------------------------------------

  @nonce_counter = 0
  @nonce_mutex = Mutex.new

  # Internal: a process-wide monotonic counter for client nonces.
  def self.next_nonce_id
    @nonce_mutex.synchronize { @nonce_counter += 1 }
  end

  @stream_locks = {}.compare_by_identity

  # Internal: the locks of the connections that have a stream in flight,
  # held here from the stream's first row frame to its end.
  #
  # A stream read by external iteration (e = conn.stream(sql); e.next) runs
  # in the Enumerator's Fiber, inside the connection's lock. Dropped
  # half-read, that Fiber never runs again: it is collected still owning
  # the lock. Ruby (3.3.8 measured) does not survive the lock then being
  # freed AFTER the Fiber that owns it — a segfault or an abort at that
  # collection or at exit, or a spin at exit. A lock that is referenced from
  # here is not freed while the process runs, and at exit the interpreter
  # releases a thread's locks before it frees anything. So the lock of an
  # abandoned stream stays here for good: one small object per stream left
  # that way, in exchange for the process.
  def self.keep_stream_lock(lock)
    @nonce_mutex.synchronize { @stream_locks[lock] = true }
  end

  # Internal: the stream ended (its ensure ran): its lock is the
  # connection's own again.
  def self.release_stream_lock(lock)
    @nonce_mutex.synchronize { @stream_locks.delete(lock) }
  end

  @dial_counter = 0

  # Internal: a process-wide number for each socket a connection dials. It
  # is the upper half of the prepared-statement ids that socket's
  # connection hands out, so an id says which socket issued it.
  def self.next_dial_serial
    @nonce_mutex.synchronize { @dial_counter += 1 }
  end

  # A connection to one skaidb node. Modelled on +PG::Connection+.
  class Connection
    # @return [Boolean] whether the connection has been closed
    attr_reader :closed
    # @return [String, nil] the member this connection reached, as the
    #   "host:port" it dialed (nil until it connects)
    attr_reader :endpoint
    # Internal, for Pool: the pool told of this connection's round trips,
    # transport failures and writes, and asked for the dial order when it
    # re-dials (nil outside a pool); the member the pool counts it against;
    # the affinity key it was checked out under; whether it is checked out.
    attr_accessor :observer, :pool_member, :pool_affinity, :pool_out

    # +endpoints+ and +observer+ are internal, for Pool: an explicit dial
    # order of [host, port] pairs (no shuffle) and the pool that owns the
    # connection.
    def initialize(host:, port:, user:, password:, consistency:, timeout:,
                   database: nil, tls: false, tls_ca: nil, tls_insecure: false,
                   tls_server_name: "skaidb", seeds: nil, tls_client_cert: nil,
                   tls_client_key: nil, auth_mechanism: :scram, endpoints: nil,
                   observer: nil)
      @observer = observer
      @endpoint = nil
      @pool_member = nil
      @pool_affinity = nil
      @pool_out = false
      @consistency = Consistency.resolve(consistency)
      @auth_mechanism = AuthMechanism.resolve(auth_mechanism)
      if tls_client_cert.to_s.empty? != tls_client_key.to_s.empty?
        raise Error, "tls_client_cert and tls_client_key go together"
      end
      if @auth_mechanism == AuthMechanism::CERTIFICATE && (!tls || tls_client_cert.to_s.empty?)
        raise Error, "certificate authentication needs TLS with a client certificate " \
                     "(tls_client_cert: and tls_client_key:)"
      end
      @mutex = Mutex.new
      # Assigned before the first dial reads it: a dial whose first endpoint
      # does not connect closes "the socket" it never had.
      @sock = nil
      @closed = false
      # Transport died, and its socket is closed (see mark_broken!); the next
      # statement re-dials (see ensure_live!).
      @broken = false
      # A stream is in flight, so the socket sits mid-reply (see stream), and
      # the Fiber it runs in: the transaction helper unwinds a stream its
      # block left open (see abandon_open_stream).
      @streaming = false
      @stream_fiber = nil
      # The transaction helper is between its BEGIN and its COMMIT/ROLLBACK,
      # so a lost socket must not be re-dialled (see ensure_live!).
      @in_transaction = false
      # A transaction is open on this session: the server accepted a BEGIN,
      # the helper's or one the application sent itself, and no COMMIT or
      # ROLLBACK has ended it (see following). A lost socket is not
      # re-dialled under it either.
      @transaction = false
      # Statements prepared on this socket, SQL => [id, nparams]: the ones
      # the driver prepared for exec_params / exec_batch, least recently used
      # first, and the ones prepare_server handed to the application (see
      # prepare_cached).
      @prepared = {}
      @held = {}
      # Every id prepare_server has handed out => its SQL, kept across
      # re-dials: exec_prepared prepares the statement again when the id is
      # from a socket this connection has since replaced.
      @handles = {}
      @serial = 0
      @last_prepare_error = nil
      # The session database, as the USE target every dial re-enters: the one
      # the connection was opened in (+database:+), and the one it is in now
      # — a USE statement the server accepted moves it (see following).
      @dial_use = database.to_s.empty? ? nil : %("#{database.to_s.gsub('"', '""')}")
      @session_use = @dial_use
      # The session's settings, as the statements every dial sends again
      # after the database: the last SET CONSISTENCY, the last SET SCAN
      # BUDGET and the last SET SEARCH WAIT ON the server accepted, nil when
      # none is in force (never set, or cleared with DEFAULT — or, for the
      # search wait, OFF). They live on the server's session like the
      # database does: a new connection starts without them.
      @session_consistency = nil
      @session_scan_budget = nil
      @session_search_wait = nil
      # The socket was dialled for a USE statement, without entering the
      # noted database first (see restore_session): until that USE is
      # accepted its session is in the default database, not in the one
      # the notes name, and carries nothing but a USE.
      @unentered = false
      # Retained so a reconnect repeats the original connect exactly.
      @dial_args = { host: host, port: port, user: user, password: password,
                     timeout: timeout, database: database, tls: tls, tls_ca: tls_ca,
                     tls_insecure: tls_insecure, tls_server_name: tls_server_name,
                     seeds: seeds, tls_client_cert: tls_client_cert,
                     tls_client_key: tls_client_key, endpoints: endpoints }
      # A first dial that does not finish — the database refused after the
      # handshake, or the connect cut short — raises out of here, and the
      # caller gets no connection to close. Its socket is closed now: left
      # to the collector, the server would hold the session until then.
      dialled = false
      begin
        dial!
        dialled = true
      ensure
        mark_broken! unless dialled
      end
    end

    # Connect, authenticate and restore the session. Used for the first
    # connect and for every reconnect, so a recovered connection is
    # indistinguishable from a fresh one. +enter+ is false for the one dial
    # that does not enter the session database: the re-dial a USE statement
    # causes (see restore_session).
    def dial!(enter: true)
      @serial = Skaidb.next_dial_serial
      host = @dial_args[:host]
      port = @dial_args[:port]
      user = @dial_args[:user]
      password = @dial_args[:password]
      timeout = @dial_args[:timeout]
      tls = @dial_args[:tls]
      tls_ca = @dial_args[:tls_ca]
      tls_insecure = @dial_args[:tls_insecure]
      tls_server_name = @dial_args[:tls_server_name]
      seeds = @dial_args[:seeds]
      # Seeds: try each until one connects AND authenticates — a node that
      # accepts TCP while unhealthy must not swallow the attempt. skaidb is
      # leaderless, so any node serves; the order is shuffled so many
      # clients spread instead of stampeding the first entry. A pooled
      # connection dials in the pool's order instead: the member the pool
      # picked first, and on a re-dial the usable members with the one it
      # lost last.
      endpoints = if @observer && @endpoint
                    @observer.dial_order(@endpoint)
                  elsif @dial_args[:endpoints]
                    @dial_args[:endpoints]
                  else
                    (seeds && !seeds.empty? ? seeds : ["#{host}:#{port}"]).map do |sd|
                      Skaidb.parse_endpoint(sd, port)
                    end.shuffle
                  end
      last = nil
      endpoints.each do |(h, prt)|
        begin
          @sock = Socket.tcp(h, prt, connect_timeout: timeout)
          @sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
          if tls
            @sock = tls_wrap(@sock, tls_ca, tls_insecure, tls_server_name,
                             @dial_args[:tls_client_cert], @dial_args[:tls_client_key])
          end
          if @auth_mechanism == AuthMechanism::CERTIFICATE
            handshake_certificate(user.to_s)
          else
            handshake(user.to_s, password.to_s)
          end
          @endpoint = "#{h}:#{prt}"
          # A handshake that failed on an endpoint tried before this one
          # marked the connection broken where its read or write failed.
          # That was said of a socket that is gone; this one answered.
          @broken = false
          last = nil
          break
        rescue StandardError => e
          last = e
          @observer.note_failure("#{h}:#{prt}") if @observer && Skaidb.member_fault?(e)
          begin
            @sock&.close
          rescue StandardError
            nil
          end
          @sock = nil
        end
      end
      if last
        # Not closed: this is also how a re-dial fails while the members are
        # down, and the next statement dials again (see ensure_live!).
        raise ConnectionError,
              "no reachable endpoint in #{endpoints.map { |(h, q)| "#{h}:#{q}" }.join(', ')}: #{last.message}"
      end
      send_hello
      restore_session(enter)
    end

    # What a session is besides its socket, put back on a new one before
    # anything else is sent: the database the session was last in, then the
    # consistency override, then the scan budget, then the search wait —
    # each only when one is noted (see following). A new connection starts
    # in the default database with none of these settings, so without this
    # the statement that follows a member's restart would read another
    # database's table of the same name, at the request's own consistency,
    # with the scan limit the application had set silently gone, and a
    # write would answer before its rows were searchable.
    #
    # If the server refuses one of them the dial has failed, and its error
    # is the statement's: nothing runs in another database, or under other
    # settings than the application set.
    #
    # With one exception. When the statement that caused the re-dial is
    # itself a USE (+enter_database+ false), the database it leaves is not
    # entered first. That database may be gone — dropped while the
    # connection was down — and every statement then fails at this USE, as
    # it must; a USE of another database is the application's way out, and
    # must not fail at it too. The settings are put back, the USE is sent,
    # and its answer decides the session database as usual (see following).
    def restore_session(enter_database)
      @unentered = !enter_database && !@session_use.nil?
      session_statement("USE #{@session_use}") if @session_use && enter_database
      session_statement(@session_consistency) if @session_consistency
      session_statement(@session_scan_budget) if @session_scan_budget
      session_statement(@session_search_wait) if @session_search_wait
    end

    # One statement of a dial's own, on the socket just dialled: sent as it
    # is, with nothing looked at before it and nothing noted after it.
    def session_statement(sql)
      sql_bytes = sql.dup.force_encoding("UTF-8").b
      parse_response(request([1, @consistency].pack("CC") + [sql_bytes.bytesize].pack("V") + sql_bytes))
    end

    # Best-effort self-identification: fills the server's +drivers+ table
    # client_name/client_version. An old server answers the unknown opcode
    # with an error frame, which is ignored — identity is telemetry, never
    # load-bearing.
    def send_hello
      name = "ruby"
      ver = Skaidb::VERSION # the package version, never a literal
      req = [8].pack("C") + [name.bytesize].pack("V") + name +
            [ver.bytesize].pack("V") + ver
      write_frame(req)
      read_frame
    rescue StandardError
      nil
    end

    # Upgrade a connected socket to TLS. A server with client_tls = required
    # refuses plaintext outright, so without this such a cluster is simply
    # unreachable. +tls_server_name+ must match a SAN on the server
    # certificate — skaidb's own certs carry DNS:skaidb, which is usually NOT
    # the address dialled.
    #
    # +client_cert+ / +client_key+ (PEM files) present a client certificate in
    # the TLS handshake: the credential of the certificate login, and what a
    # server that verifies client certificates asks for.
    def tls_wrap(sock, ca_file, insecure, server_name, client_cert = nil, client_key = nil)
      ctx = OpenSSL::SSL::SSLContext.new
      if client_cert && !client_cert.to_s.empty?
        ctx.cert = OpenSSL::X509::Certificate.new(File.read(client_cert))
        ctx.key = OpenSSL::PKey.read(File.read(client_key))
      end
      if insecure
        # Encrypts, but authenticates nothing: a man in the middle can present
        # any certificate. Development only.
        ctx.verify_mode = OpenSSL::SSL::VERIFY_NONE
      else
        ctx.verify_mode = OpenSSL::SSL::VERIFY_PEER
        ctx.cert_store = OpenSSL::X509::Store.new.tap do |store|
          ca_file && !ca_file.empty? ? store.add_file(ca_file) : store.set_default_paths
        end
      end
      ssl = OpenSSL::SSL::SSLSocket.new(sock, ctx)
      ssl.hostname = server_name          # SNI
      ssl.sync_close = true
      ssl.connect
      ssl.post_connection_check(server_name) unless insecure
      ssl
    end

    # Current default consistency level (0/1/2).
    attr_reader :consistency

    # Override the default consistency level for subsequent queries.
    def consistency=(value)
      @consistency = Consistency.resolve(value)
    end

    # Turn the session's search wait on or off: sends +SET SEARCH WAIT ON+
    # when +on+ is truthy, +SET SEARCH WAIT DEFAULT+ otherwise. With it on,
    # this connection's INSERT, UPDATE and DELETE outside a transaction
    # answer only once their rows are searchable (up to the statement
    # timeout); a write whose wait fell short raises QueryError ("search
    # wait not met: the write is applied, …") — the write is applied. It
    # has no effect inside a transaction. This method and the statement are
    # one setting: either one replaces the other, and a re-dial sends the
    # one in force again.
    # @return [Result]
    def set_search_wait(on) # rubocop:disable Naming/AccessorMethodName
      exec(on ? "SET SEARCH WAIT ON" : "SET SEARCH WAIT DEFAULT")
    end

    # Execute a statement with no parameters.
    # @return [Result]
    def exec(sql)
      run(sql.to_s, @consistency)
    end
    alias query exec

    # Execute a statement, interpolating +params+ at +$1+, +$2+, ... .
    # @param params [Array] positional parameters
    # @return [Result]
    def exec_params(sql, params = [], consistency: nil)
      level = consistency.nil? ? @consistency : Consistency.resolve(consistency)
      params ||= []
      unless params.empty?
        # Server-side prepare so parameters travel as TYPED values; arrays
        # and Hashes have no SQL literal form. $N is rewritten to the
        # positional ? the server expects.
        qsql, order = Skaidb.to_qmark(sql.to_s, params)
        prep = prepare_cached(qsql)
        unless prep.nil?
          id, nparams = prep
          if nparams != order.length
            raise QueryError, "statement expects #{nparams} parameters, got #{order.length}"
          end

          res = exec_prepared(id, order, level)
          note_statement(sql)
          return res
        end
      end
      text = begin
        Skaidb.bind(sql.to_s, params)
      rescue QueryError => e
        # The text path cannot carry this value (an Array, a Hash, ...), so
        # the interesting error is the server's reason for refusing to
        # prepare — usually a SQL mistake — not the fallback's limitation.
        raise QueryError, "#{e.message}; the server would not prepare the statement: #{@last_prepare_error}" if @last_prepare_error

        raise
      end
      run(text, level)
    end

    # Execute +sql+ once per row in ONE round-trip. Rows autocommit
    # individually: a failure names the row and earlier rows stay applied,
    # so the statement must be idempotent. Returns total affected rows.
    def exec_batch(sql, rows, consistency: nil)
      return 0 if rows.nil? || rows.empty?

      level = consistency.nil? ? @consistency : Consistency.resolve(consistency)
      qsql, = Skaidb.to_qmark(sql.to_s, rows.first)
      prep = prepare_cached(qsql)
      raise QueryError, "statement cannot be prepared, so it cannot be batched" if prep.nil?

      id, nparams = prep
      ordered = rows.map { |r| Skaidb.to_qmark(sql.to_s, r)[1] }
      ordered.each do |r|
        raise QueryError, "batch row expects #{nparams} parameters, got #{r.length}" if r.length != nparams
      end
      raise ConnectionError, "connection is closed" if @closed

      req = +([7, level].pack("CC") + [id & WIRE_ID].pack("V") + [ordered.length].pack("V"))
      ordered.each do |r|
        req << [r.length].pack("v")
        r.each do |v|
          b = Skaidb.encode_value(v)
          req << [b.bytesize].pack("V") << b
        end
      end
      reader = request(req)
      n = parse_response(reader).cmd_tuples
      note_statement(sql)
      n
    end

    # Run the block inside a transaction on this connection and return the
    # block's value: +begin+, the block (handed the connection), COMMIT.
    #
    #   conn.transaction do |c|
    #     c.exec_params("UPDATE accounts SET balance = balance - $1 WHERE id = $2", [10, 1])
    #     c.exec_params("UPDATE accounts SET balance = balance + $1 WHERE id = $2", [10, 2])
    #   end
    #
    # A COMMIT the server refuses with TransactionConflict (another writer
    # changed a row the transaction writes; nothing was applied) starts the
    # whole thing again from +begin+ — up to +attempts+ runs in all, with no
    # pause between them: the other writer has already finished, and the next
    # run reads the rows as they are now. So the block may run MORE THAN
    # ONCE: it must be safe to repeat, and should do nothing outside the
    # database that a repeat would do twice. The conflict of the last attempt
    # is raised.
    #
    # +begin+ is the opening statement, sent as given: "BEGIN" on a
    # standalone server, "BEGIN ATOMIC" or "BEGIN ATOMIC PARTITION (col =
    # lit)" on a cluster.
    #
    # - +begin+ refused: its error is raised, the block never runs and
    #   nothing else is sent (the block's statements would autocommit one by
    #   one).
    # - The block does not run to its end — an exception of any class,
    #   +break+, +throw+ or a +return+ out of it: ROLLBACK is sent, and what
    #   the block was leaving with carries on unchanged whatever the ROLLBACK
    #   itself answers. Nothing is retried, a TransactionConflict raised in
    #   the block included.
    # - Any other COMMIT error is raised as it is. A failed COMMIT has ended
    #   the transaction, so no ROLLBACK follows and nothing is retried.
    # - A transport failure is the usual ConnectionError and is not retried.
    #   The transaction lived on the socket that died, so until the helper
    #   returns the connection does not re-dial: no ROLLBACK is sent, and a
    #   statement the block still runs after rescuing the failure raises
    #   ConnectionError instead of autocommitting on a new session. The same
    #   goes for a block cut short in the middle of a round trip (an
    #   Interrupt, a Timeout): the reply is still on its way, so nothing more
    #   is written to that socket. Either way the socket is closed at once,
    #   and the server drops the transaction with it.
    # - Such an exception can also land between two statements — just after
    #   the opening statement's reply, or with the block done and COMMIT not
    #   yet written — where no round trip is under way. The helper is never
    #   left with a transaction open on a usable connection: unless the
    #   server has answered a ROLLBACK or the COMMIT, the socket is closed,
    #   the server drops the transaction with it, and the next statement
    #   re-dials.
    # - A stream the block leaves open — an Enumerator from +stream+ advanced
    #   with +next+ or +peek+ and not read to its end — sits in the middle of
    #   its reply, so neither COMMIT nor ROLLBACK can be sent. The socket is
    #   closed instead and the server drops the transaction with it:
    #   ConnectionError is raised, unless the block was itself leaving with
    #   an exception, +break+ or +throw+, which carries on. The stream is
    #   ended with it, so the connection is what it is after any lost
    #   connection (the next statement re-dials), and the Enumerator starts
    #   its statement again if it is advanced again. Read a stream to its
    #   end, or give +stream+ a block, before the transaction's block
    #   returns.
    #
    # The whole transaction runs on this one connection, so no other thread
    # may use it meanwhile. +attempts+ below 1, or no block, is an
    # ArgumentError raised before anything is sent.
    def transaction(attempts: 3, begin: "BEGIN")
      opening = binding.local_variable_get(:begin) # +begin+ is a keyword, so the local has no other name
      Skaidb.check_transaction_arguments(attempts, block_given?)

      enclosing = @in_transaction
      # A transaction already noted on this session when the helper is
      # called (a hand-written BEGIN, an enclosing helper's): the helper's
      # own BEGIN and COMMIT are noted like any other, and whatever way it
      # is left, the note is back to this one — a helper that lost its
      # connection has reported that, and leaves nothing for the
      # application to end.
      outer = @transaction
      attempt = 0
      # Whether the transaction is over, by what the server answered: the
      # opening statement refused, a ROLLBACK or the COMMIT answered. False
      # from the moment the opening statement is handed over, and whenever
      # the helper is left with it still false the session goes (see the
      # ensure). Most ways out with it false have lost the socket already;
      # the one that has not is an exception no statement raised — a
      # Timeout, an Interrupt — that lands between two statements: just
      # after the opening statement's reply, or with the block done and
      # COMMIT not yet written. No round trip is under way there, so the
      # connection is in order, and the server holds a transaction that
      # nothing will end: left usable, the connection would run its next
      # statements inside it, uncommitted.
      over = true
      begin
        attempt += 1
        committing = false
        over = false
        begin
          exec(opening)
        rescue QueryError
          over = true # refused — or a re-dial's own statement was: nothing is open
          raise
        end
        @in_transaction = true
        finished = false
        begin
          value = yield self
          finished = true
        ensure
          abandoned = abandon_open_stream
          over = true if !finished && rollback_quietly
        end
        if abandoned
          raise ConnectionError, "a stream opened inside the transaction was left open, so COMMIT could not " \
                                 "be sent: its session was dropped and nothing was committed"
        end
        committing = true
        begin
          exec("COMMIT")
        rescue QueryError
          over = true # a COMMIT the server refuses has ended the transaction
          raise
        end
        over = true
        value
      rescue TransactionConflict
        # Only a refused COMMIT is run again; a conflict the block raised
        # was rolled back above, and one from +begin+ opened nothing.
        raise unless committing && attempt < attempts

        @in_transaction = enclosing
        retry
      ensure
        @in_transaction = enclosing
        # Not known to be over: the socket is closed, and the server drops
        # the transaction with the session. (Not a ROLLBACK from here: what
        # is unwinding may be a timeout, and whether the opening statement
        # was sent at all is not known.)
        mark_broken! unless over
        @transaction = outer
      end
    end

    # Stream a result set: yields one row Hash at a time while holding a
    # single chunk, instead of buffering the whole result. For exports and
    # large scans.
    #
    #   conn.stream("SELECT ...") { |row| puts row["id"] }
    #   conn.stream("SELECT id, ts FROM events WHERE ts >= $1 AND ts < $2", [from, to]) { |row| ... }
    #
    # +params+ bind +$1+, +$2+, ... exactly as +exec_params+ binds them —
    # typed, the same values accepted (Arrays, Hashes, Times, ...), the same
    # placeholder checks — and travel in OP_QUERY_STREAM_PARAMS, which needs
    # a server >= 0.330: an older one answers QueryError "server does not
    # support parameterised streaming (skaidb >= 0.330): ..." and the
    # connection stays usable. Unlike +exec_params+ there is no client-side
    # text fallback. Without parameters (+nil+ or +[]+) the request is the
    # original OP_QUERY_STREAM with the SQL untouched, so a parameterless
    # stream works against every server.
    #
    # The protocol forbids any other request on the connection until the
    # stream ends, so the whole exchange runs under the connection mutex
    # instead of one lock per frame: a statement from another thread WAITS
    # for the stream rather than interleaving frames with it.
    #
    # Leaving the block early — +break+, +return+ or an exception — unwinds
    # through the ensure below, which drains whatever the server is still
    # sending so the connection sits at a request boundary again. When it
    # cannot (dead socket, a frame that makes no sense mid-stream) the
    # connection is marked broken instead, so +usable?+ turns false and Pool
    # drops it rather than handing out a desynced socket. So it is when the
    # stream is cut short while it waits for a frame (Timeout.timeout, an
    # Interrupt, Thread#kill): nothing is drained, and the exception
    # propagates at once.
    #
    # Draining is not free and there is no cancel opcode: breaking out of a
    # million-row scan still transfers the rest of it before the connection
    # is usable again. If you only want the first few rows, say so in SQL
    # (+LIMIT+) rather than by abandoning the stream.
    #
    # With no block this returns an Enumerator. +each+, +map+, +take+ and the
    # rest of Enumerable are safe — they unwind through the ensure. External
    # iteration (+next+, +peek+) is NOT: it runs the stream inside the
    # Enumerator's Fiber, and a Fiber abandoned part-way is collected without
    # running any ensure, so nothing drains and the mutex is never released.
    # Such a connection stays marked busy on purpose (+usable?+ is false for
    # the whole stream), which is what keeps it out of the pool. Iterate with
    # a block or +each+ if you mean to reuse the connection.
    #
    # With a block it returns a Result once the stream ends: for a row stream
    # +kind+ is +:stream+ and +fields+ holds the column names (known even when
    # no row arrived) while +rows+ stays empty — the rows went to the block;
    # a statement that produces no rows returns its ordinary +:mutation+ or
    # +:ddl+ Result without yielding. A CALL whose body EMITs result sets is
    # answered with all of them in one frame, streamed or not: the block
    # receives the rows exec's Result would yield (the call's final result,
    # the LAST set) and the return value is that same +:rows+ Result, every
    # set under +result_sets+ — with nothing left in flight, so the block may
    # use the connection.
    def stream(sql, params = [], consistency: nil)
      return enum_for(:stream, sql, params, consistency: consistency) unless block_given?
      raise ConnectionError, "connection is closed" if @closed

      level = consistency.nil? ? @consistency : Consistency.resolve(consistency)
      params ||= []
      unless params.is_a?(Array)
        raise ArgumentError, "stream params must be an Array, got #{params.class} " \
                             "(the consistency is a keyword: stream(sql, consistency: :one))"
      end
      # Built before anything touches the socket, so a parameter that cannot
      # be bound is refused without a round trip (or a re-dial).
      req = stream_request(sql, params, level)
      # A statement that changes the session (USE, SET CONSISTENCY, SET
      # SCAN BUDGET, SET SEARCH WAIT, BEGIN, COMMIT, ROLLBACK) is followed
      # here as it is from exec. One with parameters is none.
      change = params.empty? ? session_change(sql.to_s) : nil
      ended = end_lost_transaction(change)
      return ended if ended

      ensure_live!(entering: !change.nil? && change[0] == :use)

      live = false
      summary = nil
      sets = nil
      plain = nil # the Result of a statement that answered with no rows to stream
      # Whether the reply is accounted for: read to its end (a reply of one
      # frame), or in the hands of the row loop below, whose ensure drains
      # it or retires the socket. Leaving before that — an Interrupt or a
      # Timeout that lands between the header frame and the loop — would
      # leave the rest of a row stream on a connection that looks idle, for
      # the next statement to read as its reply. So the connection is
      # marked broken on every way out that has not placed the reply.
      placed = false
      following(change) do
        @mutex.synchronize do
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          begin
            r = Reader.new(round_trip(req))
          rescue ConnectionError
            observe_failure
            raise
          end
          @observer&.note_round_trip(self, Process.clock_gettime(Process::CLOCK_MONOTONIC) - started)
          tag = reading_reply { r.u8 }
          placed = tag != 5 # every other reply is this one frame (an unknown one is retired below)
          note_statement(sql) unless tag == 3
          case tag
          when 3
            msg = reading_reply { r.text }
            if msg.include?("unknown opcode")
              what = params.empty? ? "streaming" : "parameterised streaming (skaidb >= 0.330)"
              raise QueryError, "server does not support #{what}: #{msg}"
            end
            raise Skaidb.statement_error(msg)
          when 1
            affected = reading_reply { r.u64 }
            plain = Result.new(fields: [], rows: [], cmd_tuples: affected, kind: :mutation) # not row-producing
          when 2
            plain = Result.new(fields: [], rows: [], cmd_tuples: 0, kind: :ddl)
          when 8
            # ResultSets: a CALL whose body EMITted is answered with every set
            # in ONE frame, streamed or not — the frame exec receives, decoded
            # by the same code. Nothing follows it, so the rows are yielded
            # below, with the connection free.
            sets = reading_reply { parse_result_sets(r) }
          when 5
            # The server has already committed to a row stream, so from here
            # the socket carries frames this call owns — mark it BEFORE
            # parsing the header, not after. `Reader#take` raises on a
            # truncated or absurd column count, and a raise between the
            # commitment and the flag skips the drain entirely: nothing sets
            # `@broken`, `usable?` stays true, and the pool files a socket
            # parked mid-reply back for the next caller, who reads a leftover
            # chunk and gets "unknown response tag 6". That is the very
            # desync the ensure below exists to prevent.
            live = true
            reading = false
            begin
              # Inside the begin, flags and header alike: from its first line
              # the ensure below answers for the socket (+placed+), and a
              # header that cannot be read leaves through it like every other
              # way out of the stream.
              placed = true
              @streaming = true
              @stream_fiber = Fiber.current
              Skaidb.keep_stream_lock(@mutex)
              cols = reading_reply { Array.new(r.u32) { r.text } }
              summary = Result.new(fields: cols, rows: [], cmd_tuples: 0, kind: :stream)
              while live
                reading = true
                frame = read_frame
                reading = false
                fr = Reader.new(frame)
                case reading_reply { fr.u8 }
                when 6
                  reading_reply { fr.u32 }.times do
                    cells = reading_reply { Array.new(fr.u32) { Skaidb.decode_value(Reader.new(fr.blob)) } }
                    yield cols.zip(cells).to_h
                  end
                when 7
                  live = false
                when 3
                  msg = reading_reply { fr.text }
                  live = false
                  raise Skaidb.statement_error(msg)
                else
                  # Mid-stream the server sends only RowsChunk, RowsEnd or Error.
                  # Anything else means we no longer know where the reply ends, so
                  # there is no draining back to a request boundary: retire it.
                  live = false
                  mark_broken!
                  raise QueryError, "unexpected frame in stream"
                end
              end
            ensure
              begin
                if reading
                  # Left while a frame was being read — the transport failed,
                  # or a Timeout, an Interrupt or Thread#kill cut the read
                  # short. The socket is not at a frame boundary (part of that
                  # frame may be consumed), so there is nothing to drain from;
                  # and draining would hold back the exception until the
                  # server had sent the rest of the stream, which a stalled
                  # server never does.
                  mark_broken!
                elsif live && !@broken
                  # (A frame that could not be read has retired the socket
                  # already: there is no drain after it.)
                  drain_stream!
                end
              ensure
                # Cleared last: until this point the connection is mid-reply,
                # and a caller who never unwinds here (an abandoned Enumerator
                # Fiber) leaves it set, so usable? keeps reporting the truth.
                # In an ensure of its own: a drain that is itself cut short
                # has retired the socket, and the connection the next
                # statement re-dials is not in the middle of any stream.
                @streaming = false
                @stream_fiber = nil
                Skaidb.release_stream_lock(@mutex)
              end
            end
          else
            # Not a reply to a stream request: whether more frames follow it,
            # and how many, cannot be told.
            mark_broken!
            raise QueryError, "unexpected response tag #{tag} to stream request"
          end
        ensure
          mark_broken! unless placed
        end
      end
      return plain if plain

      if sets
        # What exec's Result yields (the call's final result, the LAST set),
        # and that same Result back, every set under +result_sets+.
        sets.each { |row| yield row }
        return sets
      end
      summary
    end

    # Prepare +sql+ on the SERVER, returning [id, nparams], or nil when the
    # server declines the statement kind (DDL, session statements). The id is
    # the caller's to keep for exec_prepared: the driver's cache never closes
    # a statement handed out here (exec_params and exec_batch with the same
    # SQL use it too). A server whose statement table is full refuses with
    # QueryError.
    def prepare_server(sql)
      prepare_cached(sql, hold: true)
    end

    # The server holds at most 256 prepared statements per connection
    # (PROTOCOL.md §3.3). The driver keeps under it with room to spare.
    PREPARED_LIMIT = 240
    private_constant :PREPARED_LIMIT

    # The lower half of an id is the server's statement number, the upper
    # half the socket that issued it (see Skaidb.next_dial_serial).
    WIRE_ID = 0xFFFF_FFFF
    private_constant :WIRE_ID

    # Execute a prepared statement with TYPED parameters, by the id
    # prepare_server returned. An id is a number on the socket that issued
    # it; on another socket the same number is unknown, or names a different
    # statement prepared there since. So an id from a socket this connection
    # has since replaced is not sent: its statement is prepared again on the
    # current socket first (a broken connection re-dials for it, as for any
    # statement). An id another connection issued is refused with QueryError.
    def exec_prepared(id, params, consistency)
      raise ConnectionError, "connection is closed" if @closed

      id = current_id(id)
      req = +([3, consistency].pack("CC") + [id & WIRE_ID].pack("V") + [params.length].pack("v"))
      params.each do |p|
        v = Skaidb.encode_value(p)
        req << [v.bytesize].pack("V") << v
      end
      reader = request(req)
      parse_response(reader)
    end

    # Yield a stream's events as they arrive, forever.
    #
    # A dependency-free helper over the stream's log: pages it with the
    # keyset cursor and yields each event as a Hash (id, op, k, ts, doc).
    # +id+ is the position — keep the last one and pass it as +after+ to
    # resume exactly where you stopped, across restarts.
    #
    # This polls; for push delivery subscribe to $stream/<db>/<name> with any
    # MQTT client instead. The events are identical.
    #
    #   conn.subscribe("big_orders") { |ev| handle(ev["doc"]) }
    def subscribe(stream, after: nil, poll: 0.5)
      log = "_stream_#{stream}"
      cur = after
      loop do
        res = if cur.nil?
                exec("SELECT id, op, k, ts, doc FROM #{log} ORDER BY id LIMIT 500")
              else
                exec_params(
                  "SELECT id, op, k, ts, doc FROM #{log} WHERE id > $1 ORDER BY id LIMIT 500",
                  [cur]
                )
              end
        rows = res.to_a
        rows.each do |row|
          cur = row["id"]
          yield row
        end
        sleep(poll) if rows.empty?
      end
    end

    # False once closed, once a transport error broke the socket, or while a
    # stream is in flight — mid-stream the socket is parked in the middle of a
    # reply, and a stream abandoned without unwinding never clears the flag, so
    # this is what stops Pool checking a desynced connection back in.
    def usable?
      !@closed && !@broken && !@streaming
    end

    # Close the connection. Idempotent.
    def close
      return if @closed

      @closed = true
      begin
        @sock&.close
      rescue StandardError
        # ignore — socket already gone
      end
      # Closed while checked out instead of returned: the pool stops
      # counting it against its member.
      @observer.note_closed(self) if @observer && @pool_out
      nil
    end

    def finished?
      @closed
    end

    # Whether this connection was lost while it sat idle: the peer has closed
    # it, reset it, or written to it unasked. One peek at the socket, which
    # does not wait — no round trip.
    #
    # A server closes its idle connections when it restarts, fails over or
    # times them out. The next request then finds a dead socket — and over a
    # real network WRITING to it succeeds (the reset has not come back yet);
    # only the read of the reply fails, by which time the statement cannot
    # be sent again, since for all the driver knows it ran. So the look
    # comes first: on an idle connection the server sends nothing, and
    # anything there is to read — end-of-file, a reset, bytes nobody asked
    # for — means the connection carries no further statement.
    #
    # Under TLS the TCP socket is what is looked at, not the decrypted
    # stream: a peer that is gone ends the TCP connection whether or not it
    # said a TLS goodbye first. (What the TLS layer has already decrypted
    # and nobody asked for counts as stray bytes too; see peer_gone?.) A
    # connection with a stream in flight is not idle — the frames on its
    # socket are that stream's — and is not looked at; nor is one in the
    # middle of another thread's round trip, which the look waits out (it
    # takes the connection's lock).
    #
    # Internal: ensure_live! asks before every statement, and Pool before it
    # hands an idle connection out.
    def lost_while_idle?
      return false if @closed || @broken || @streaming || @sock.nil?

      @mutex.synchronize { !@broken && !@streaming && peer_gone? }
    end

    # Internal, for Pool: the connection comes back from a borrower, and the
    # next one must find it as a new connection would be — no transaction
    # open, in the database it was opened in (+database:+, or +default+,
    # where every session starts), with no scan budget, no search wait and
    # no consistency override. What the notes say the borrower changed is
    # put back, in that order, and only that: a borrower that changed nothing costs no
    # round trip. The notes are back to the dial's own with it, so a re-dial
    # under the next borrower restores this state and not the last
    # borrower's.
    #
    # Returns whether the session is in that state. False when it could not
    # be put there — a statement refused (a server before 0.349 has no SET
    # CONSISTENCY DEFAULT), the connection gone — and the pool then closes
    # the connection instead of keeping it. A connection found lost is not
    # dialled again for this: there is nothing on a new one to put back.
    def reset_session
      return false unless usable?
      return true unless @transaction || @session_use != @dial_use || @session_scan_budget ||
                         @session_search_wait || @session_consistency
      return false if lost_while_idle?

      exec("ROLLBACK") if @transaction
      if @session_use != @dial_use
        exec("USE #{@dial_use || 'default'}")
        @session_use = @dial_use
      end
      exec("SET SCAN BUDGET DEFAULT") if @session_scan_budget
      exec("SET SEARCH WAIT DEFAULT") if @session_search_wait
      exec("SET CONSISTENCY DEFAULT") if @session_consistency
      usable?
    rescue Error
      false
    end

    private

    # -- framing --

    def write_frame(payload)
      payload = payload.b
      @sock.write([payload.bytesize].pack("N") + payload) # length is BE
    rescue StandardError => e
      mark_broken!
      raise ConnectionError, "write failed: #{e.message}"
    end

    # This socket carries no further statement: its transport failed, or it
    # was left in the middle of a reply. usable? turns false and the next
    # statement re-dials — and the socket is closed HERE, not when that
    # statement comes. The server keeps a session for as long as its socket
    # is open, and with it the transaction left open on it; a connection that
    # timed out inside a transaction and is not used again would hold that
    # transaction until it is closed or collected. The TCP socket is closed
    # as it is, with no TLS goodbye written first: nothing more is written
    # to a socket in this state.
    def mark_broken!
      @broken = true
      @sock&.to_io&.close
    rescue StandardError
      nil
    end

    # The look of lost_while_idle? (the caller holds @mutex): whether the
    # socket has anything to read, asked with one peek that does not wait.
    # Nothing there is a socket that is alive; end-of-file or data is one
    # that is not, and so is an error from the call (a reset; bytes Ruby
    # had already read ahead of a reply).
    #
    # The peek is not preceded by IO.select with a zero timeout: when the
    # calling thread has an interrupt pending — another thread waiting for
    # the interpreter lock is enough — Ruby returns from that select
    # without having polled, and a socket at end-of-file is reported as
    # having nothing to read (seen on Ruby 3.2, in the test suite).
    #
    # Under TLS there is one more place for bytes nobody asked for: sent in
    # the same TLS record as a reply, they were decrypted with it and wait
    # in the TLS layer's buffer, where the TCP socket shows nothing. So
    # when the TCP socket is quiet the TLS layer is asked too, without
    # waiting: data or end-of-file there is a connection that is gone as
    # well.
    def peer_gone?
      io = @sock.to_io # under TLS, the TCP socket beneath it
      return true unless io.recv_nonblock(1, Socket::MSG_PEEK, exception: false) == :wait_readable
      return false if io.equal?(@sock)

      !%i[wait_readable wait_writable].include?(@sock.read_nonblock(1, exception: false))
    rescue StandardError
      true
    end

    # Re-dial if the transport died since the last statement — or while the
    # connection sat idle, which is looked for here (lost_while_idle?) —
    # BEFORE anything is written or prepared on it. +entering+ says the
    # statement about to be sent is a USE: a re-dial for it does not enter
    # the database the session is leaving (see restore_session).
    #
    # The prepared-statement cache MUST be cleared: an id is only valid on the
    # connection that created it, so carrying one across a reconnect would run
    # a different statement (or fail obscurely).
    def ensure_live!(entering: false)
      raise ConnectionError, "connection is closed" if @closed
      # Found dead before the request is written: exactly as after a failed
      # write, except that nothing was sent — so nothing is reported, and
      # the statement goes out on the connection dialled below.
      mark_broken! if lost_while_idle?
      # A socket dialled for a USE that then never reached it (the call was
      # cut short in between) is in the default database: only a USE may
      # use it, and anything else dials again.
      mark_broken! if @unentered && !entering
      return unless @broken
      # A transaction lives on the socket that carried its BEGIN. Re-dialling
      # inside the helper would run the rest of the block, and the COMMIT, on
      # a new session with no transaction open: each statement autocommitted.
      raise ConnectionError, "connection lost inside a transaction; not re-dialling until it ends" if @in_transaction
      # The same for a transaction the application opened itself: its
      # statements, and its COMMIT, would each autocommit on a new session.
      # It ends the transaction with ROLLBACK or COMMIT, neither of which is
      # sent (see end_lost_transaction); then the connection re-dials.
      if @transaction
        raise ConnectionError, "connection lost inside a transaction: nothing of it was committed, and no " \
                               "statement is sent until ROLLBACK (or COMMIT, which fails) ends it"
      end

      @prepared.clear
      @held.clear
      begin
        @sock&.close
      rescue StandardError
        nil
      end
      @sock = nil
      # Cleared before dialling: it was said of the socket that is gone.
      # (An endpoint that fails its handshake sets it again; the one that
      # answers clears it, see dial!.)
      @broken = false
      dialled = false
      begin
        dial!(enter: !entering)
        dialled = true
      ensure
        # Still down, so the next statement retries — or the dial was cut
        # short (an Interrupt, a Timeout) with the handshake's or Hello's
        # reply outstanding on the new socket, which the next statement
        # would read as its own.
        mark_broken! unless dialled
      end
    end

    def read_frame
      head = read_exact(4)
      length = head.unpack1("N") # BE
      read_exact(length)
    end

    # Read out the frames left over from a stream the caller walked away from,
    # so the connection is positioned at a request boundary again.
    #
    # Runs from an ensure, where an exception would replace whatever the
    # caller's block was already unwinding with — so an ordinary failure
    # marks the connection broken rather than raising. usable? then fails
    # and ensure_live! re-dials before the next statement.
    #
    # An Interrupt, a Timeout or Thread#kill is not an ordinary failure: the
    # rescue below catches StandardError only, so those still leave through
    # here (rescuing Exception would hide a Ctrl-C). They leave the rest of
    # the stream on the socket, so the ensure marks the connection broken on
    # EVERY exit that did not reach the end of the stream. Left unmarked,
    # the next statements on the connection read the leftover chunks as
    # their replies, and after those the replies of the statements before
    # them.
    #
    # There is no read DEADLINE. A peer that is alive but silent blocks the
    # drain forever, holding @mutex — the same as every other read in this
    # driver, and `close` deliberately does not take @mutex so another
    # thread can break it. A genuinely dead socket (EOF, RST) exits
    # correctly.
    def drain_stream!
      drained = false
      loop do
        tag = Reader.new(read_frame).u8
        next if tag == 6 # RowsChunk: more to come

        # RowsEnd, or an Error that ended the stream: at a request boundary.
        # Anything else: where the reply ends is no longer known.
        drained = [7, 3].include?(tag)
        break
      end
    rescue StandardError
      # An I/O failure, or a frame too short to carry a tag: not drained.
      nil
    ensure
      mark_broken! unless drained
    end

    def read_exact(n)
      return "".b if n.zero?

      buf = String.new(capacity: n) # ASCII-8BIT, so appending raw bytes never re-encodes
      while buf.bytesize < n
        chunk = begin
          @sock.read(n - buf.bytesize)
        rescue StandardError => e
          mark_broken!
          raise ConnectionError, "read failed: #{e.message}"
        end
        if chunk.nil? || chunk.empty?
          mark_broken!
          raise ConnectionError, "connection closed by server"
        end

        buf << chunk
      end
      buf
    end

    # -- handshake --

    def handshake(user, password)
      counter = Skaidb.next_nonce_id
      client_nonce = "rb#{Process.pid}.#{counter}.#{SecureRandom.hex(4)}"

      start = [10].pack("C") + Skaidb.enc_str(user) + Skaidb.enc_str(client_nonce)
      write_frame(start)

      r = Reader.new(read_frame)
      raise ConnectionError, "bad handshake challenge" unless r.u8 == 11

      salt = r.blob
      iterations = r.u32
      server_nonce = r.text

      auth_message = Skaidb.auth_message(user, client_nonce, server_nonce, salt, iterations)
      proof, expected_sig = Skaidb.scram(password, salt, iterations, auth_message)

      write_frame([12].pack("C") + proof) # 32 raw bytes, not length-prefixed

      r = Reader.new(read_frame)
      raise ConnectionError, "bad handshake outcome" unless r.u8 == 13

      if r.u8 == 1
        server_sig = r.take(32)
        if !password.empty? && !Skaidb.secure_compare(server_sig, expected_sig)
          raise ConnectionError, "server signature mismatch (mutual auth failed)"
        end
      else
        raise ConnectionError, "authentication denied: #{r.text}"
      end
    end

    # EXTERNAL (PROTOCOL.md §2.4): the TLS client certificate is the
    # credential, its Common Name the username; +user+ may be empty or must
    # equal it. AuthStart carries an empty client nonce and mechanism byte 2,
    # and the server answers AuthOutcome at once. The outcome's 32-byte
    # signature is NOT verified — there is no shared secret to verify it
    # with; TLS already authenticated the server.
    def handshake_certificate(user)
      write_frame(Skaidb.certificate_auth_start(user))
      Skaidb.parse_certificate_outcome(read_frame)
    end

    # -- query --

    # prepare_server's work, and how exec_params and exec_batch prepare: [id,
    # nparams] for +sql+, from this socket's statements or prepared now; nil
    # when the server declines the statement kind, so the caller falls back
    # to text binding.
    #
    # Statements prepared here on the driver's own account are a cache, least
    # recently used first. Before a new statement would take the count to
    # PREPARED_LIMIT the oldest of them is closed on the server (OP_CLOSE),
    # so the server's table (256 per connection) never fills however many
    # distinct statements a connection runs. Statements handed to the
    # application (+hold+) are never closed: it still holds their ids.
    #
    # A server that refuses because its table is full all the same — the
    # application holds that many — is a statement error, QueryError. It is
    # NOT answered with the text fallback: that would send the values as
    # literals, a Time as a number and bytes as a hex string, without a word.
    def prepare_cached(sql, hold: false)
      raise ConnectionError, "connection is closed" if @closed
      # Before the cache is read: a re-dial empties it, and a cached id must
      # not send a statement down a socket that is broken.
      ensure_live!
      hit = @held[sql]
      return hit if hit

      if (hit = @prepared.delete(sql))
        (hold ? @held : @prepared)[sql] = hit # held from now on, or most recently used
        @handles[hit[0]] = sql if hold
        return hit
      end

      close_prepared(@prepared.shift[1][0]) while @held.length + @prepared.length >= PREPARED_LIMIT && !@prepared.empty?
      sql_bytes = sql.dup.force_encoding("UTF-8").b
      req = [2].pack("C") + [sql_bytes.bytesize].pack("V") + sql_bytes
      reader = request(req)
      tag = reading_reply { reader.u8 }
      case tag
      when 4
        number, nparams = reading_reply { [reader.u32, reader.u16] }
        id = (@serial << 32) | number
        @handles[id] = sql if hold
        (hold ? @held : @prepared)[sql] = [id, nparams]
      when 3
        msg = reading_reply { reader.text }
        raise Skaidb.statement_error(msg) if msg.start_with?("too many prepared statements")

        # Refused: DDL/session statements cannot be prepared, and an old
        # server answers "unknown opcode". Kept for the caller's error message.
        @last_prepare_error = msg
        nil
      else
        mark_broken! # not a reply to a prepare: what follows it cannot be placed
        raise QueryError, "unexpected prepare response tag #{tag}"
      end
    end

    # Free a prepared statement's slot on the server (OP_CLOSE). What it
    # answers does not matter: the id is forgotten here either way.
    def close_prepared(id)
      request([4].pack("C") + [id & WIRE_ID].pack("V"))
      nil
    end

    # exec_prepared's id as the current socket knows it: the id itself when
    # this socket issued it; otherwise the id of the same statement prepared
    # here again — never a number another socket gave out.
    def current_id(id)
      ensure_live!
      return id if id >> 32 == @serial

      sql = @handles[id]
      raise QueryError, "prepared statement id #{id} was not issued by this connection" if sql.nil?

      entry = prepare_cached(sql, hold: true)
      raise QueryError, "the statement could not be prepared again: #{@last_prepare_error}" if entry.nil?

      entry[0]
    end

    # The transaction helper's clean-up after a block that did not run to its
    # end. It runs while something else is unwinding, so it never raises: a
    # ROLLBACK the server refuses (one before 0.347 answers "no transaction in
    # progress" when nothing is open) or that dies in transport must not
    # replace what the block left with. Not sent on a connection that is not
    # usable — its socket died, or was left in the middle of a reply: the
    # transaction goes with the socket.
    #
    # Returns whether the server answered it: the transaction is over then,
    # also when the answer was an error.
    def rollback_quietly
      return false unless usable?

      exec("ROLLBACK")
      true
    rescue QueryError
      true
    rescue StandardError
      false
    end

    # Internal: raised into the Fiber of a stream the transaction helper's
    # block left open, to unwind it. Not a StandardError, so nothing between
    # the stream and the top of that Fiber takes it for an ordinary failure.
    class StreamAbandoned < Exception; end # rubocop:disable Lint/InheritException
    private_constant :StreamAbandoned

    # The transaction helper's check once its block is done: is a stream the
    # block opened still in flight? That is an Enumerator from +stream+
    # advanced with +next+ and not read to its end: its Fiber holds the
    # socket in the middle of the reply (and the connection's lock), so
    # neither COMMIT nor ROLLBACK can be sent, and the transaction would stay
    # open on a live session — where a statement sent after the stream was
    # read to its end would run inside it, uncommitted.
    #
    # So the session goes: the connection is marked broken, which closes the
    # socket, and the server drops the transaction with it. Then the stream
    # is unwound — an exception raised into its Fiber runs the stream's
    # ensure, which finds nothing to drain, clears the busy flag and releases
    # the lock — so the connection is what it is after any lost connection:
    # the next statement re-dials. The Fiber must not be left where it is:
    # it owns the lock, and an Enumerator dropped in that state takes the
    # lock's owner with it when it is collected (which Ruby 3.3 does not
    # survive).
    #
    # A stream whose Fiber cannot be reached (it runs in another thread)
    # leaves the connection closed for good instead: a re-dial would hand
    # that Fiber, when it is resumed, a new socket to read its old reply
    # from. Returns whether a stream was in flight.
    def abandon_open_stream
      return false unless @streaming

      fiber = @stream_fiber
      mark_broken!
      begin
        fiber.raise(StreamAbandoned) if fiber&.alive? && !fiber.equal?(Fiber.current)
      rescue StreamAbandoned, StandardError
        nil # unwound; or not reachable (FiberError), which the next line sees
      end
      close if @streaming
      true
    end

    def run(sql, consistency)
      raise ConnectionError, "connection is closed" if @closed
      change = session_change(sql)
      ended = end_lost_transaction(change)
      return ended if ended

      ensure_live!(entering: !change.nil? && change[0] == :use)
      sql_bytes = sql.dup.force_encoding("UTF-8").b
      req = [1, consistency].pack("CC") + [sql_bytes.bytesize].pack("V") + sql_bytes
      following(change) do
        res = parse_response(request(req))
        note_statement(sql)
        res
      end
    end

    # +USE [DATABASE] <name>+ with an optional +;+ — the name bare, or in
    # double quotes with "" for a quote inside.
    USE_STATEMENT = /\A\s*USE\s+(?:DATABASE\s+)?("(?:[^"]|"")+"|[[:alpha:]_][[:alnum:]_]*)\s*;?\s*\z/i.freeze
    # A statement whose first word is BEGIN: +BEGIN+, +BEGIN TRANSACTION+,
    # +BEGIN ATOMIC …+.
    BEGIN_STATEMENT = /\A\s*BEGIN(?![[:alnum:]_])/i.freeze
    # Exactly +COMMIT [TRANSACTION]+ or +ROLLBACK [TRANSACTION]+, with an
    # optional +;+.
    END_STATEMENT = /\A\s*(COMMIT|ROLLBACK)(?:\s+TRANSACTION)?\s*;?\s*\z/i.freeze
    # One statement whose first words are +SET CONSISTENCY+, +SET SCAN
    # BUDGET+ or +SET SEARCH WAIT+, with an optional +;+ (a second +;+ would
    # be a second statement). What follows the keywords is the server's to
    # read — but for +DEFAULT+, which clears the setting, and for the search
    # wait's +OFF+, which clears it too.
    SET_STATEMENT = /\A\s*(SET\s+(CONSISTENCY|SCAN\s+BUDGET|SEARCH\s+WAIT)(?![[:alnum:]_])[^;]*?)\s*;?\s*\z/i.freeze
    SET_DEFAULT = /\ASET\s+(?:(?:CONSISTENCY|SCAN\s+BUDGET|SEARCH\s+WAIT)\s+DEFAULT|SEARCH\s+WAIT\s+OFF)(?![[:alnum:]_])/i.freeze
    SET_KINDS = { "CONSISTENCY" => :consistency, "SCAN" => :scan_budget, "SEARCH" => :search_wait }.freeze
    # A +--+ comment, which the server skips to the end of its line — or a
    # double-quoted name or single-quoted string, inside which two dashes are
    # not a comment (an unclosed quote runs to the end of the text).
    COMMENT_OR_QUOTED = /"[^"]*(?:"|\z)|'[^']*(?:'|\z)|--[^\n]*/.freeze
    private_constant :USE_STATEMENT, :BEGIN_STATEMENT, :END_STATEMENT, :SET_STATEMENT, :SET_DEFAULT,
                     :SET_KINDS, :COMMENT_OR_QUOTED

    # What +sql+ changes of the session state the driver keeps a note of,
    # as [kind, value] — or nil, for every other statement and for text
    # that is not exactly one statement the driver can read:
    #
    # - [:use, name] — +USE [DATABASE] <name>+: the session moves to that
    #   database. The name is kept as it was written.
    # - [:consistency, statement], [:scan_budget, statement],
    #   [:search_wait, statement] — +SET CONSISTENCY …+, +SET SCAN BUDGET …+,
    #   +SET SEARCH WAIT …+: the statement is the setting in force from now
    #   on, kept as written without its comments; nil when it is
    #   +… DEFAULT+ (or +SET SEARCH WAIT OFF+), which clears the setting.
    # - [:begin, nil] — a statement whose first word is +BEGIN+: a
    #   transaction opens.
    # - [:commit, nil], [:rollback, nil] — it ends.
    #
    # Comments are skipped as the server skips them (+USE app -- the app
    # database+). The note itself is taken once the server has answered
    # (see following).
    def session_change(sql)
      text = sql.gsub(COMMENT_OR_QUOTED) { |part| part.start_with?("--") ? "" : part }
      if (m = USE_STATEMENT.match(text)) then [:use, m[1]]
      elsif (m = SET_STATEMENT.match(text))
        [SET_KINDS.fetch(m[2][/\A[[:alpha:]]+/].upcase), SET_DEFAULT.match?(m[1]) ? nil : m[1]]
      elsif BEGIN_STATEMENT.match?(text) then [:begin, nil]
      elsif (m = END_STATEMENT.match(text)) then [m[1].downcase.to_sym, nil]
      end
    rescue ArgumentError, EncodingError
      nil # bytes the patterns cannot read
    end

    # Runs the block — the round trip of a statement, and the reading of its
    # reply — and brings the driver's notes in line with what the server
    # answered. +change+ is what session_change read from the statement; nil
    # is every ordinary statement, for which the block is simply run.
    #
    # - Success: the change is noted. After USE the session is in that
    #   database, and a re-dial must put it back there (a new session starts
    #   in the default database, where a table of the same name is another
    #   table); after a SET it has that setting, and a re-dial sends it
    #   again (see restore_session). One note per kind: the last statement
    #   the server accepted. After BEGIN a transaction is open, and until it
    #   ends a lost connection is not replaced: PROTOCOL.md §6 rule 7 holds
    #   for a transaction the application writes itself exactly as inside
    #   the helper. After COMMIT or ROLLBACK it is over.
    # - An Error from the server (QueryError): a USE, a SET or a BEGIN it
    #   refused changed nothing. (A USE refused on a socket dialled for it
    #   leaves that socket in no database the driver noted: it is retired,
    #   and the next statement dials into the noted one again.) A COMMIT it
    #   refused has ended the transaction all the same, and so has a
    #   ROLLBACK.
    # - No answer the driver could read — the connection lost under the
    #   statement, a reply that makes no sense, or an exception no statement
    #   raised (a Timeout, an Interrupt) anywhere in between: whether the
    #   server took the change is not known, so the notes cannot be trusted
    #   to describe that session any more. The connection is marked broken:
    #   the next statement re-dials into the state the notes do describe. A
    #   COMMIT or ROLLBACK that ends this way has ended the transaction for
    #   the driver — the server drops it with the socket — and a COMMIT
    #   lost in transport says that its outcome is not known: the server may
    #   have applied it before its reply went missing.
    def following(change)
      return yield if change.nil?

      kind, value = change
      ending = kind == :commit || kind == :rollback
      settled = false
      begin
        result = yield
        case kind
        when :use
          @session_use = value
          @unentered = false
        when :consistency then @session_consistency = value
        when :scan_budget then @session_scan_budget = value
        when :search_wait then @session_search_wait = value
        when :begin then @transaction = true
        else @transaction = false
        end
        settled = true
        result
      rescue QueryError
        @transaction = false if ending
        # A USE the server refused, on a socket that was dialled for it
        # without entering the noted database: its session is in the
        # default database, where nothing the application sends belongs.
        mark_broken! if @unentered
        settled = true
        raise
      rescue ConnectionError => e
        raise unless kind == :commit

        raise ConnectionError, "connection lost under COMMIT: whether the transaction was committed is " \
                               "not known (#{e.message})"
      ensure
        unless settled
          mark_broken!
          @transaction = false if ending
        end
      end
    end

    # The application ends a transaction whose connection is gone: its
    # ROLLBACK is answered with success and its COMMIT with an error, and
    # neither is sent — there is nothing to send them to. The server
    # discarded the transaction with the connection, so nothing of it was
    # committed (a COMMIT lost in flight is another matter, and following's).
    # Either one clears the note; the next statement re-dials as after any
    # lost connection. The connection is looked at first (lost_while_idle?):
    # one found dead here is a lost transaction like any other.
    #
    # Returns nil when +change+ is no COMMIT or ROLLBACK, when no transaction
    # is noted, or when its connection is alive: the statement is then sent.
    def end_lost_transaction(change)
      return nil unless @transaction && change && (change[0] == :commit || change[0] == :rollback)

      mark_broken! if lost_while_idle?
      return nil unless @broken

      @transaction = false
      if change[0] == :commit
        raise ConnectionError, "connection lost inside a transaction: COMMIT was not sent and nothing was committed"
      end

      Result.new(fields: [], rows: [], cmd_tuples: 0, kind: :ddl)
    end

    # The request +stream+ sends. Without parameters: OP_QUERY_STREAM with
    # the SQL as given, byte for byte what every server understands. With
    # them: OP_QUERY_STREAM_PARAMS (server >= 0.330), $N rewritten to the
    # positional ? and the values typed in ? order — the parameter vector
    # OP_EXECUTE carries (u16 count, then u32 length + value each).
    def stream_request(sql, params, level)
      if params.empty?
        sql_bytes = sql.dup.force_encoding("UTF-8").b
        return [5, level].pack("CC") + [sql_bytes.bytesize].pack("V") + sql_bytes
      end

      qsql, order = Skaidb.to_qmark(sql.to_s, params)
      # The count is a u16 on the wire, and pack would wrap a larger one.
      raise QueryError, "a statement takes at most 65535 parameters, got #{order.length}" if order.length > 0xFFFF

      sql_bytes = qsql.dup.force_encoding("UTF-8").b
      req = +([9, level].pack("CC") + [sql_bytes.bytesize].pack("V") + sql_bytes + [order.length].pack("v"))
      order.each do |p|
        b = Skaidb.encode_value(p)
        req << [b.bytesize].pack("V") << b
      end
      req
    end

    # One request and its response under the connection mutex. In a pool the
    # round trip (send to the first response frame) feeds the member's
    # latency average, and a transport failure counts against the member.
    def request(req)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      frame = begin
        @mutex.synchronize { round_trip(req) }
      rescue ConnectionError
        observe_failure
        raise
      end
      @observer&.note_round_trip(self, Process.clock_gettime(Process::CLOCK_MONOTONIC) - started)
      Reader.new(frame)
    end

    # Write a request and read the first frame of its reply (the caller holds
    # @mutex). Leaving in between — on a transport error, but also on an
    # Interrupt, a Timeout or Thread#kill, which no rescue here sees — means
    # the reply is still on its way: the socket no longer sits at a request
    # boundary, and the next statement would read this one's reply as its
    # own. So the connection is marked broken and its socket closed: usable?
    # turns false, a pool drops it, and the next statement re-dials.
    def round_trip(req)
      answered = false
      write_frame(req)
      frame = read_frame
      answered = true
      frame
    ensure
      mark_broken! unless answered
    end

    def observe_failure
      @observer.note_failure(@endpoint) if @observer && @endpoint
    end

    # A statement succeeded: a pool with read-your-writes on remembers which
    # member took a write.
    def note_statement(sql)
      @observer&.note_statement(self, sql)
    end

    def parse_response(r)
      message = nil
      result = reading_reply do
        tag = r.u8
        case tag
        when 0 # Rows
          parse_rows(r)
        when 8 # ResultSets: a CALL whose body EMITted
          parse_result_sets(r)
        when 1 # Mutation
          Result.new(fields: [], rows: [], cmd_tuples: r.u64, kind: :mutation)
        when 2 # Ddl
          Result.new(fields: [], rows: [], cmd_tuples: 0, kind: :ddl)
        when 3 # Error — a statement error, connection stays usable
          message = r.text
        else
          raise ConnectionError, "unknown response tag #{tag}"
        end
      end
      raise Skaidb.statement_error(message) if message

      result
    end

    # Runs the block that reads a reply's fields. A reply that cannot be
    # read — a tag the protocol does not have, a message shorter than its
    # own fields say, a value of an unknown type — is a ConnectionError, and
    # the connection is marked broken with it: the peer is not speaking the
    # protocol, so where its reply ends, and what the next bytes on the
    # socket belong to, cannot be told. The next statement re-dials.
    def reading_reply
      yield
    rescue ConnectionError
      mark_broken!
      raise
    end

    # A Rows body (PROTOCOL.md §3.2), also one set of ResultSets; +r+ sits
    # just past the tag.
    def parse_rows(r)
      ncols = r.u32
      columns = Array.new(ncols) { r.text }
      nrows = r.u32
      rows = Array.new(nrows) do
        ncells = r.u32
        Array.new(ncells) { Skaidb.decode_value(Reader.new(r.blob)) }
      end
      Result.new(fields: columns, rows: rows, cmd_tuples: 0)
    end

    # A ResultSets body (a CALL whose body EMITted), +r+ just past the tag:
    # the LAST set is the Result's own rows, every set is under
    # +result_sets+. The buffered path and a stream request both receive
    # this frame, and both decode it here.
    def parse_result_sets(r)
      sets = Array.new(r.u32) { parse_rows(r) }
      last = sets.last || Result.new(fields: [], rows: [], cmd_tuples: 0)
      Result.new(fields: last.fields, rows: last.rows, cmd_tuples: 0, result_sets: sets)
    end
  end

  # ---- module entry point --------------------------------------------------

  # Open a connection to a skaidb node and run the SCRAM-SHA-256 handshake.
  #
  # @param host [String]
  # @param port [Integer]
  # @param user [String]
  # @param password [String]
  # @param consistency [Symbol, String, Integer] :one / :quorum / :all (or 0/1/2)
  # @param timeout [Numeric, nil] connect/IO timeout in seconds
  # @param tls_client_cert [String, nil] PEM file of a client certificate to
  #   present over TLS (with +tls_client_key+); turns TLS on
  # @param tls_client_key [String, nil] PEM file of its private key
  # @param auth_mechanism [Symbol, String] +:scram+ (user + password, the
  #   default) or +:certificate+ (the client certificate is the login; +user+
  #   is optional and, when given, must equal the certificate's Common Name)
  # @yield [conn] optional block; the connection is closed when it returns
  # @return [Connection] (or the block's value when a block is given)
  def self.connect(**options)
    conn = Connection.new(**connection_options(**options))
    return conn unless block_given?

    begin
      yield conn
    ensure
      conn.close
    end
  end

  # Internal: Skaidb.connect's keywords with their defaults applied, as
  # Connection.new takes them (Pool dials every connection with these).
  def self.connection_options(host: "localhost", port: 7000, user: nil,
                              password: "", consistency: :quorum, timeout: 10.0,
                              database: nil, tls: false, tls_ca: nil, tls_insecure: false,
                              tls_server_name: "skaidb", seeds: nil, tls_client_cert: nil,
                              tls_client_key: nil, auth_mechanism: :scram)
    tls = true if tls_ca || tls_insecure || tls_client_cert
    # A SCRAM login with no user is "anonymous"; a certificate login with no
    # user sends an empty one and lets the certificate's CN decide.
    user = "anonymous" if user.nil? && AuthMechanism.resolve(auth_mechanism) == AuthMechanism::SCRAM
    { host: host, port: port, user: user, password: password, consistency: consistency,
      timeout: timeout, database: database, tls: tls, tls_ca: tls_ca,
      tls_insecure: tls_insecure, tls_server_name: tls_server_name, seeds: seeds,
      tls_client_cert: tls_client_cert, tls_client_key: tls_client_key,
      auth_mechanism: auth_mechanism }
  end

  # Internal: "host:port", or a bare host on +default_port+, as [host, port].
  def self.parse_endpoint(text, default_port)
    h, _, p = text.to_s.rpartition(":")
    h.empty? ? [text.to_s, default_port] : [h, p.to_i]
  end

  # Leading keywords of statements that never write: everything else counts
  # as a write for read-your-writes affinity (a read taken for a write only
  # keeps the caller on its member a little longer).
  READ_KEYWORDS = %w[select show explain describe desc values with use].freeze
  # Whitespace, comments and opening parentheses before the first keyword.
  STATEMENT_LEAD = %r{\A(?:\s+|\(|--[^\n]*\n?|/\*.*?(?:\*/|\z))*}m.freeze
  private_constant :READ_KEYWORDS, :STATEMENT_LEAD

  # Internal: whether +sql+ counts as a write for read-your-writes — its
  # first keyword, after whitespace, comments and opening parentheses, is
  # none of SELECT, SHOW, EXPLAIN, DESCRIBE, DESC, VALUES, WITH, USE.
  def self.write_statement?(sql)
    rest = sql.to_s.b.sub(STATEMENT_LEAD, "")
    !READ_KEYWORDS.include?(rest[/\A[A-Za-z_]*/].downcase)
  end

  # Internal: whether a failed dial says something about the member's
  # health. A refused login is the caller's problem, not the member's —
  # except a capacity refusal, which is the member being full.
  def self.member_fault?(error)
    return true unless error.is_a?(Error) # socket, TLS, timeout

    msg = error.message
    return msg.include?("too many connections:") if msg.start_with?("authentication denied")

    !msg.start_with?("server signature mismatch")
  end

  # A thread-safe pool of connections, balanced across the cluster's members.
  #
  # +maxsize+ bounds the connections kept IDLE, not the number checked out: a
  # burst creates extras and the surplus is closed on return. Every keyword
  # accepted by Skaidb.connect passes through: +host+/+port+/+seeds+ name the
  # starting members, and the rest (TLS, the session database, ...) apply to
  # every connection.
  #
  # Every borrower gets the pool's own session state: the pool's database
  # (+database:+, or +default+ when it names none), no transaction open, no
  # consistency override, no scan budget and no search wait of an earlier
  # borrower. What a
  # borrower changed is put back when the connection is returned (see
  # checkin), and a connection that cannot be put back is closed.
  #
  # Load balancing (PROTOCOL.md §6.1, the same in every skaidb driver; see
  # docs/pooling.md):
  #
  # - +load_balancing+ — +:random+ (default: each new connection dials the
  #   members in random order), +:round_robin+ (checkouts rotate over the
  #   members) or +:least_latency+ (of two members picked at random, the one
  #   with the lower latency average x checked-out connections).
  # - +idle_order+ — +:lifo+ (default: the most recently returned idle
  #   connection first) or +:fifo+ (the longest idle first, so every idle
  #   connection keeps getting used).
  # - +discover+ — read the members from SHOW ENDPOINTS (server >= 0.327)
  #   when a member is first reached and every +refresh_interval+ seconds
  #   after (every 5 s while one is not ready): joiners are added, leavers
  #   dropped, and members reported +resyncing+ or +unreachable+ get no new
  #   connections until they are +ready+ again.
  # - Health ejection: a member with +eject_errors+ consecutive transport
  #   failures, or whose latency average is above +eject_latency_factor+
  #   times the other members' median and more than +eject_latency_floor+
  #   seconds above it, gets no connections for +eject_backoff+ seconds
  #   (doubling per repeat, up to +eject_backoff_max+); then a background
  #   thread probes it and re-admits it. The last usable member is never
  #   ejected.
  # - +read_your_writes+ — seconds after a write during which checkouts with
  #   the same +affinity:+ key go to the member that took it (the coordinator
  #   that acknowledged a write reads it back even at ONE). 0 (default) = off.
  # - +logger+ — a Logger (or anything with +warn+) told of ejections and
  #   re-admissions.
  #
  #   pool = Skaidb::Pool.new(seeds: ["h1:7000", "h2:7000"], database: "app", maxsize: 8,
  #                           load_balancing: :least_latency, discover: true)
  #   pool.with { |conn| conn.exec("SELECT 1") }
  #   pool.close
  class Pool
    POLICIES = %i[random round_robin least_latency].freeze
    IDLE_ORDERS = %i[lifo fifo].freeze
    # Latency EWMA: the fastest of a member's first round trips seeds it (a
    # round trip is only ever lengthened — by the member, the network or this
    # process stalling — so a slow first statement cannot set it); then each
    # round trip moves it 5% toward it, and no sample counts for more than
    # 10x the larger of the current average and the ejection floor — one slow
    # query does not eject a healthy member, a member that stays slow is
    # ejected within a few dozen statements.
    EWMA_SEED_SAMPLES = 3
    EWMA_WEIGHT = 0.05
    EWMA_CLAMP = 10.0
    # Round trips a latency ejection's warning reports the slowest of.
    RECENT_SAMPLES = 10
    # Round trips a member (and at least one other) needs before its average
    # can eject it.
    EWMA_MIN_SAMPLES = 10
    # least_latency: a member whose last round trip is older than this scores
    # 0, so a lightly loaded pool keeps re-measuring every member instead of
    # settling forever on whichever answered fastest once.
    STALE_SAMPLE = 2.0
    # Discovery refresh while a listed member is not ready: a member is often
    # +unreachable+ or +resyncing+ only for seconds (a peer's circuit breaker
    # right after it restarts), and waiting a whole refresh interval to let
    # it back in leaves the load on the others.
    REFRESH_NOT_READY = 5.0
    # How often the background thread checks for members due a re-probe.
    MAINTAIN_TICK = 0.25
    # Read-your-writes keys kept before the expired ones are swept.
    AFFINITY_SWEEP = 4096
    private_constant :EWMA_SEED_SAMPLES, :EWMA_WEIGHT, :EWMA_CLAMP, :RECENT_SAMPLES,
                     :EWMA_MIN_SAMPLES, :STALE_SAMPLE, :REFRESH_NOT_READY, :MAINTAIN_TICK,
                     :AFFINITY_SWEEP

    # One member as the pool sees it.
    class Member
      attr_reader :endpoint, :host, :port, :seed, :firsts, :recent
      attr_accessor :canonical, :listed, :ewma, :samples, :last_sample, :errors,
                    :ejected_until, :ejections, :readmitted_at, :in_use, :probing

      def initialize(host, port, seed)
        @host = host
        @port = port
        @endpoint = "#{host}:#{port}" # what the pool dials, and its key
        @seed = seed                  # configured: discovery never drops it
        @canonical = nil              # its own SHOW ENDPOINTS name
        @listed = :ready              # :ready, :resyncing, :unreachable, :unlisted
        @ewma = nil                   # seconds
        @firsts = []                  # round trips before the average is seeded
        @recent = []                  # the last RECENT_SAMPLES round trips
        @samples = 0
        @last_sample = 0.0
        @errors = 0                   # consecutive transport failures
        @ejected_until = nil          # nil = admitted
        @ejections = 0
        @readmitted_at = 0.0
        @in_use = 0
        @probing = false
      end

      # Measure the member afresh (a re-admission, back to ready).
      def reset_latency
        @ewma = nil
        @firsts.clear
        @recent.clear
        @samples = 0
      end
    end
    private_constant :Member

    def initialize(maxsize: 10, load_balancing: :random, idle_order: :lifo, discover: false,
                   refresh_interval: 60.0, read_your_writes: 0.0, eject_errors: 3,
                   eject_latency_factor: 3.0, eject_latency_floor: 0.05, eject_backoff: 5.0,
                   eject_backoff_max: 60.0, logger: nil, **connect_kwargs)
      raise ArgumentError, "maxsize must be >= 1" if maxsize < 1
      raise ArgumentError, "eject_errors must be >= 1" if eject_errors < 1

      @policy = choice(load_balancing, POLICIES, "load_balancing")
      @fifo = choice(idle_order, IDLE_ORDERS, "idle_order") == :fifo
      @maxsize = maxsize
      @discover = discover ? true : false
      @refresh_interval = refresh_interval.to_f
      @ryw = read_your_writes.to_f
      @eject_errors = eject_errors
      @eject_factor = eject_latency_factor.to_f
      @eject_floor = eject_latency_floor.to_f
      @backoff = eject_backoff.to_f
      @backoff_max = eject_backoff_max.to_f
      @logger = logger
      @conn_opts = Skaidb.connection_options(**connect_kwargs)
      @port = @conn_opts[:port]
      seeds = @conn_opts[:seeds]
      @members = {}
      (seeds && !seeds.empty? ? seeds : ["#{@conn_opts[:host]}:#{@port}"]).each do |s|
        host, port = Skaidb.parse_endpoint(s, @port)
        @members["#{host}:#{port}"] ||= Member.new(host, port, true)
      end
      @idle = []
      @mutex = Mutex.new
      @wake = ConditionVariable.new
      @rr = -1
      @affinity = {}
      @discovery_off = false
      @next_refresh = 0.0
      @maintainer = nil
      @closed = false
    end

    # -- checkout / checkin --

    # Check out a usable connection: an idle one to the member the policy
    # picks, or a new one dialed to it (falling back to the other members).
    # +affinity+ scopes read-your-writes (nil = pool-wide).
    def checkout(affinity: nil)
      loop do
        conn = order = nil
        stale = []
        @mutex.synchronize do
          raise Error, "pool is closed" if @closed

          target = pick(affinity)
          conn, stale = take_idle(target)
          order = order_for(target) if conn.nil?
        end
        stale.each { |c| close_quietly(c) }
        if conn.nil?
          conn = Connection.new(**@conn_opts, endpoints: order, observer: self)
          conn.pool_member = conn.endpoint
          discover_through(conn)
          unless conn.usable?
            close_quietly(conn)
            next
          end
        elsif !conn.usable? || conn.lost_while_idle?
          # A connection the server closed while it sat idle is not handed
          # out as a live one: the look finds it (no round trip), and the
          # borrower gets another idle connection or a new one.
          close_quietly(conn)
          next
        end
        @mutex.synchronize do
          m = @members[conn.pool_member]
          m.in_use += 1 if m
          conn.pool_affinity = affinity
          conn.pool_out = true
        end
        return conn
      end
    end

    # Return a connection, closing it if it is broken, its member is ejected
    # or gone, or the pool is full.
    #
    # A connection the pool keeps is first put back in the pool's own
    # session state (Connection#reset_session): whatever its borrower left
    # — a transaction open, another database, a scan budget, a search wait,
    # a consistency override — the next borrower gets a session in the pool's database
    # with none of it. That takes round trips only when the borrower
    # changed something, and a connection that cannot be put back is closed.
    def checkin(conn)
      keep = false
      wanted = @mutex.synchronize do
        if conn.pool_out
          conn.pool_out = false
          counted = @members[conn.pool_member]
          counted.in_use -= 1 if counted && counted.in_use.positive?
        end
        keepable?(conn)
      end
      # Outside the pool's lock: these are round trips. (One the pool would
      # close anyway is closed as it is.)
      return unless wanted && conn.reset_session

      keep = @mutex.synchronize do
        @idle.push(conn) if keepable?(conn)
      end
    ensure
      close_quietly(conn) unless keep
    end

    # Run the block with a checked-out connection, returning it afterwards.
    # +affinity+ scopes read-your-writes (nil = pool-wide).
    def with(affinity: nil)
      conn = checkout(affinity: affinity)
      begin
        yield conn
      ensure
        checkin(conn)
      end
    end

    # Run the block inside a transaction on ONE checked-out connection and
    # return the block's value: Connection#transaction, with the same
    # +attempts+ and +begin+, on a connection held for the whole transaction
    # — every attempt included — and returned afterwards. +affinity+ scopes
    # read-your-writes, as in +with+.
    #
    #   pool.transaction { |conn| conn.exec_params("UPDATE … WHERE id = $1", [id]) }
    def transaction(attempts: 3, begin: "BEGIN", affinity: nil, &block)
      opening = binding.local_variable_get(:begin) # +begin+ is a keyword, so the local has no other name
      Skaidb.check_transaction_arguments(attempts, block_given?)

      with(affinity: affinity) { |conn| conn.transaction(attempts: attempts, begin: opening, &block) }
    end

    # The members as the pool sees them, for monitoring: one Hash each with
    # +:endpoint+ (what the pool dials), +:canonical+ (the member's own name,
    # once discovered), +:state+ (+:ready+, +:ejected+, +:resyncing+,
    # +:unreachable+, +:unlisted+), +:latency_ms+ (the round-trip average,
    # nil until measured), +:in_use+, +:idle+ and +:seed+.
    def members
      @mutex.synchronize do
        idle = Hash.new(0)
        @idle.each { |c| idle[c.pool_member] += 1 }
        @members.values.sort_by { |m| [m.host, m.port] }.map do |m|
          { endpoint: m.endpoint, canonical: m.canonical,
            state: m.ejected_until ? :ejected : m.listed,
            latency_ms: m.ewma && m.ewma * 1000.0, in_use: m.in_use,
            idle: idle[m.endpoint], seed: m.seed }
        end
      end
    end

    # Close the pool and every idle connection, and stop the background
    # thread. Checked-out connections are closed when they are returned.
    def close
      drained = @mutex.synchronize do
        @closed = true
        @wake.broadcast
        d = @idle
        @idle = []
        d
      end
      drained.each { |c| close_quietly(c) }
    end

    # -- what connections report (internal: called by Connection, any thread) --

    # Internal: the order a pooled connection re-dials in — the usable
    # members first, +exclude+ (the member it lost) last.
    def dial_order(exclude)
      @mutex.synchronize { order_for(nil, exclude) }
    end

    # Internal: a round trip on +conn+ took +elapsed+ seconds.
    def note_round_trip(conn, elapsed)
      @mutex.synchronize do
        ep = conn.endpoint
        if ep != conn.pool_member
          # The connection re-dialed to another member mid-checkout.
          if conn.pool_out
            old = @members[conn.pool_member]
            old.in_use -= 1 if old && old.in_use.positive?
            moved = @members[ep]
            moved.in_use += 1 if moved
          end
          conn.pool_member = ep
        end
        m = @members[ep]
        next if m.nil?

        m.errors = 0
        m.recent.push(elapsed)
        m.recent.shift if m.recent.length > RECENT_SAMPLES
        if m.ewma.nil?
          m.firsts.push(elapsed)
          if m.firsts.length >= EWMA_SEED_SAMPLES
            m.ewma = m.firsts.min
            m.firsts.clear
          end
        else
          cap = EWMA_CLAMP * [m.ewma, @eject_floor].max
          m.ewma += EWMA_WEIGHT * ([elapsed, cap].min - m.ewma)
        end
        m.samples += 1
        m.last_sample = now
        next unless m.ewma && m.samples >= EWMA_MIN_SAMPLES && @eject_factor.positive? && m.ejected_until.nil?

        others = @members.each_value.select do |o|
          !o.equal?(m) && usable?(o) && o.ewma && o.samples >= EWMA_MIN_SAMPLES
        end.map(&:ewma).sort
        next if others.empty?

        median = others[(others.length - 1) / 2]
        if m.ewma > @eject_factor * median && m.ewma - median > @eject_floor
          eject(m, format("latency %.1f ms vs median %.1f ms; " \
                          "slowest of the last %d round trips %.1f ms",
                          m.ewma * 1000, median * 1000, m.recent.length, m.recent.max * 1000))
        end
      end
    end

    # Internal: a dial or a request to +endpoint+ failed in transport.
    def note_failure(endpoint)
      @mutex.synchronize do
        m = @members[endpoint]
        next if m.nil?

        m.errors += 1
        eject(m, "#{m.errors} consecutive connection failures") if m.errors >= @eject_errors && m.ejected_until.nil?
      end
    end

    # Internal: +sql+ succeeded on +conn+; a write pins the connection's
    # affinity key to its member for +read_your_writes+ seconds.
    def note_statement(conn, sql)
      return if @ryw <= 0 || !conn.pool_out || !Skaidb.write_statement?(sql)

      t = now
      @mutex.synchronize do
        @affinity.select! { |_, (_, untl)| untl > t } if @affinity.length >= AFFINITY_SWEEP
        @affinity[conn.pool_affinity] = [conn.endpoint, t + @ryw]
      end
    end

    # Internal: +conn+ was closed while checked out instead of returned.
    def note_closed(conn)
      @mutex.synchronize do
        next unless conn.pool_out

        conn.pool_out = false
        m = @members[conn.pool_member]
        m.in_use -= 1 if m && m.in_use.positive?
      end
    end

    private

    def choice(value, allowed, name)
      v = value.to_s.downcase.to_sym if value.is_a?(String) || value.is_a?(Symbol)
      return v if allowed.include?(v)

      names = allowed.map(&:inspect)
      raise ArgumentError, "unknown #{name} #{value.inspect} (use #{names[0..-2].join(', ')} or #{names[-1]})"
    end

    def now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def close_quietly(conn)
      conn.close
    rescue StandardError
      nil
    end

    # Whether a returned connection would join the idle set (the caller
    # holds @mutex): the pool is open and has room, the connection is in
    # order, and its member still takes connections.
    def keepable?(conn)
      m = @members[conn.pool_member]
      !@closed && conn.usable? && !m.nil? && usable?(m) && @idle.length < @maxsize
    end

    def log(message)
      @logger&.warn("skaidb pool: #{message}")
    end

    # -- choosing a member (callers hold @mutex) --

    def usable?(m)
      m.ejected_until.nil? && m.listed == :ready
    end

    # The member this checkout should go to, or nil for "any" (the random
    # policy, or no usable member at all).
    def pick(affinity)
      if @ryw.positive? && (hit = @affinity[affinity])
        ep, untl = hit
        m = @members[ep]
        if now >= untl || m.nil?
          @affinity.delete(affinity)
        elsif usable?(m)
          return m
        end
      end
      usable = @members.values.select { |m| usable?(m) }
      return nil if usable.empty? || @policy == :random

      if @policy == :round_robin
        usable.sort_by! { |m| [m.host, m.port] }
        @rr = (@rr + 1) % usable.length
        return usable[@rr]
      end
      return usable[0] if usable.length == 1

      a, b = usable.sample(2)
      score(a) <= score(b) ? a : b
    end

    # A member never measured, or not lately, scores 0: it is tried and
    # measured.
    def score(m)
      return 0.0 if m.ewma.nil? || now - m.last_sample > STALE_SAMPLE

      m.ewma * (m.in_use + 1)
    end

    # Remove and return an idle connection (to +target+, or to any usable
    # member), plus the idle connections found to belong to members that are
    # no longer usable (to close outside the lock).
    def take_idle(target)
      stale = []
      found = nil
      indexes = @fifo ? (0...@idle.length) : (@idle.length - 1).downto(0)
      indexes.each do |i|
        m = @members[@idle[i].pool_member]
        if m.nil? || !usable?(m)
          stale << i
        elsif target.nil? || m.equal?(target)
          found = i
          break
        end
      end
      picked = found && @idle[found]
      stale_conns = stale.map { |i| @idle[i] }
      (found ? stale + [found] : stale).sort.reverse_each { |i| @idle.delete_at(i) }
      [picked, stale_conns]
    end

    # [host, port] pairs to dial, best first: +first+, the other usable
    # members in random order, then the rest (resyncing/unreachable before
    # ejected, soonest re-admission first) — a dial never has nowhere to go
    # while any member is configured. +exclude+ goes last.
    def order_for(first, exclude = nil)
      all = @members.values
      usable = all.select { |m| !m.equal?(first) && usable?(m) }.shuffle
      rest = all.select { |m| !m.equal?(first) && !usable?(m) }
      rest = rest.sort_by { |m| m.ejected_until ? [1, m.ejected_until] : [0, 0.0] }
      order = (first ? [first] : []) + usable + rest
      lost = exclude && order.length > 1 && order.find { |m| m.endpoint == exclude }
      order = order.reject { |m| m.equal?(lost) } + [lost] if lost
      order.map { |m| [m.host, m.port] }
    end

    # -- ejection and re-admission --

    # Take +m+ out of rotation (caller holds @mutex) — unless it is the last
    # usable member: a slow or flaky member beats none.
    def eject(m, why)
      return unless @members.each_value.any? { |o| !o.equal?(m) && usable?(o) }

      t = now
      m.ejections = 0 if t - m.readmitted_at > @backoff_max # healthy for a while: start over
      m.ejections += 1
      m.ejected_until = t + backoff_for(m)
      log("ejecting #{m.endpoint} (#{why})")
      ensure_maintainer
    end

    def backoff_for(m)
      [@backoff * (2**[m.ejections - 1, 0].max), @backoff_max].min
    end

    # Start the background thread (caller holds @mutex): it re-probes ejected
    # members and refreshes discovery, and ends when the pool closes. Ruby
    # never waits for it at exit.
    def ensure_maintainer
      return if @maintainer || @closed

      @maintainer = Thread.new { maintain }
      @maintainer.name = "skaidb-pool"
    end

    def maintain
      loop do
        due = []
        refresh = false
        @mutex.synchronize do
          @wake.wait(@mutex, MAINTAIN_TICK) unless @closed
          return if @closed

          t = now
          due = @members.each_value.select { |m| m.ejected_until && t >= m.ejected_until && !m.probing }
          due.each { |m| m.probing = true }
          refresh = @discover && !@discovery_off && t >= @next_refresh
        end
        due.each { |m| probe(m) }
        refresh_members if refresh
      end
    end

    # Dial +m+ alone and run one statement: success re-admits it (the probe
    # connection joins the idle set), failure ejects it again for twice as
    # long.
    def probe(m)
      conn = nil
      ok = begin
        conn = Connection.new(**@conn_opts, endpoints: [[m.host, m.port]])
        conn.exec("SHOW DATABASES")
        true
      rescue StandardError
        false
      end
      keep = false
      @mutex.synchronize do
        m.probing = false
        if ok && !@closed
          m.ejected_until = nil
          m.errors = 0
          m.reset_latency
          m.readmitted_at = now
          log("re-admitted #{m.endpoint}")
          if @idle.length < @maxsize
            conn.observer = self
            conn.pool_member = m.endpoint
            @idle.push(conn)
            keep = true
          end
        else
          m.ejections += 1
          m.ejected_until = now + backoff_for(m)
        end
      end
      close_quietly(conn) if conn && !keep
    end

    # -- discovery --

    # Run discovery on a freshly dialed connection when the member it reached
    # has not named itself yet (once per member, so seeds given as host names
    # are matched to the endpoints the server reports).
    def discover_through(conn)
      return if !@discover || @discovery_off

      ask = @mutex.synchronize do
        m = @members[conn.pool_member]
        next false if m.nil? || m.canonical

        ensure_maintainer
        true
      end
      list_through(conn) if ask
    end

    def refresh_members
      conn = begin
        checkout
      rescue StandardError
        @mutex.synchronize { @next_refresh = now + @refresh_interval }
        return
      end
      begin
        list_through(conn)
      ensure
        checkin(conn)
      end
    end

    def list_through(conn)
      rows = begin
        conn.exec("SHOW ENDPOINTS").rows
      rescue QueryError
        # A server that predates the statement: keep the seeds.
        @mutex.synchronize { @discovery_off = true }
        return
      rescue Error
        return
      end
      if rows.empty?
        # A standalone server: nothing to discover, ever.
        @mutex.synchronize { @discovery_off = true }
        return
      end
      @mutex.synchronize do
        apply_listing(conn.pool_member, rows)
        interval = @refresh_interval
        if @members.each_value.any? { |m| m.listed == :resyncing || m.listed == :unreachable }
          interval = [interval, REFRESH_NOT_READY].min
        end
        @next_refresh = now + interval
      end
    end

    # Fold a non-empty SHOW ENDPOINTS answer (caller holds @mutex).
    def apply_listing(dialed, rows)
      listed = {}
      rows.each do |endpoint, state, local|
        listed[endpoint] = state
        next unless local

        me = @members[dialed]
        me.canonical = endpoint if me
      end
      # A member reported under the name of one already known (a seed given
      # as a host name) is that member, not a new one.
      by_name = {}
      @members.each_value do |m|
        by_name[m.canonical] = m if m.canonical && (!by_name.key?(m.canonical) || m.seed)
      end
      @members.delete_if { |_, m| m.canonical && !by_name[m.canonical].equal?(m) } # a duplicate of a seed
      seen = {}.compare_by_identity
      listed.each do |endpoint, state|
        m = by_name[endpoint]
        if m.nil?
          host, port = Skaidb.parse_endpoint(endpoint, @port)
          m = (@members["#{host}:#{port}"] ||= Member.new(host, port, false))
          m.canonical = endpoint
        end
        state = %w[ready resyncing unreachable].include?(state) ? state.to_sym : :ready
        if state == :ready && m.listed != :ready
          # Back in rotation: measured afresh, like a re-admission.
          m.reset_latency
          m.errors = 0
        end
        m.listed = state
        seen[m] = true
      end
      @members.delete_if do |_, m|
        next false if seen[m] || (m.seed && m.canonical.nil?) # listed, or a seed not identified yet

        m.listed = :unlisted if m.seed # configured, but no longer a member
        !m.seed
      end
    end
  end
end
