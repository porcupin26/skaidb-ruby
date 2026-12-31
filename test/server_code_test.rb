# frozen_string_literal: true

require "test_helper"

class ServerCodeTest < Minitest::Test
  def test_server_codes
    root = ENV.fetch("SKAIDB_CONFORMANCE", File.expand_path("../conformance", __dir__))
    File.foreach(File.join(root, "errors.tsv"), encoding: "UTF-8") do |line|
      code, msg = line.chomp.split("\t")
      actual = Skaidb.statement_error(msg).server_code
      code == "-" ? assert_nil(actual, msg) : assert_equal(code, actual, msg)
    end
  end
end
