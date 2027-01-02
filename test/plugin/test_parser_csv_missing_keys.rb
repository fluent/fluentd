require_relative '../helper'
require 'fluent/test/driver/parser'
require 'fluent/plugin/parser_csv'

class CSVParserMissingKeysTest < ::Test::Unit::TestCase
  def setup
    Fluent::Test.setup
  end

  def create_driver(conf = {})
    Fluent::Test::Driver::Parser.new(Fluent::Plugin::CSVParser).configure(conf)
  end

  # A line with fewer columns than configured keys must still fill every key,
  # padding the missing trailing ones with nil, exactly like the normal engine.
  data('normal' => 'normal', 'fast' => 'fast')
  def test_fewer_columns_than_keys_pad_nil(engine)
    d = create_driver('keys' => 'a,b,c,d', 'parser_engine' => engine)
    d.instance.parse('1,2') do |_time, record|
      assert_equal({ 'a' => '1', 'b' => '2', 'c' => nil, 'd' => nil }, record)
    end
  end
end
