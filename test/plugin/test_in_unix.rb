require_relative '../helper'
require 'fluent/test/driver/input'
require 'fluent/plugin/in_unix'

class UnixInputTest < Test::Unit::TestCase
  def setup
    Fluent::Test.setup
    @d = nil
  end

  def teardown
    @d.instance_shutdown if @d
  end

  TMP_DIR = File.dirname(__FILE__) + "/../tmp/in_unix#{ENV['TEST_ENV_NUMBER']}"
  CONFIG = %[
    path #{TMP_DIR}/unix
    backlog 1000
  ]

  def create_driver(conf = CONFIG)
    Fluent::Test::Driver::Input.new(Fluent::Plugin::UnixInput).configure(conf)
  end

  def packer(*args)
    Fluent::MessagePackFactory.msgpack_packer(*args)
  end

  def unpacker
    Fluent::MessagePackFactory.msgpack_unpacker
  end

  def send_data(data)
    io = UNIXSocket.new("#{TMP_DIR}/unix")
    begin
      io.write data
    ensure
      io.close
    end
  end

  def test_configure
    @d = create_driver
    assert_equal "#{TMP_DIR}/unix", @d.instance.path
    assert_equal 1000, @d.instance.backlog
  end

  def test_time
    @d = create_driver

    time = Fluent::EventTime.now
    records = [
      ["tag1", 0, {"a" => 1}],
      ["tag2", nil, {"a" => 2}],
    ]

    @d.run(expect_records: records.length, timeout: 5) do
      records.each {|tag, _time, record|
        send_data packer.write([tag, _time, record]).to_s
      }
    end

    @d.events.each_with_index { |e, i|
      orig = records[i]
      assert_equal(orig[0], e[0])
      assert_true(time <= e[1])
      assert_equal(orig[2], e[2])
    }
  end

  def test_message
    @d = create_driver

    time = Fluent::EventTime.now
    records = [
      ["tag1", time, {"a" => 1}],
      ["tag2", time, {"a" => 2}],
    ]

    @d.run(expect_records: records.length, timeout: 5) do
      records.each {|tag, _time, record|
        send_data packer.write([tag, _time, record]).to_s
      }
    end

    assert_equal(records, @d.events)
  end

  def test_forward
    @d = create_driver

    time = Fluent::EventTime.parse("2011-01-02 13:14:15 UTC")
    records = [
      ["tag1", time, {"a" => 1}],
      ["tag1", time, {"a" => 2}]
    ]

    @d.run(expect_records: records.length, timeout: 20) do
      entries = []
      records.each {|tag, _time, record|
        entries << [_time, record]
      }
      send_data packer.write(["tag1", entries]).to_s
    end
    assert_equal(records, @d.events)
  end

  def test_packed_forward
    @d = create_driver

    time = Fluent::EventTime.now
    records = [
      ["tag1", time, {"a" => 1}],
      ["tag1", time, {"a" => 2}],
    ]

    @d.run(expect_records: records.length, timeout: 20) do
      entries = ''
      records.each {|_tag, _time, record|
        packer(entries).write([_time, record]).flush
      }
      send_data packer.write(["tag1", entries]).to_s
    end
    assert_equal(records, @d.events)
  end

  def test_message_json
    @d = create_driver

    time = Fluent::EventTime.now
    records = [
      ["tag1", time, {"a" => 1}],
      ["tag2", time, {"a" => 2}],
    ]

    @d.run(expect_records: records.length, timeout: 5) do
      tag, _time, record = records[0]
      send_data [tag, _time.to_i, record].to_json
      tag, _time, record = records[1]
      send_data [tag, _time.to_f, record].to_json
    end

    assert_equal(records, @d.events)
  end

  def test_message_with_tag
    @d = create_driver(CONFIG + "tag new_tag")

    time = Fluent::EventTime.now
    records = [
      ["tag1", time, {"a" => 1}],
      ["tag2", time, {"a" => 2}],
    ]

    @d.run(expect_records: records.length, timeout: 5) do
      records.each {|tag, _time, record|
        send_data packer.write([tag, _time, record]).to_s
      }
    end

    @d.events.each { |event|
      assert_equal("new_tag", event[0])
    }
  end

  data('string chunk' => 'broken string',
       'integer chunk' => 10)
  def test_broken_message(data)
    @d = create_driver
    @d.run(shutdown: false, timeout: 5) do
      @d.instance.__send__(:on_message, data)
    end

    assert_equal 0, @d.events.size

    logs = @d.instance.log.logs
    assert_equal 1, logs.count { |line|
      line =~ / \[warn\]: incoming data is broken: msg=#{data.inspect}/
    }, "should not accept broken chunk"
  end

  sub_test_case 'logging received data' do
    def capture_log_events(tag)
      @d = d = create_driver
      records = []
      stub(Fluent::Engine).push_log_event { |event_tag, _time, record| records << record if event_tag == tag }
      d.run(shutdown: false) do
        d.instance.log.log_event_enabled = true
        yield d
      end
      records
    end

    data(
      'valid UTF-8 bytes' => ["caf\xC3\xA9".b, 'café', Encoding::UTF_8],
      'invalid UTF-8 bytes' => ["\xFF".b, "\xFF".b.dump, Encoding::ASCII_8BIT],
      'invalid UTF-8 string' => ["\xFF".dup.force_encoding(Encoding::UTF_8), "\xFF".b.dump, Encoding::UTF_8],
      'hash with invalid UTF-8 bytes' => [{'a' => ["\xFF".b]}, {'a' => ["\xFF".b.dump]}, nil],
      'ASCII string' => ['broken string', 'broken string', Encoding::UTF_8],
      'integer' => [10, 10, nil],
    )
    test 'log broken incoming data as valid JSON' do |(msg, logged_msg, encoding)|
      records = capture_log_events('fluent.warn') do |d|
        d.instance.__send__(:on_message, msg)
      end

      assert_equal 0, @d.events.size
      assert_equal 1, records.size
      assert_equal logged_msg, records.first['msg']
      assert_equal encoding, records.first['msg'].encoding if encoding
      assert_include records.first['message'], 'incoming data is broken:'
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'log a json payload error as valid JSON' do
      records = capture_log_events('fluent.error') do |d|
        io, = UNIXSocket.pair
        handler = Fluent::Plugin::UnixInput::Handler.new(io, d.instance.log, ->(msg) {})
        stub(handler).close
        handler.on_read(%({"a": \xFF\xFE}))
      end

      assert_equal 1, records.size
      assert_true records.first['error'].valid_encoding?
      assert_include records.first['message'], 'unexpected error in json payload'
      assert_nothing_raised { JSON.generate(records.first) }
    end
  end
end unless Fluent.windows?
