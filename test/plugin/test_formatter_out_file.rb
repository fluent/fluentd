require_relative '../helper'
require 'fluent/test/driver/formatter'
require 'fluent/plugin/formatter_out_file'

class OutFileFormatterTest < ::Test::Unit::TestCase
  def setup
    @time = event_time
    @default_newline = if Fluent.windows?
                         "\r\n"
                       else
                         "\n"
                       end
  end

  def create_driver(conf = {})
    d = Fluent::Test::Driver::Formatter.new(Fluent::Plugin::OutFileFormatter)
    case conf
    when Fluent::Config::Element
      d.configure(conf)
    when Hash
      d.configure({'utc' => true}.merge(conf))
    else
      d.configure(conf)
    end
  end

  def tag
    "tag"
  end

  def record
    {'message' => 'awesome'}
  end

  data('both true' => 'true', 'both false' => 'false')
  def test_configured_with_both_of_utc_and_localtime(value)
    assert_raise(Fluent::ConfigError.new("both of utc and localtime are specified, use only one of them")) do
      create_driver({'utc' => value, 'localtime' => value})
    end
  end

  time_i = Time.parse("2016-07-26 21:08:30 -0700").to_i
  data(
    'configured for localtime by localtime' => ['localtime', 'true',  time_i, "2016-07-26T21:08:30-07:00"],
    'configured for localtime by utc'       => ['utc',       'false', time_i, "2016-07-26T21:08:30-07:00"],
    'configured for utc by localtime'       => ['localtime', 'false', time_i, "2016-07-27T04:08:30Z"],
    'configured for utc by utc'             => ['utc',       'true',  time_i, "2016-07-27T04:08:30Z"],
  )
  def test_configured_with_utc_or_localtime(data)
    key, value, time_i, expected = data
    time = Time.at(time_i)
    begin
      oldtz, ENV['TZ'] = ENV['TZ'], "UTC+07"
      d = create_driver(config_element('ROOT', '', {key => value}))
      tag = 'test'
      assert_equal "#{expected}\t#{tag}\t#{JSON.generate(record)}#{@default_newline}", d.instance.format(tag, time, record)
    ensure
      ENV['TZ'] = oldtz
    end
  end

  def test_float_time_uses_epoch_seconds_for_ruby_time
    d = create_driver('time_type' => 'float')
    time = Time.at(1700000000, 123456789, :nanosecond)
    formatted = d.instance.format(tag, time, record)
    assert_equal "1700000000.123456789\t#{tag}\t#{JSON.generate(record)}#{@default_newline}", formatted
  end

  data("newline (LF)" => ["lf", "\n"],
       "newline (CRLF)" => ["crlf", "\r\n"])
  def test_format(data)
    newline_conf, newline = data
    d = create_driver({"newline" => newline_conf})
    formatted = d.instance.format(tag, @time, record)

    assert_equal("#{time2str(@time)}\t#{tag}\t#{JSON.generate(record)}#{newline}", formatted)
  end

  data("newline (LF)" => ["lf", "\n"],
       "newline (CRLF)" => ["crlf", "\r\n"])
  def test_format_without_time(data)
    newline_conf, newline = data
    d = create_driver('output_time' => 'false', 'newline' => newline_conf)
    formatted = d.instance.format(tag, @time, record)

    assert_equal("#{tag}\t#{JSON.generate(record)}#{newline}", formatted)
  end

  data("newline (LF)" => ["lf", "\n"],
       "newline (CRLF)" => ["crlf", "\r\n"])
  def test_format_without_tag(data)
    newline_conf, newline = data
    d = create_driver('output_tag' => 'false', 'newline' => newline_conf)
    formatted = d.instance.format(tag, @time, record)

    assert_equal("#{time2str(@time)}\t#{JSON.generate(record)}#{newline}", formatted)
  end

  data("newline (LF)" => ["lf", "\n"],
       "newline (CRLF)" => ["crlf", "\r\n"])
  def test_format_without_time_and_tag
    newline_conf, newline = data
    d = create_driver('output_tag' => 'false', 'output_time' => 'false', 'newline' => newline_conf)
    formatted = d.instance.format('tag', @time, record)

    assert_equal("#{JSON.generate(record)}#{newline}", formatted)
  end

  data("newline (LF)" => ["lf", "\n"],
       "newline (CRLF)" => ["crlf", "\r\n"])
  def test_format_without_time_and_tag_against_string_literal_configure(data)
    newline_conf, newline = data
    d = create_driver(%[
                        utc         true
                        output_tag  false
                        output_time false
                        newline     #{newline_conf}
                      ])
    formatted = d.instance.format('tag', @time, record)

    assert_equal("#{JSON.generate(record)}#{newline}", formatted)
  end

  data(
    'binary' => ["\u3042".b, "\u3042"],
    'invalid UTF-8' => ["a\xEDb", "a\uFFFDb"],
    'invalid UTF-8 in binary' => ["\u3042\xED".b, "\u3042\uFFFD"],
  )
  def test_format_string_that_json_rejects(data)
    value, expected = data
    d = create_driver('output_tag' => false, 'output_time' => false)
    formatted = d.instance.format(tag, @time, {value => [value, {'k' => value}], 'n' => 1})

    assert_equal(%Q({"#{expected}":["#{expected}",{"k":"#{expected}"}],"n":1}#{@default_newline}), formatted)
  end

  def test_format_other_encodings_that_json_rejects
    d = create_driver('output_tag' => false, 'output_time' => false)
    record = {'valid' => "\u3042".encode('Shift_JIS'), 'undefined' => "\x81\xAD".dup.force_encoding('Windows-31J')}

    assert_equal(%Q({"valid":"\u3042","undefined":"\uFFFD"}#{@default_newline}), d.instance.format(tag, @time, record))
  end

  def test_format_deep_record_with_invalid_string
    record = 10_000.times.inject({}) { |nested, _| {'k' => nested} }
    d = create_driver

    assert_raise(JSON::NestingError) do
      d.instance.format(tag, @time, {'invalid' => "\xED", 'deep' => record})
    end
  end

  def test_format_value_that_json_does_not_have
    assert_raise(JSON::GeneratorError) do
      create_driver.instance.format(tag, @time, {'k' => Float::NAN})
    end
  end
end
