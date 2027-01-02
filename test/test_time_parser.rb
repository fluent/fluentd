require_relative 'helper'
require 'fluent/test'
require 'fluent/time'
require 'timecop'

class TimeParserTest < ::Test::Unit::TestCase
  def setup
    Fluent::Test.setup
  end

  def test_call_with_parse
    parser = Fluent::TimeParser.new

    assert(parser.parse('2013-09-18 12:00:00 +0900').is_a?(Fluent::EventTime))

    time = event_time('2013-09-18 12:00:00 +0900')
    assert_equal(time, parser.parse('2013-09-18 12:00:00 +0900'))
  end

  def test_parse_with_strptime
    parser = Fluent::TimeParser.new('%d/%b/%Y:%H:%M:%S %z')

    assert(parser.parse('28/Feb/2013:12:00:00 +0900').is_a?(Fluent::EventTime))

    time = event_time('28/Feb/2013:12:00:00 +0900', format: '%d/%b/%Y:%H:%M:%S %z')
    assert_equal(time, parser.parse('28/Feb/2013:12:00:00 +0900'))
  end

  def test_parse_nsec_with_strptime
    parser = Fluent::TimeParser.new('%d/%b/%Y:%H:%M:%S:%N %z')

    assert(parser.parse('28/Feb/2013:12:00:00:123456789 +0900').is_a?(Fluent::EventTime))

    time = event_time('28/Feb/2013:12:00:00:123456789 +0900', format: '%d/%b/%Y:%H:%M:%S:%N %z')
    assert_equal_event_time(time, parser.parse('28/Feb/2013:12:00:00:123456789 +0900'))
  end

  def test_parse_iso8601
    parser = Fluent::TimeParser.new('%iso8601')

    assert(parser.parse('2017-01-01T12:00:00+09:00').is_a?(Fluent::EventTime))

    time = event_time('2017-01-01T12:00:00+09:00')
    assert_equal(time, parser.parse('2017-01-01T12:00:00+09:00'))

    time_with_msec = event_time('2017-01-01T12:00:00.123+09:00')
    assert_equal(time_with_msec, parser.parse('2017-01-01T12:00:00.123+09:00'))
  end

  def test_parse_with_invalid_argument
    parser = Fluent::TimeParser.new

    [[], {}, nil, true, 10000, //, ->{}, '', :symbol].each { |v|
      assert_raise Fluent::TimeParser::TimeParseError do
        parser.parse(v)
      end
    }
  end

  def test_parse_time_in_localtime
    time = with_timezone("UTC+02") do
      parser = Fluent::TimeParser.new("%Y-%m-%d %H:%M:%S.%N", true)
      parser.parse("2016-09-02 18:42:31.123456789")
    end
    assert_equal_event_time(time, event_time("2016-09-02 18:42:31.123456789 -02:00", format: '%Y-%m-%d %H:%M:%S.%N %z'))
  end

  def test_parse_time_in_utc
    time = with_timezone("UTC-09") do
      parser = Fluent::TimeParser.new("%Y-%m-%d %H:%M:%S.%N", false)
      parser.parse("2016-09-02 18:42:31.123456789")
    end
    assert_equal_event_time(time, event_time("2016-09-02 18:42:31.123456789 UTC", format: '%Y-%m-%d %H:%M:%S.%N %z'))
  end

  def test_parse_string_with_expected_timezone
    time = with_timezone("UTC-09") do
      parser = Fluent::TimeParser.new("%Y-%m-%d %H:%M:%S.%N", nil, "-07:00")
      parser.parse("2016-09-02 18:42:31.123456789")
    end
    assert_equal_event_time(time, event_time("2016-09-02 18:42:31.123456789 -07:00", format: '%Y-%m-%d %H:%M:%S.%N %z'))
  end

  def test_parse_time_with_expected_timezone_name
    time = with_timezone("UTC-09") do
      parser = Fluent::TimeParser.new("%Y-%m-%d %H:%M:%S.%N", nil, "Europe/Zurich")
      parser.parse("2016-12-02 18:42:31.123456789")
    end
    assert_equal_event_time(time, event_time("2016-12-02 18:42:31.123456789 +01:00", format: '%Y-%m-%d %H:%M:%S.%N %z'))
  end

  data('Strptime' => '%Y-%m-%d %H:%M:%S',
       'Time.strptime' => '%Y-%m-%d %T')
  def test_parse_time_with_timezone_name_around_daylight_saving_time(format)
    # DST starts at 2023-03-12 02:00:00 in America/New_York.
    ['UTC', 'UTC-09', 'UTC+08'].each do |process_timezone|
      with_timezone(process_timezone) do
        parser = Fluent::TimeParser.new(format, nil, 'America/New_York')
        assert_equal(1678600800, parser.parse('2023-03-12 01:00:00').to_i, process_timezone)
        assert_equal(1678622400, parser.parse('2023-03-12 08:00:00').to_i, process_timezone)
      end
    end
  end

  sub_test_case 'time format with a UTC offset' do
    data(
      '%z' => ['%z', '+09:00'],
      '%:z' => ['%:z', '+09:00'],
      '%::z' => ['%::z', '+09:00:00'],
      '%:::z' => ['%:::z', '+09'],
      '%Z' => ['%Z', '+09:00'],
      '%:z after %%' => ['%%%:z', '%+09:00'],
    )
    def test_offset_has_priority_over_utc_and_timezone(data)
      directive, offset = data
      format = "%Y-%m-%dT%H:%M:%S#{directive}"
      value = "2026-12-29T12:00:00#{offset}"
      expected = event_time('2026-12-29 03:00:00 UTC')

      with_timezone("UTC+03") do
        assert_equal_event_time(expected, Fluent::TimeParser.new(format, false).parse(value))
        assert_equal_event_time(expected, Fluent::TimeParser.new(format, false, '-07:00').parse(value))
        assert_equal_event_time(expected, Fluent::TimeParser.new(format, false, 'Europe/Zurich').parse(value))
        assert_equal_event_time(expected, Fluent::TimeParser.new(format, true).parse(value))
      end
    end

    data('%%z' => ['%%z', '%z'], '%%:z' => ['%%:z', '%:z'], '%%Z' => ['%%Z', '%Z'])
    def test_escaped_percent_is_not_an_offset(data)
      directive, literal = data
      format = "%Y-%m-%dT%H:%M:%S#{directive}"
      value = "2026-12-29T12:00:00#{literal}"

      with_timezone("UTC+03") do
        assert_equal_event_time(event_time('2026-12-29 12:00:00 UTC'), Fluent::TimeParser.new(format, false).parse(value))
        assert_equal_event_time(event_time('2026-12-29 19:00:00 UTC'), Fluent::TimeParser.new(format, false, '-07:00').parse(value))
      end
    end

    # %:z is for a numeric offset. For other values, timezone and utc work as before.
    data('timezone and an unknown zone name' => ['Asia/Tokyo', 'JST', '03:00:00'],
         'timezone and a zone name with two meanings' => ['Asia/Shanghai', 'CST', '04:00:00'],
         'timezone and an offset with one digit' => ['Asia/Tokyo', '+9:00', '03:00:00'],
         'numeric timezone and an unknown zone name' => ['+09:00', 'JST', '03:00:00'],
         'utc and an offset after GMT' => [nil, 'GMT+00:00', '12:00:00'])
    def test_timezone_is_used_when_value_of_colon_z_is_not_numeric_offset(data)
      timezone, zone, expected = data
      ['UTC', 'UTC-09', 'UTC+03'].each do |process_timezone|
        with_timezone(process_timezone) do
          parser = Fluent::TimeParser.new('%Y-%m-%dT%H:%M:%S%:z', false, timezone)
          assert_equal_event_time(event_time("2026-12-29 #{expected} UTC"), parser.parse("2026-12-29T12:00:00#{zone}"))
        end
      end
    end
  end

  data('Strptime' => ['%Y-%m-%d %H:%M:%S', ''],
       'Time.strptime' => ['%Y-%m-%d %T', ''],
       '%:z with a zone name' => ['%Y-%m-%d %T%:z', 'XYZ'])
  def test_parse_time_that_process_timezone_skips(data)
    format, zone = data
    # The clock goes from 02:00 to 03:00 on 2023-03-12 in America/New_York.
    with_timezone('America/New_York') do
      {
        [false, nil] => '2023-03-12 02:30:00 UTC',
        [nil, '+09:00'] => '2023-03-11 17:30:00 UTC',
        [nil, 'Asia/Tokyo'] => '2023-03-11 17:30:00 UTC',
      }.each do |(localtime, timezone), expected|
        parser = Fluent::TimeParser.new(format, localtime, timezone)
        assert_equal(expected, Time.at(parser.parse("2023-03-12 02:30:00#{zone}").to_i).utc.to_s, timezone)
      end
    end
  end

  def test_parse_non_ascii_time_with_timezone
    # Strptime does not support %T, so Time.strptime is used.
    parser = Fluent::TimeParser.new('%Y年%m月%d日 %T', nil, '+09:00')
    assert_equal('2023-07-01 03:00:00 UTC', Time.at(parser.parse('2023年07月01日 12:00:00').to_i).utc.to_s)
  end

  def test_parse_epoch_with_timezone
    with_timezone('UTC-09') do
      assert_equal(1678555800, Fluent::TimeParser.new('%s', nil, '+09:00').parse('1678555800').to_i)
    end
  end

  def test_parse_time_without_date_uses_date_of_process_timezone
    Timecop.freeze(Time.parse('2026-12-30 23:00:00 UTC')) do
      with_timezone('UTC-09') do
        # Strptime does not support %T, so Time.strptime with the frozen time is used.
        parser = Fluent::TimeParser.new('%T', nil, '+09:00')
        assert_equal('2026-12-30 22:59:59 UTC', Time.at(parser.parse('07:59:59').to_i).utc.to_s)
      end
    end
  end

  sub_test_case 'TimeMixin::Parser' do
    class DummyForTimeParser
      include Fluent::Configurable
      include Fluent::TimeMixin::Parser
    end

    test 'provides configuration parameters for TimeParser with default values for localtime' do
      time = with_timezone("UTC+07") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse'))

        assert_nil   i.time_format
        assert_true  i.localtime
        assert_false i.utc
        assert_nil   i.timezone

        parser = i.time_parser_create
        # time_format unspecified
        # localtime
        parser.parse("2016-09-02 18:42:31.012345678")
      end
      assert_equal_event_time(event_time("2016-09-02 18:42:31.012345678 -07:00", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test 'provides configuration parameters for TimeParser, configurable for any time format' do
      time = with_timezone("UTC+07") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S %N'}))
        parser = i.time_parser_create
        # time_format specified
        # localtime
        parser.parse("09/02/2016 18-42-31 012345678")
      end
      assert_equal_event_time(event_time("2016-09-02 18:42:31.012345678 -07:00", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test 'provides configuration parameters for TimeParser, configurable for UTC by localtime=false' do
      time = with_timezone("UTC+07") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S %N', 'localtime' => 'false'}))
        parser = i.time_parser_create
        # time_format specified
        # utc
        parser.parse("09/02/2016 18-42-31 012345678")
      end
      assert_equal_event_time(event_time("2016-09-02 18:42:31.012345678 UTC", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test 'provides configuration parameters for TimeParser, configurable for UTC by utc=true' do
      time = with_timezone("UTC+07") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S %N', 'utc' => 'true'}))
        parser = i.time_parser_create
        # time_format specified
        # utc
        parser.parse("09/02/2016 18-42-31 012345678")
      end
      assert_equal_event_time(event_time("2016-09-02 18:42:31.012345678 UTC", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test 'provides configuration parameters for TimeParser, configurable for any timezone' do
      time = with_timezone("UTC+07") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S %N', 'timezone' => '-01:00'}))
        parser = i.time_parser_create
        # time_format specified
        # -01:00
        parser.parse("09/02/2016 18-42-31 012345678")
      end
      assert_equal_event_time(event_time("2016-09-02 18:42:31.012345678 -01:00", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test 'specifying timezone without time format raises configuration error' do
      assert_raise Fluent::ConfigError.new("specifying timezone requires time format") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'utc' => 'true'}))
        i.time_parser_create
      end
      assert_raise Fluent::ConfigError.new("specifying timezone requires time format") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'localtime' => 'false'}))
        i.time_parser_create
      end
      assert_raise Fluent::ConfigError.new("specifying timezone requires time format") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'timezone' => '-0700'}))
        i.time_parser_create
      end
    end

    test '#time_parser_create returns TimeParser with specified time format and timezone' do
      time = with_timezone("UTC-09") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S %N'}))
        assert_equal '%m/%d/%Y %H-%M-%S %N', i.time_format
        assert_true i.localtime
        parser = i.time_parser_create(format: '%Y-%m-%d %H:%M:%S.%N %z')
        parser.parse("2016-09-05 17:59:38.987654321 -03:00")
      end
      assert_equal_event_time(event_time("2016-09-05 17:59:38.987654321 -03:00", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test '#time_parser_create returns TimeParser with localtime when specified it forcedly besides any configuration parameters' do
      time = with_timezone("UTC-09") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S', 'utc' => 'true'}))
        assert_equal '%m/%d/%Y %H-%M-%S', i.time_format
        assert_true i.utc
        parser = i.time_parser_create(format: '%Y-%m-%d %H:%M:%S.%N', force_localtime: true)
        parser.parse("2016-09-05 17:59:38.987654321")
      end
      assert_equal_event_time(event_time("2016-09-05 17:59:38.987654321 +09:00", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)

      time = with_timezone("UTC-09") do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_format' => '%m/%d/%Y %H-%M-%S', 'timezone' => '+0000'}))
        assert_equal '%m/%d/%Y %H-%M-%S', i.time_format
        assert_equal '+0000', i.timezone
        parser = i.time_parser_create(format: '%Y-%m-%d %H:%M:%S.%N', force_localtime: true)
        parser.parse("2016-09-05 17:59:38.987654321")
      end
      assert_equal_event_time(event_time("2016-09-05 17:59:38.987654321 +09:00", format: '%Y-%m-%d %H:%M:%S.%N %z'), time)
    end

    test '#time_parser_create returns NumericTimeParser to parse time as unixtime when time_type unixtime specified' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '', {'time_type' => 'unixtime'}))
      parser = i.time_parser_create
      time = event_time("2016-10-03 20:08:30.123456789 +0100", format: '%Y-%m-%d %H:%M:%S.%N %z')
      assert_equal_event_time(Fluent::EventTime.new(time.to_i), parser.parse("#{time.sec}"))
    end

    test '#time_parser_create returns NumericTimeParser to parse time as float when time_type float specified' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '', {'time_type' => 'float'}))
      parser = i.time_parser_create
      time = event_time("2016-10-03 20:08:30.123456789 +0100", format: '%Y-%m-%d %H:%M:%S.%N %z')
      assert_equal_event_time(time, parser.parse("#{time.sec}.#{time.nsec}"))
    end
  end

  sub_test_case 'MixedTimeParser fallback' do
    class DummyForTimeParser
      include Fluent::Configurable
      include Fluent::TimeMixin::Parser
    end

    test 'no time_format_fallbacks failure' do
      i = DummyForTimeParser.new
      assert_raise(Fluent::ConfigError.new("time_type is :mixed but time_format and time_format_fallbacks is empty.")) do
        i.configure(config_element('parse', '', {'time_type' => 'mixed'}))
      end
    end

    test 'fallback time format failure' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format_fallbacks' => ['%iso8601']}))
      parser = i.time_parser_create
      assert_raise(Fluent::TimeParser::TimeParseError.new("invalid time format: value = INVALID, even though fallbacks: Fluent::TimeParser")) do
        parser.parse("INVALID")
      end
    end

    test 'primary format is unixtime, secondary %iso8601 is used' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format' => 'unixtime',
                                  'time_format_fallbacks' => ['%iso8601']}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_equal_event_time(time, parser.parse('2021-01-01T12:00:00+0900'))
    end

    test 'primary format is %iso8601, secondary unixtime is used' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format' => '%iso8601',
                                  'time_format_fallbacks' => ['unixtime']}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_equal_event_time(time, parser.parse("#{time.sec}"))
    end

    test 'primary format is %iso8601, no secondary is used' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format' => '%iso8601'}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_equal_event_time(time, parser.parse("2021-01-01T12:00:00+0900"))
    end

    test 'primary format is unixtime, no secondary is used' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format' => 'unixtime'}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_equal_event_time(time, parser.parse("#{time.sec}"))
    end

    test 'primary format is %iso8601, raise error because of no appropriate secondary' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format' => '%iso8601'}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_raise("Fluent::TimeParser::TimeParseError: invalid time format: value = #{time.sec}, even though fallbacks: Fluent::TimeParser") do
        parser.parse("#{time.sec}")
      end
    end

    test 'primary format is unixtime, raise error because of no appropriate secondary' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '',
                                 {'time_type' => 'mixed',
                                  'time_format' => 'unixtime'}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_raise("Fluent::TimeParser::TimeParseError: invalid time format: value = #{time}, even though fallbacks: Fluent::NumericTimeParser") do
        parser.parse("2021-01-01T12:00:00+0900")
      end
    end

    test 'fallback to unixtime' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '', {'time_type' => 'mixed',
                                               'time_format_fallbacks' => ['%iso8601', 'unixtime']}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_equal_event_time(Fluent::EventTime.new(time.to_i), parser.parse("#{time.sec}"))
    end

    test 'fallback to %iso8601' do
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '', {'time_type' => 'mixed',
                                               'time_format_fallbacks' => ['unixtime', '%iso8601']}))
      parser = i.time_parser_create
      time = event_time('2021-01-01T12:00:00+0900')
      assert_equal_event_time(time, parser.parse('2021-01-01T12:00:00+0900'))
    end
  end

  # https://github.com/fluent/fluentd/issues/3195
  test 'change timezone without zone specifier in a format' do
    expected = 1607457600 # 2020-12-08T20:00:00Z
    time1 = time2 = nil

    with_timezone("UTC-05") do # EST
      i = DummyForTimeParser.new
      i.configure(config_element('parse', '', {'time_type' => 'string',
                                               'time_format' => '%Y-%m-%dT%H:%M:%SZ',
                                               'utc' => true}))
      parser = i.time_parser_create

      time1 = parser.parse('2020-12-08T20:00:00Z').to_i
      time2 = with_timezone("UTC-04") do # EDT
        # to avoid using cache, increment 1 sec
        parser.parse('2020-12-08T20:00:01Z').to_i
      end
    end

    assert_equal([expected, expected + 1], [time1, time2])
  end

  def test_parse_float_with_an_exponent
    parser = Fluent::NumericTimeParser.new(:float)
    assert_equal_event_time(Fluent::EventTime.new(0, 12500), parser.parse(0.0000125))
    assert_equal_event_time(Fluent::EventTime.new(1700000000, 0), parser.parse('1.7e9'))
    assert_equal_event_time(Fluent::EventTime.new(123456781, 234567891), parser.call('12345678.1234567891E+1'))
    assert_equal_event_time(Fluent::EventTime.new(0, 0), parser.parse('1e-10'))
    assert_equal_event_time(Fluent::EventTime.new(1, 999999999), parser.parse('1.9999999999e0'))
  end

  def test_parse_float_with_an_exponent_out_of_range
    parser = Fluent::NumericTimeParser.new(:float)
    assert_equal_event_time(Fluent::EventTime.new(4294967295, 0), parser.parse('4.294967295e9'))
    assert_equal_event_time(Fluent::EventTime.new(4, 294967296), parser.parse('4.294967296e9'))
    assert_equal_event_time(Fluent::EventTime.new(1, 700000000), parser.parse(1_700_000_000_123_456.0))
    assert_equal_event_time(Fluent::EventTime.new(1, 0), parser.parse(1e20))
  end

  # A float timestamp's fraction is nanoseconds: at most 9 digits, and always below
  # 1_000_000_000 like every other EventTime producer.
  def test_parse_float_keeps_nine_digits_of_the_fraction
    parser = Fluent::NumericTimeParser.new(:float)

    assert_equal_event_time(Fluent::EventTime.new(1700000000, 123456789), parser.parse('1700000000.123456789'))
    assert_equal_event_time(Fluent::EventTime.new(1700000000, 123456789), parser.parse('1700000000.1234567890'))
    assert_equal_event_time(Fluent::EventTime.new(1700000000, 999999999), parser.parse('1700000000.9999999999'))
    assert_equal_event_time(Fluent::EventTime.new(0, 0), parser.parse('0.0000000001'))

    (1..20).each do |n|
      time = parser.parse("1700000000.#{'9' * n}")
      assert_true time.nsec < 1_000_000_000, "nsec #{time.nsec} is out of range with #{n} digits of fraction"
    end
  end

  sub_test_case 'time format without year' do
    teardown do
      Timecop.return
    end

    data(
      'last year, in January' => ['2027-01-01 00:00:05 UTC', 'Dec 31 23:59:59', '2026-12-31 23:59:59 UTC'],
      'last year, months ago' => ['2027-01-10 00:00:00 UTC', 'Mar  5 01:02:03', '2026-03-05 01:02:03 UTC'],
      'sender clock ahead at the end of the year' => ['2026-12-31 23:59:55 UTC', 'Jan  1 00:00:02', '2027-01-01 00:00:02 UTC'],
      'sender clock ahead within the year' => ['2026-06-01 12:00:00 UTC', 'Jun  1 12:00:05', '2026-06-01 12:00:05 UTC'],
      'exactly 7 days ahead' => ['2026-06-01 12:00:00 UTC', 'Jun  8 12:00:00', '2026-06-08 12:00:00 UTC'],
      'more than 7 days ahead' => ['2026-06-01 12:00:00 UTC', 'Jun  8 12:00:01', '2025-06-08 12:00:01 UTC'],
      'beginning of this year, in December' => ['2026-12-24 12:00:00 UTC', 'Jan  1 00:00:02', '2026-01-01 00:00:02 UTC'],
      'leap day of last year' => ['2029-01-15 00:00:00 UTC', 'Feb 29 10:00:00', '2028-02-29 10:00:00 UTC'],
    )
    def test_infer_year(data)
      now, text, expected = data
      Timecop.freeze(Time.parse(now))

      with_timezone('UTC') do
        # Strptime does not support %k, so the second format goes through Time.strptime
        ['%b %d %H:%M:%S', '%b %d %k:%M:%S'].each do |format|
          assert_equal_event_time(event_time(expected), Fluent::TimeParser.new(format).parse(text))
        end
      end
    end

    data(
      'timezone' => ['%b %d %H:%M:%S', false, '+09:00', 'Jan  1 05:00:00'],
      'timezone name' => ['%b %d %H:%M:%S', false, 'Asia/Tokyo', 'Jan  1 05:00:00'],
      '%z' => ['%b %d %H:%M:%S %z', true, nil, 'Jan  1 05:00:00 +0900'],
      'utc' => ['%b %d %H:%M:%S', false, nil, 'Dec 31 20:00:00'],
    )
    def test_infer_year_with_timezone(data)
      format, localtime, timezone, text = data
      Timecop.freeze(Time.parse('2026-12-31 20:00:01 UTC'))

      with_timezone('America/Bogota') do
        parser = Fluent::TimeParser.new(format, localtime, timezone)
        assert_equal_event_time(event_time('2026-12-31 20:00:00 UTC'), parser.parse(text))
      end
    end

    def test_infer_year_with_mixed_time_type
      Timecop.freeze(Time.parse('2027-01-01 00:00:05 UTC'))

      with_timezone('UTC') do
        i = DummyForTimeParser.new
        i.configure(config_element('parse', '', {'time_type' => 'mixed',
                                                 'time_format_fallbacks' => ['unixtime', '%b %d %H:%M:%S']}))
        assert_equal_event_time(event_time('2026-12-31 23:59:59 UTC'), i.time_parser_create.parse('Dec 31 23:59:59'))
      end
    end

    # The next tests use %k, because Strptime reads the real clock and Timecop does not change it
    data(
      'within a day' => ['2026-12-31 00:00:02 UTC', '2027-01-01 00:00:02 UTC'],
      'more than a day' => ['2026-12-31 00:00:01 UTC', '2026-01-01 00:00:02 UTC'],
      'last week of December' => ['2026-12-28 12:00:00 UTC', '2026-01-01 00:00:02 UTC'],
    )
    def test_infer_next_year_only_within_a_day(data)
      now, expected = data
      Timecop.freeze(Time.parse(now))

      with_timezone('UTC') do
        parser = Fluent::TimeParser.new('%b %d %k:%M:%S')
        assert_equal_event_time(event_time(expected), parser.parse('Jan  1 00:00:02'))
      end
    end

    data(
      'within a day' => ['2026-12-30 15:00:00 UTC', '2026-12-31 15:00:00 UTC'],
      'more than a day' => ['2026-12-30 14:59:59 UTC', '2025-12-31 15:00:00 UTC'],
    )
    def test_infer_year_when_time_zone_is_ahead_of_local(data)
      now, expected = data

      with_timezone('Pacific/Honolulu') do
        Timecop.freeze(Time.parse(now).getlocal)
        parser = Fluent::TimeParser.new('%b %d %k:%M:%S', false, 'Asia/Tokyo')
        assert_equal_event_time(event_time(expected), parser.parse('Jan  1 00:00:00'))
      end
    end

    data(
      'year' => ['%Y %b %d', '2030 Dec 31', '2030-12-31 00:00:00 UTC'],
      'two-digit year' => ['%d/%b/%y', '31/Dec/30', '2030-12-31 00:00:00 UTC'],
      'year with modifier' => ['%d %b %EY', '31 Dec 2030', '2030-12-31 00:00:00 UTC'],
      'date with year' => ['%F %T', '2030-12-31 01:02:03', '2030-12-31 01:02:03 UTC'],
      'date with year and literal %b' => ['%%b %d %F %T', '%b 31 2030-12-31 01:02:03', '2030-12-31 01:02:03 UTC'],
    )
    def test_keep_given_year(data)
      format, text, expected = data
      Timecop.freeze(Time.parse('2027-01-01 00:00:05 UTC'))

      with_timezone('UTC') do
        assert_equal_event_time(event_time(expected), Fluent::TimeParser.new(format).parse(text))
      end
    end

    def test_time_only_format_is_today
      with_timezone('UTC') do
        today = Time.now
        time = Time.at(Fluent::TimeParser.new('%H:%M:%S').parse('01:02:03').to_i)
        omit 'the date changed during the test' if Time.now.day != today.day
        assert_equal([today.year, today.month, today.day, 1, 2, 3], [time.year, time.month, time.day, time.hour, time.min, time.sec])
      end
    end

    def test_invalid_time
      parser = Fluent::TimeParser.new('%b %d %H:%M:%S')
      e = assert_raise(Fluent::TimeParser::TimeParseError) { parser.parse('Foo 31 23:59:59') }
      assert_include(e.message, 'value = Foo 31 23:59:59,')
    end
  end
end
