#
# Fluentd
#
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#
#        http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
#

require_relative 'helper'
require 'fluent/timezone'

class TimezoneTest < ::Test::Unit::TestCase
  # [+-]HH, [+-]HHMM and [+-]HH:MM with HH in 00..23 and MM in 00..59.
  VALID = [
    '+00', '-00', '+09', '-09', '+23', '-23',
    '+09:00', '-05:30', '+00:01', '+23:59', '-23:59', '+14:00', '-12:00',
    '+0900', '-0530', '+2359', '-2359',
  ]

  # An offset that is not a valid time of day. Either it carries into the hours
  # and silently means a different offset, or it leaves the range Time#localtime
  # can apply and fails on every record.
  INVALID = [
    '+09:60', '+0960', '+00:75', '-05:99', '+23:60',
    '+24:00', '-24:00', '+99:99', '-99:99', '+2400',
  ]

  def test_validate_accepts_offsets_within_a_day
    VALID.each do |timezone|
      assert_true Fluent::Timezone.validate(timezone), "#{timezone} should be valid"
    end
  end

  def test_validate_rejects_offsets_outside_a_day
    INVALID.each do |timezone|
      assert_false Fluent::Timezone.validate(timezone), "#{timezone} should be invalid"
      assert_raise(Fluent::ConfigError.new("Unsupported timezone '#{timezone}'")) do
        Fluent::Timezone.validate!(timezone)
      end
    end
  end

  def test_utc_offset_resolves_the_offsets_time_can_apply
    VALID.each do |timezone|
      offset = Fluent::Timezone.utc_offset(timezone)
      assert_true offset.is_a?(Integer), "#{timezone} does not resolve to an offset: #{offset.inspect}"
      assert_true offset.abs < 86400, "#{timezone} resolves out of range: #{offset}"
    end

    assert_equal 32400, Fluent::Timezone.utc_offset('+09:00')
    assert_equal 32400, Fluent::Timezone.utc_offset('+0900')
    assert_equal 32400, Fluent::Timezone.utc_offset('+09')
    assert_equal(-19800, Fluent::Timezone.utc_offset('-0530'))

    INVALID.each do |timezone|
      assert_nil Fluent::Timezone.utc_offset(timezone), "#{timezone} must not resolve to an offset"
    end
  end

  def test_formatter_builds_a_formatter_for_valid_offsets
    formatter = Fluent::Timezone.formatter('+09:00', '%Y-%m-%dT%H:%M:%S%z')
    assert_not_nil formatter
    assert_equal '1970-01-01T09:00:00+0900', formatter.call(0)

    # '+09:60' means ten o'clock UTC only because the minutes are carried, so it
    # must not be accepted as a stand-in for '+10:00'.
    assert_nil Fluent::Timezone.formatter('+09:60', '%Y-%m-%dT%H:%M:%S%z')
  end

  # A formatter takes an Integer (seconds), an EventTime or a Time.
  TIMES = [0, Fluent::EventTime.new(0), Time.at(0)]

  def test_formatter_takes_integer_event_time_and_time
    {
      ['+09:00', '%Y-%m-%dT%H:%M:%S%z'] => '1970-01-01T09:00:00+0900',
      ['+09:00', Strftime.new('%Y-%m-%dT%H:%M:%S%z')] => '1970-01-01T09:00:00+0900',
      ['+09:00', nil] => '1970-01-01T09:00:00+09:00',
      ['Asia/Tokyo', '%Y-%m-%dT%H:%M:%S%z'] => '1970-01-01T09:00:00+0900',
      ['Asia/Tokyo', Strftime.new('%Y-%m-%dT%H:%M:%S%z')] => '1970-01-01T09:00:00+0900',
      ['Asia/Tokyo', nil] => '1970-01-01T09:00:00+09:00',
    }.each do |(timezone, format), expected|
      formatter = Fluent::Timezone.formatter(timezone, format)
      TIMES.each do |time|
        assert_equal expected, formatter.call(time), "#{timezone} #{format.inspect} #{time.inspect}"
      end
    end
  end

  def test_formatter_does_not_depend_on_its_self
    ['+09:00', 'Asia/Tokyo'].each do |timezone|
      formatter = Fluent::Timezone.formatter(timezone, '%Y-%m-%dT%H:%M:%S%z')
      TIMES.each do |time|
        assert_equal '1970-01-01T09:00:00+0900', Object.new.instance_exec(time, &formatter), "#{timezone} #{time.inspect}"
      end
    end
    offset = Fluent::Timezone.utc_offset('Asia/Tokyo')
    assert_equal 32400, Object.new.instance_exec(0, &offset)
  end

  def test_utc_offset_of_a_region_takes_integer_event_time_and_time
    offset = Fluent::Timezone.utc_offset('Asia/Tokyo')
    TIMES.each do |time|
      assert_equal 32400, offset.call(time), time.inspect
    end
  end

  def test_formatter_with_a_zone_name_around_daylight_saving_time
    format = '%Y-%m-%dT%H:%M:%S%z'
    # DST starts at 1678604400 (2023-03-12 07:00 UTC) in America/New_York.
    times = [1678604399, 1678604400, 1678622400]
    # The process time zone must not be UTC. In UTC, the result is correct without getutc.
    with_timezone('UTC-09') do
      {
        format => ['2023-03-12T01:59:59-0500', '2023-03-12T03:00:00-0400', '2023-03-12T08:00:00-0400'],
        Strftime.new(format) => ['2023-03-12T01:59:59-0500', '2023-03-12T03:00:00-0400', '2023-03-12T08:00:00-0400'],
        nil => ['2023-03-12T01:59:59-05:00', '2023-03-12T03:00:00-04:00', '2023-03-12T08:00:00-04:00'],
      }.each do |f, expected|
        formatter = Fluent::Timezone.formatter('America/New_York', f)
        assert_equal expected, times.map { |time| formatter.call(time) }, f.inspect
      end

      offset = Fluent::Timezone.utc_offset('America/New_York')
      assert_equal [-18000, -14400, -14400], times.map { |time| offset.call(time) }
    end
  end
end
