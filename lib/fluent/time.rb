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

require 'time'
require 'msgpack'
require 'strptime'
require 'fluent/timezone'
require 'fluent/configurable'
require 'fluent/config/error'

module Fluent
  class EventTime
    TYPE = 0
    FORMATTER = Strftime.new('%Y-%m-%d %H:%M:%S.%N %z')

    def initialize(sec, nsec = 0)
      @sec = sec
      @nsec = nsec
    end

    def ==(other)
      if other.is_a?(Fluent::EventTime)
        @sec == other.sec
      else
        @sec == other
      end
    end

    def sec
      @sec
    end

    def nsec
      @nsec
    end

    def to_int
      @sec
    end
    alias :to_i :to_int

    def to_f
      @sec + @nsec / 1_000_000_000.0
    end

    # for Time.at
    def to_r
      Rational(@sec * 1_000_000_000 + @nsec, 1_000_000_000)
    end

    # for > and others
    def coerce(other)
      [other, @sec]
    end

    def to_s
      @sec.to_s
    end

    begin
      # ruby 2.5 or later
      Time.at(0, 0, :nanosecond)

      def to_time
        Time.at(@sec, @nsec, :nanosecond)
      end
    rescue
      def to_time
        Time.at(Rational(@sec * 1_000_000_000 + @nsec, 1_000_000_000))
      end
    end

    def to_json(*args)
      @sec.to_s
    end

    def to_msgpack(io = nil)
      @sec.to_msgpack(io)
    end

    def to_msgpack_ext
      [@sec, @nsec].pack('NN')
    end

    def self.from_msgpack_ext(data)
      new(*data.unpack('NN'))
    end

    def self.from_time(time)
      Fluent::EventTime.new(time.to_i, time.nsec)
    end

    def self.eq?(a, b)
      return false unless a.class == b.class

      if a.is_a?(Fluent::EventTime)
        a.sec == b.sec && a.nsec == b.nsec
      else
        a == b
      end
    end

    def self.now
      time = Time.now
      Fluent::EventTime.new(time.to_i, time.nsec)
    end

    def self.parse(*args)
      from_time(Time.parse(*args))
    end

    ## TODO: For performance, implement +, -, and so on
    def method_missing(name, *args, &block)
      @sec.send(name, *args, &block)
    end

    def inspect
      FORMATTER.exec(Time.at(self))
    end
  end

  module TimeMixin
    TIME_TYPES = ['string', 'unixtime', 'float', 'mixed']

    TIME_PARAMETERS = [
      [:time_format, :string, {default: nil}],
      [:localtime, :bool, {default: true}],  # UTC if :localtime is false and :timezone is nil
      [:utc,       :bool, {default: false}], # to turn :localtime false
      [:timezone, :string, {default: nil}],
      [:time_format_fallbacks, :array, {default: []}], # try time_format, then try fallbacks
    ]
    TIME_FULL_PARAMETERS = [
      # To avoid to define :time_type twice (in plugin_helper/inject)
      [:time_type, :enum, {default: :string, list: TIME_TYPES.map(&:to_sym)}],
    ] + TIME_PARAMETERS

    module TimeParameters
      include Fluent::Configurable
      TIME_FULL_PARAMETERS.each do |name, type, opts|
        config_param(name, type, **opts)
      end

      def configure(conf)
        if conf.has_key?('localtime') || conf.has_key?('utc')
          if conf.has_key?('localtime')
            conf['localtime'] = Fluent::Config.bool_value(conf['localtime'])
          elsif conf.has_key?('utc')
            conf['localtime'] = !(Fluent::Config.bool_value(conf['utc']))
            # Specifying "localtime false" means using UTC in TimeFormatter
            # And specifying "utc" is different from specifying "timezone +0000"(it's not always UTC).
            # There are difference between "Z" and "+0000" in timezone formatting.
            # TODO: add kwargs to TimeFormatter to specify "using localtime", "using UTC" or "using specified timezone" in more explicit way
          end
        end

        super

        if conf.has_key?('localtime') && conf.has_key?('utc') && !(@localtime ^ @utc)
          raise Fluent::ConfigError, "both of utc and localtime are specified, use only one of them"
        end

        if conf.has_key?('time_type') and @time_type == :mixed
          if @time_format.nil? and @time_format_fallbacks.empty?
            raise Fluent::ConfigError, "time_type is :mixed but time_format and time_format_fallbacks is empty."
          end
        end

        Fluent::Timezone.validate!(@timezone) if @timezone
      end
    end

    module Parser
      def self.included(mod)
        mod.include TimeParameters
      end

      # infer_year: false is for values other than the time of an event, which can be in the future.
      def time_parser_create(type: @time_type, format: @time_format, timezone: @timezone, force_localtime: false, infer_year: true)
        return MixedTimeParser.new(type, format, @localtime, timezone, @utc, force_localtime, @time_format_fallbacks, infer_year: infer_year) if type == :mixed
        return NumericTimeParser.new(type) if type != :string
        return TimeParser.new(format, true, nil, infer_year: infer_year) if force_localtime

        localtime = @localtime && (timezone.nil? && !@utc)
        TimeParser.new(format, localtime, timezone, infer_year: infer_year)
      end
    end

    module Formatter
      def self.included(mod)
        mod.include TimeParameters
      end

      def time_formatter_create(type: @time_type, format: @time_format, timezone: @timezone, force_localtime: false)
        return NumericTimeFormatter.new(type) if type != :string
        return TimeFormatter.new(format, true, nil) if force_localtime

        localtime = @localtime && (timezone.nil? && !@utc)
        TimeFormatter.new(format, localtime, timezone)
      end
    end
  end

  class TimeParser
    class TimeParseError < StandardError; end

    YEAR_DIRECTIVES = %w[Y C y G g D F x c v s Q +].freeze
    MONTH_DIRECTIVES = %w[b B h m].freeze
    DAY_DIRECTIVES = %w[d e].freeze
    # How far ahead of now a time without year can be, for wrong clocks and time zones
    YEARLESS_TIME_TOLERANCE = 7 * 24 * 60 * 60
    # How far ahead a time can be to get the next year. With 7 days, old lines from early January would get it too
    NEXT_YEAR_TOLERANCE = 24 * 60 * 60

    # Returns true if format has a month and a day but no year, like the one of RFC 3164.
    def self.yearless_format?(format)
      directives = format.scan(/%[-0^#_:]*\d*[EO]?([a-zA-Z%+])/).flatten
      directives.intersect?(MONTH_DIRECTIVES) && directives.intersect?(DAY_DIRECTIVES) && !directives.intersect?(YEAR_DIRECTIVES)
    end

    NUMERIC_OFFSET = /\A(?:z|[+-]\d{2}(?::?\d{2}){0,2})\z/i

    # Returns true if format has a UTC offset or a time zone name: %z, %:z, %::z, %:::z or %Z.
    def self.format_with_timezone?(format)
      # %% is matched too, so that the z of %%z is not taken as a directive
      format.scan(/%(?:%|:{0,3}z|Z)/).any? { |directive| directive != '%%' }
    end

    def initialize(format = nil, localtime = true, timezone = nil, infer_year: true)
      if format.nil? && (timezone || !localtime)
        raise Fluent::ConfigError, "specifying timezone requires time format"
      end

      @cache1_key = nil
      @cache1_time = nil
      @cache2_key = nil
      @cache2_time = nil

      format_with_timezone = format && self.class.format_with_timezone?(format)

      utc_offset = case
                   when format_with_timezone then
                     nil
                   when timezone then
                     Fluent::Timezone.utc_offset(timezone)
                   when localtime then
                     nil
                   else
                     0 # utc
                   end

      strptime = format && (Strptime.new(format) rescue nil)

      # Without an offset, the text is read in the process time zone, whose clock can skip that time.
      # A format without a year still needs it, because the missing parts come from the current time.
      read_as_utc = strptime && utc_offset && format.match?(/%[Yy]/)
      strptime = Strptime.new("%z|#{format}") if read_as_utc

      @parse = case
               when format_with_timezone && strptime then ->(v){ Fluent::EventTime.from_time(strptime.exec(v)) }
               when format_with_timezone             then ->(v){ Fluent::EventTime.from_time(Time.strptime(v, format)) }
               when format == '%iso8601'             then ->(v){ Fluent::EventTime.from_time(Time.iso8601(v)) }
               when strptime then
                 if utc_offset.nil?
                   ->(v){ t = strptime.exec(v); Fluent::EventTime.new(t.to_i, t.nsec) }
                 elsif utc_offset.respond_to?(:call)
                   ->(v) { t = strptime.exec(v); sec = t.to_i + t.utc_offset; Fluent::EventTime.new(sec - utc_offset.call(sec), t.nsec) }
                 else
                   ->(v) { t = strptime.exec(v); Fluent::EventTime.new(t.to_i + t.utc_offset - utc_offset, t.nsec) }
                 end
               when format then
                 if utc_offset.nil?
                   ->(v){ t = Time.strptime(v, format); Fluent::EventTime.new(t.to_i, t.nsec) }
                 elsif utc_offset.respond_to?(:call)
                   ->(v){ t = strptime_as_utc(v, format); sec = t.to_i + t.utc_offset; Fluent::EventTime.new(sec - utc_offset.call(sec), t.nsec) }
                 else
                   ->(v){ t = strptime_as_utc(v, format); Fluent::EventTime.new(t.to_i + t.utc_offset - utc_offset, t.nsec) }
                 end
               else ->(v){ Fluent::EventTime.parse(v) }
               end

      if format_with_timezone && !format.match?(/%[zZ]/) && (timezone || !localtime)
        @parse = with_numeric_offset(@parse, format, timezone)
      end

      if read_as_utc
        parse = @parse
        @parse = ->(v){ parse.call("+0000|#{v}") }
      end

      if infer_year && format && self.class.yearless_format?(format)
        @parse = with_inferred_year(@parse, TimeParser.new("%Y #{format}", localtime, timezone))
      end
    end

    # Time.strptime reads a text without an offset in the process time zone, whose clock can skip that time.
    def strptime_as_utc(text, format)
      date = Date._strptime(text, format)
      return Time.strptime(text, format) unless date && date[:year] && date[:mon] && date[:mday] && !date[:seconds]

      Time.utc(date[:year], date[:mon], date[:mday], date[:hour], date[:min], date[:sec], (date[:sec_fraction] || 0) * 1_000_000)
    end
    private :strptime_as_utc

    # Takes the latest year that does not put the time in the future. The current year,
    # which parse uses, is wrong for a time in December that is parsed in January.
    def with_inferred_year(parse, parser_with_year)
      ->(v){
        time = parse.call(v)
        now = Time.now
        limit = now + YEARLESS_TIME_TOLERANCE
        next_year_limit = now + NEXT_YEAR_TOLERANCE
        # Parsing with a year can be much slower, so do it only when the year can differ.
        next time if time.sec <= limit.to_i && time.sec > limit.to_i - 365 * 24 * 60 * 60

        # A day later, because it can already be the next year in the time zone of v.
        year = (limit + 24 * 60 * 60).year
        current_year_sec = time.sec
        year.downto(year - 2) do |y|
          time = parser_with_year.parse("#{y} #{v}")
          break if time.sec <= (time.sec > current_year_sec ? next_year_limit : limit).to_i
        end
        time
      }
    end
    private :with_inferred_year

    # Uses the offset of the value only when it is numeric, such as +09:00, or Z.
    # Time.strptime reads an unknown time zone, such as JST, as the host's time zone without an error.
    def with_numeric_offset(parse, format, timezone)
      zone_offset = Fluent::Timezone.utc_offset(timezone)
      ->(v){
        next parse.call(v) if NUMERIC_OFFSET.match?(Date._strptime(v, format)&.fetch(:zone, nil))

        t = strptime_as_utc(v, format)
        sec = t.to_i + t.utc_offset
        offset = zone_offset.respond_to?(:call) ? zone_offset.call(sec) : zone_offset
        Fluent::EventTime.new(sec - offset, t.nsec)
      }
    end
    private :with_numeric_offset

    # TODO: new cache mechanism using format string
    def parse(value)
      unless value.is_a?(String)
        raise TimeParseError, "value must be string: #{value}"
      end

      if @cache1_key == value
        return @cache1_time
      elsif @cache2_key == value
        return @cache2_time
      else
        begin
          time = @parse.call(value)
        rescue => e
          raise TimeParseError, "invalid time format: value = #{value}, error_class = #{e.class.name}, error = #{e.message}"
        end
        @cache1_key = @cache2_key
        @cache1_time = @cache2_time
        @cache2_key = value
        @cache2_time = time
        return time
      end
    end
    alias :call :parse
  end

  class NumericTimeParser < TimeParser # to include TimeParseError
    def initialize(type, localtime = nil, timezone = nil)
      @cache1_key = @cache1_time = @cache2_key = @cache2_time = nil

      if type == :unixtime
        define_singleton_method(:parse, method(:parse_unixtime))
        define_singleton_method(:call, method(:parse_unixtime))
      else # :float
        define_singleton_method(:parse, method(:parse_float))
        define_singleton_method(:call, method(:parse_float))
      end
    end

    def parse_unixtime(value)
      unless value.is_a?(String) || value.is_a?(Numeric)
        raise TimeParseError, "value must be a string or a number: #{value}(#{value.class})"
      end

      if @cache1_key == value
        return @cache1_time
      elsif @cache2_key == value
        return @cache2_time
      end

      begin
        time = Fluent::EventTime.new(value.to_i)
      rescue => e
        raise TimeParseError, "invalid time format: value = #{value}, error_class = #{e.class.name}, error = #{e.message}"
      end
      @cache1_key = @cache2_key
      @cache1_time = @cache2_time
      @cache2_key = value
      @cache2_time = time
      time
    end

    # rough benchmark result to compare handmade parser vs Fluent::EventTime.from_time(Time.at(value.to_r))
    # full: with 9-digits of nsec after dot
    # msec: with 3-digits of msec after dot
    # 10_000_000 times loop on MacBookAir
    ## parse_by_myself(full): 12.162475 sec
    ## parse_by_myself(msec): 15.050435 sec
    ## parse_by_to_r  (full): 28.722362 sec
    ## parse_by_to_r  (msec): 28.232856 sec
    def parse_float(value)
      unless value.is_a?(String) || value.is_a?(Numeric)
        raise TimeParseError, "value must be a string or a number: #{value}(#{value.class})"
      end

      if @cache1_key == value
        return @cache1_time
      elsif @cache2_key == value
        return @cache2_time
      end

      begin
        text = value.to_s
        # Ruby can print a small Float in scientific notation. Apply the
        # exponent before truncating the fraction, without rounding through
        # a Float for string inputs. Three exponent digits cover Float's range.
        # Keep the old result outside EventTime's 32-bit seconds range.
        # A timestamp far in the future can prevent the buffer from flushing.
        if (text.include?('e'.freeze) || text.include?('E'.freeze)) &&
           /\A[+-]?(?:\d+(?:\.\d+)?|\.\d+)[eE][+-]?\d{1,3}\z/.match?(text) &&
           (seconds = Rational(text)).abs < 2**32
          sec, fraction = seconds.divmod(1)
          time = Fluent::EventTime.new(sec, (fraction * 1_000_000_000).to_i)
        else
          sec_s, nsec_s, _ = text.split('.', 3) # throw away second-dot and later
          nsec_s = nsec_s && nsec_s[0, 9] || '0' # nanoseconds: 9 digits at most
          nsec_s += '0' * (9 - nsec_s.size) if nsec_s.size < 9
          time = Fluent::EventTime.new(sec_s.to_i, nsec_s.to_i)
        end
      rescue => e
        raise TimeParseError, "invalid time format: value = #{value}, error_class = #{e.class.name}, error = #{e.message}"
      end
      @cache1_key = @cache2_key
      @cache1_time = @cache2_time
      @cache2_key = value
      @cache2_time = time
      time
    end
  end

  class TimeFormatter
    def initialize(format = nil, localtime = true, timezone = nil)
      # An empty cache slot is marked by a nil string, not by its key: 0 is a
      # valid timestamp, so a key can never say whether the slot is filled.
      @tc1 = 0
      @tc1_str = nil
      @tc2 = 0
      @tc2_str = nil
      # The slots of format_with_subsec. A slot keeps a time and its string in
      # one object, because threads can share a formatter.
      @subsec_cache1 = nil
      @subsec_cache2 = nil

      strftime = format && (Strftime.new(format) rescue nil)
      # %L and %N can have flags and a width. `%%` is an escaped percent.
      if format && format =~ /(?<!%)(%%)*%[-0^#_]*\d*[LN]/
        define_singleton_method(:format, method(:format_with_subsec))
        define_singleton_method(:call, method(:format_with_subsec))
      else
        define_singleton_method(:format, method(:format_without_subsec))
        define_singleton_method(:call, method(:format_without_subsec))
      end

      formatter = Fluent::Timezone.formatter(timezone, strftime ? strftime : format)
      @format_nocache = case
                        when formatter             then formatter
                        when strftime && localtime then ->(time){ strftime.exec(Time.at(time)) }
                        when format && localtime   then ->(time){ Time.at(time).strftime(format) }
                        when strftime              then ->(time){ strftime.exec(Time.at(time).utc) }
                        when format                then ->(time){ Time.at(time).utc.strftime(format) }
                        when localtime             then ->(time){ Time.at(time).iso8601 }
                        else                            ->(time){ Time.at(time).utc.iso8601 }
                        end
    end

    def format_without_subsec(time)
      if @tc1_str && @tc1 == time
        return @tc1_str
      elsif @tc2_str && @tc2 == time
        return @tc2_str
      else
        str = format_nocache(time)
        if @tc1 < @tc2
          @tc1 = time
          @tc1_str = str
        else
          @tc2 = time
          @tc2_str = str
        end
        return str
      end
    end

    def format_with_subsec(time)
      time1, str1 = @subsec_cache1
      time2, str2 = @subsec_cache2
      if str1 && Fluent::EventTime.eq?(time1, time)
        return str1
      elsif str2 && Fluent::EventTime.eq?(time2, time)
        return str2
      else
        str = format_nocache(time)
        @subsec_cache1 = @subsec_cache2
        @subsec_cache2 = [time, str]
        return str
      end
    end

    ## Dynamically defined in #initialize
    # def format(time)
    # end

    def format_nocache(time)
      @format_nocache.call(time)
    end
  end

  class NumericTimeFormatter < TimeFormatter
    def initialize(type, localtime = nil, timezone = nil)
      @cache1_key = @cache1_time = @cache2_key = @cache2_time = nil

      if type == :unixtime
        define_singleton_method(:format, method(:format_unixtime))
        define_singleton_method(:call, method(:format_unixtime))
      else # :float
        define_singleton_method(:format, method(:format_float))
        define_singleton_method(:call, method(:format_float))
      end
    end

    def format_unixtime(time)
      time.to_i.to_s
    end

    def format_float(time)
      if time.is_a?(Fluent::EventTime) || time.is_a?(Time)
        # 10.015 secs for 10_000_000 times call on MacBookAir
        nsec_s = time.nsec.to_s
        nsec_s = nsec_s.rjust(9, '0') if nsec_s.size < 9
        "#{time.to_i}.#{nsec_s}"
      else # integer (or float?)
        time.to_f.to_s
      end
    end
  end

  # MixedTimeParser is available when time_type is set to :mixed
  #
  # Use Case 1: primary format is specified explicitly in time_format
  #  time_type mixed
  #  time_format %iso8601
  #  time_format_fallbacks unixtime
  # Use Case 2: time_format is omitted
  #  time_type mixed
  #  time_format_fallbacks %iso8601, unixtime
  #
  class MixedTimeParser < TimeParser # to include TimeParseError
    def initialize(type, format = nil, localtime = nil, timezone = nil, utc = nil, force_localtime = nil, fallbacks = [], infer_year: true)
      @parsers = []
      fallbacks.unshift(format).each do |fallback|
        next unless fallback
        case fallback
        when 'unixtime', 'float'
          @parsers << NumericTimeParser.new(fallback, localtime, timezone)
        else
          if force_localtime
            @parsers << TimeParser.new(fallback, true, nil, infer_year: infer_year)
          else
            localtime = localtime && (timezone.nil? && !utc)
            @parsers << TimeParser.new(fallback, localtime, timezone, infer_year: infer_year)
          end
        end
      end
    end

    def parse(value)
      @parsers.each do |parser|
        begin
          Float(value) if parser.class == Fluent::NumericTimeParser
        rescue
          next
        end
        begin
          return parser.parse(value)
        rescue
          # skip TimeParseError
        end
      end
      fallback_class = @parsers.collect do |parser| parser.class end.join(",")
      raise TimeParseError, "invalid time format: value = #{value}, even though fallbacks: #{fallback_class}"
    end
  end

end
