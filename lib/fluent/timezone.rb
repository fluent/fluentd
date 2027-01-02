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

require 'tzinfo'

require 'fluent/config/error'

# For v0.12. Will be removed after v2
module IntegerExt
  refine Integer do
    def to_time
      Time.at(self)
    end
  end
end

module Fluent
  class Timezone
    # [+-]HH:MM, [+-]HHMM, [+-]HH, with HH in 00..23 and MM in 00..59
    NUMERIC_PATTERN = %r{\A[+-](?:[01]\d|2[0-3])(?::?[0-5]\d)?\z}

    # Region/Zone, Region/Zone/Zone
    NAME_PATTERN = %r{\A[^/]+/[^/]+(/[^/]+)?\z}

    # Validate the format of the specified timezone.
    #
    # Valid formats are as follows. Note that timezone abbreviations
    # such as PST and JST are not supported intentionally.
    #
    #   1. [+-]HH:MM         (e.g. "+09:00")
    #   2. [+-]HHMM          (e.g. "+0900")
    #   3. [+-]HH            (e.g. "+09")
    #   4. Region/Zone       (e.g. "Asia/Tokyo")
    #   5. Region/Zone/Zone  (e.g. "America/Argentina/Buenos_Aires")
    #
    # In the numeric forms, HH must be 00..23 and MM must be 00..59.
    # Time.zone_offset does not check these ranges. It reads "+09:60" as
    # "+10:00", and Time#localtime rejects offsets of 24 hours or more.
    #
    # In the 4th and 5th cases, it is checked whether the specified
    # timezone exists in the timezone database.
    #
    # When the given timezone is valid, true is returned. Otherwise,
    # false is returned. When nil is given, false is returned.
    def self.validate(timezone)
      # If the specified timezone is nil.
      if timezone.nil?
        # Invalid.
        return false
      end

      # [+-]HH:MM, [+-]HHMM, [+-]HH
      if NUMERIC_PATTERN === timezone
        # Valid. It can be parsed by Time.zone_offset method.
        return true
      end

      # Region/Zone, Region/Zone/Zone
      if NAME_PATTERN === timezone
        begin
          # Get a Timezone instance for the specified timezone.
          TZInfo::Timezone.get(timezone)
        rescue
          # Invalid. The string does not exist in the timezone database.
          return false
        else
          # Valid. The string was found in the timezone database.
          return true
        end
      else
        # Invalid. Timezone abbreviations are not supported.
        return false
      end
    end

    # Validate the format of the specified timezone.
    #
    # The implementation of this method calls validate(timezone) method
    # to check whether the given timezone is valid. When invalid, this
    # method raises a ConfigError.
    def self.validate!(timezone)
      unless validate(timezone)
        raise ConfigError, "Unsupported timezone '#{timezone}'"
      end
    end

    # Create a formatter for a timezone and optionally a format.
    #
    # The formatter takes a time in seconds (an Integer), an EventTime or a
    # Time; it converts an Integer with Time.at and asks anything else for
    # its own to_time. The conversion is written in each Proc so that it
    # does not depend on the Proc's self.
    #
    # An Proc object is returned. If the given timezone is invalid,
    # nil is returned.
    def self.formatter(timezone = nil, format = nil)
      if timezone.nil?
        return nil
      end

      # [+-]HH:MM, [+-]HHMM, [+-]HH
      if NUMERIC_PATTERN === timezone
        offset = Time.zone_offset(timezone)

        case
        when format.is_a?(String)
          return Proc.new {|time|
            (Integer === time ? Time.at(time) : time.to_time).localtime(offset).strftime(format)
          }
        when format.is_a?(Strftime)
          return Proc.new {|time|
            format.exec((Integer === time ? Time.at(time) : time.to_time).localtime(offset))
          }
        else
          return Proc.new {|time|
            (Integer === time ? Time.at(time) : time.to_time).localtime(offset).iso8601
          }
        end
      end

      # Region/Zone, Region/Zone/Zone
      if NAME_PATTERN === timezone
        begin
          tz = TZInfo::Timezone.get(timezone)
        rescue
          return nil
        end

        case
        when format.is_a?(String)
          return Proc.new {|time|
            time = Integer === time ? Time.at(time) : time.to_time
            time.localtime(tz.period_for_utc(time.getutc).utc_total_offset).strftime(format)
          }
        when format.is_a?(Strftime)
          return Proc.new {|time|
            time = Integer === time ? Time.at(time) : time.to_time
            format.exec(time.localtime(tz.period_for_utc(time.getutc).utc_total_offset))
          }
        else
          return Proc.new {|time|
            time = Integer === time ? Time.at(time) : time.to_time
            time.localtime(tz.period_for_utc(time.getutc).utc_total_offset).iso8601
          }
        end
      end

      return nil
    end

    def self.utc_offset(timezone)
      return 0 if timezone.nil?

      case timezone
      when NUMERIC_PATTERN
        Time.zone_offset(timezone)
      when NAME_PATTERN
        tz = TZInfo::Timezone.get(timezone)
        ->(time) {
          tz.period_for_utc((Integer === time ? Time.at(time) : time.to_time).getutc).utc_total_offset
        }
      end
    end

    # Like utc_offset, but the Proc for a region takes a local time, as the seconds
    # that the same date and time has in UTC.
    def self.local_utc_offset(timezone)
      return utc_offset(timezone) unless NAME_PATTERN === timezone

      tz = TZInfo::Timezone.get(timezone)
      ->(local_sec) {
        local_time = Time.at(local_sec).utc
        # As Time.local does, use the later one of a time that occurs twice,
        # and the offset before the change for a time that the clock skipped.
        period = tz.periods_for_local(local_time).last || tz.period_for_utc(local_time - 24 * 60 * 60)
        period.utc_total_offset
      }
    end
  end
end
