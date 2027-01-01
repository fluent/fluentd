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

require 'fluent/plugin/parser'
require 'fluent/plugin/parser_regexp'

module Fluent
  module Plugin
    class MultilineParser < Parser
      Plugin.register_parser('multiline', self)

      desc 'Specify regexp pattern for start line of multiple lines'
      config_param :format_firstline, :string, default: nil
      desc 'Enable an option returning line as unmatched_line'
      config_param :unmatched_lines, :bool, default: nil

      FORMAT_MAX_NUM = 20

      class MultilineRegexpParser < Fluent::Plugin::RegexpParser
        def parse(text)
          m = begin
            @expression.match(text)
          rescue Encoding::CompatibilityError
            utf8_text = RegexpParser.utf8_text_for_retry(@expression, text)
            raise unless utf8_text

            @expression.match(utf8_text)
          end
          unless m
            yield nil, nil
            return m
          end

          r = {}
          m.names.each do |name|
            if (value = m[name])
              r[name] = value
            end
          end

          time, record = convert_values(parse_time(r), r)

          yield(time, record)
          m
        end
      end

      def configure(conf)
        super

        formats = parse_formats(conf).compact.map { |f| f[1..-2] }.join
        begin
          regexp = Regexp.new(formats, Regexp::MULTILINE)
          if regexp.named_captures.empty?
            raise "No named captures"
          end
          regexp_conf = Fluent::Config::Element.new("", "", { "expression" => "/#{formats}/m" }, [])
          @parser = Fluent::Plugin::MultilineParser::MultilineRegexpParser.new
          @parser.configure(conf + regexp_conf)
        rescue => e
          raise Fluent::ConfigError, "Invalid regexp '#{formats}': #{e}"
        end

        if @format_firstline
          check_format_regexp(@format_firstline, 'format_firstline')
          @firstline_regex = Regexp.new(@format_firstline[1..-2])
        end
      end

      def parse(text, &block)
        loop do
          reported = false
          m =
            if @unmatched_lines
              @parser.call(text) do |time, record|
                if time && record
                  yield(time, record)
                else
                  reported = true
                  yield(Fluent::EventTime.now, { 'unmatched_line' => text })
                end
              end
            else
              @parser.call(text, &block)
            end

          return if m.nil?

          next_text = m.post_match
          if next_text.start_with?("\n")
            next_text = next_text[1..-1]
          end

          return if next_text.empty?
          if next_text.bytesize >= m.string.bytesize
            # The match consumed nothing, so matching again would never end.
            if !@unmatched_lines
              yield(nil, nil)
            elsif !reported
              yield(Fluent::EventTime.now, { 'unmatched_line' => next_text })
            end
            return
          end
          text = next_text
        end
      end

      def has_firstline?
        !!@format_firstline
      end

      def firstline?(text)
        @firstline_regex.match?(text)
      rescue Encoding::CompatibilityError
        utf8_text = RegexpParser.utf8_text_for_retry(@firstline_regex, text)
        raise unless utf8_text

        @firstline_regex.match?(utf8_text)
      end

      private

      def parse_formats(conf)
        check_format_range(conf)

        prev_format = nil
        (1..FORMAT_MAX_NUM).map { |i|
          format = conf["format#{i}"]
          if (i > 1) && prev_format.nil? && !format.nil?
            raise Fluent::ConfigError, "Jump of format index found. format#{i - 1} is missing."
          end
          prev_format = format
          next if format.nil?

          check_format_regexp(format, "format#{i}")
          format
        }
      end

      def check_format_range(conf)
        invalid_formats = conf.keys.select { |k|
          m = k.match(/^format(\d+)$/)
          m ? !((1..FORMAT_MAX_NUM).include?(m[1].to_i)) : false
        }
        unless invalid_formats.empty?
          raise Fluent::ConfigError, "Invalid formatN found. N should be 1 - #{FORMAT_MAX_NUM}: " + invalid_formats.join(",")
        end
      end

      def check_format_regexp(format, key)
        if format.size >= 2 && format[0] == '/' && format[-1] == '/'
          begin
            Regexp.new(format[1..-2], Regexp::MULTILINE)
          rescue => e
            raise Fluent::ConfigError, "Invalid regexp in #{key}: #{e}"
          end
        else
          raise Fluent::ConfigError, "format should be Regexp, need //, in #{key}: '#{format}'"
        end
      end
    end
  end
end
