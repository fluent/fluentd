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

require 'psych'
require 'json'
require 'fluent/config/error'
require 'fluent/config/yaml_parser/fluent_value'

# Based on https://github.com/eagletmt/hako/blob/34cdde06fe8f3aeafd794be830180c3cedfbb4dc/lib/hako/yaml_loader.rb

module Fluent
  module Config
    module YamlParser
      class Loader
        INCLUDE_TAG = 'tag:include'.freeze
        FLUENT_JSON_TAG = 'tag:fluent/json'.freeze
        FLUENT_STR_TAG = 'tag:fluent/s'.freeze
        SHOVEL = '<<'.freeze

        def initialize(context = Kernel.binding, on_file_parsed: nil)
          @context = context
          @current_path = nil
          @on_file_parsed = on_file_parsed
        end

        # @param [String] path
        # @return [Hash]
        def load(path)
          class_loader = Psych::ClassLoader.new
          scanner = Psych::ScalarScanner.new(class_loader)

          visitor = Visitor.new(scanner, class_loader)

          visitor._register_domain(INCLUDE_TAG) do |_, val|
            eval_include(Pathname.new(val), path.parent)
          end

          visitor._register_domain(FLUENT_JSON_TAG) do |_, val|
            Fluent::Config::YamlParser::FluentValue::JsonValue.new(val)
          end

          visitor._register_domain(FLUENT_STR_TAG) do |_, val|
            Fluent::Config::YamlParser::FluentValue::StringValue.new(val, @context)
          end

          config = path.open do |f|
            doc = Psych.parse(f)
            result = doc ? visitor.accept(doc) : nil
            result.nil? ? {} : result
          end

          @on_file_parsed&.call(File.expand_path(path.to_s))

          config
        end

        def eval_include(path, parent)
          if path.relative?
            pattern = parent.join(path)
          else
            pattern = path
          end
          # A single file keeps its own shape; only glob matches are aggregated.
          return load(pattern) if File.file?(pattern)

          result = []
          Dir.glob(pattern).sort.each do |path|
            loaded = load(Pathname.new(path))
            if loaded.is_a?(Hash)
              result.push(loaded)
            else
              result.concat(loaded)
            end
          end
          result
        rescue SystemCallError => e
          parse_error = ConfigParseError.new("include error #{path} - #{e}")
          parse_error.set_backtrace(e.backtrace)
          raise parse_error
        end

        class Visitor < Psych::Visitors::ToRuby
          def initialize(scanner, class_loader)
            super(scanner, class_loader)
          end

          def _register_domain(name, &block)
            @domain_types.merge!({ name => [name, block] })
          end

          def revive_hash(hash, o)
            super(hash, o).tap do |r|
              if r[SHOVEL].is_a?(Array) && r[SHOVEL].all?(Hash)
                r[SHOVEL] = r[SHOVEL].reverse_each.reduce({}) { |a, e| a.merge!(e) }
              end
              if r[SHOVEL].is_a?(Hash)
                h2 = {}
                r.each do |k, v|
                  if k == SHOVEL
                    h2.merge!(v)
                  else
                    h2[k] = v
                  end
                end
                r.replace(h2)
              end
            end
          end
        end
      end
    end
  end
end
