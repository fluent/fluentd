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

require 'json'

module Fluent
  module Plugin
    module JSONGenerator
      MAX_NESTING = 100

      # JSON.generate raises an error for a string that is not valid UTF-8,
      # and since json 3.1 also for a binary string with valid UTF-8 bytes.
      def self.generate(record)
        JSON.generate(record)
      rescue JSON::GeneratorError
        JSON.generate(to_utf8(record))
      end

      def self.to_utf8(value, depth = 0)
        # JSON.generate has the same limit, but it runs after this method.
        raise JSON::NestingError, "nesting of #{depth} is too deep" if depth > MAX_NESTING

        case value
        when String
          return value if value.ascii_only?

          value = value.dup.force_encoding(Encoding::UTF_8) if value.encoding == Encoding::BINARY
          value.encode(Encoding::UTF_8, invalid: :replace, undef: :replace)
        when Hash
          value.to_h { |k, v| [k.is_a?(String) ? to_utf8(k) : k, to_utf8(v, depth + 1)] }
        when Array
          value.map { |v| to_utf8(v, depth + 1) }
        else
          value
        end
      end
      private_class_method :to_utf8
    end
  end
end
