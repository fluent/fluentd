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

module Fluent
  module Compat
    module StringUtil
      def match_regexp(regexp, string)
        begin
          return regexp.match(string)
        rescue ArgumentError => e
          raise e unless e.message.index("invalid byte sequence in".freeze).zero?
          $log.info "invalid byte sequence is replaced in `#{string}`"
          string = string.scrub('?')
          retry
        rescue Encoding::CompatibilityError
          # in_tcp and in_tail pass lines on as binary strings, so a record value can be
          # one. A UTF-8 regexp, such as one with \p{Alpha}, can't match a binary string
          # that has non-ASCII bytes. Retry with a UTF-8 copy when those bytes are valid
          # UTF-8, as RegexpParser#parse does. Other incompatible input still raises, and
          # the copy is no longer binary, so the retry can't come back here.
          raise unless string.encoding == Encoding::ASCII_8BIT && regexp.encoding == Encoding::UTF_8

          utf8_string = string.dup.force_encoding(Encoding::UTF_8)
          raise unless utf8_string.valid_encoding?

          string = utf8_string
          retry
        end
        return true
      end
      module_function :match_regexp
    end
  end
end
