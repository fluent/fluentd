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
    # The output of a command can have any bytes in it, and fluentd's own log
    # events can go to outputs that make JSON, so bytes that are not valid UTF-8
    # must not stay in a log event field as they are.
    module ExecLogUtil
      private

      # Raising here would end the reading of the command output.
      def loggable_record(record)
        JSON.generate(record)
      rescue JSON::JSONError, EncodingError
        record.inspect
      end

      def loggable_message(msg)
        return msg if msg.ascii_only?

        utf8_msg = msg.dup.force_encoding(Encoding::UTF_8)
        utf8_msg.valid_encoding? ? utf8_msg : msg.dump
      end

      # The error message can have the received data in it, and Log#event puts
      # Exception#inspect into the log event as it is.
      def loggable_error(e)
        return e if e.message.ascii_only?

        # Exception#exception raises FrozenError on a frozen exception.
        e.dup.exception(loggable_message(e.message))
      end
    end
  end
end
