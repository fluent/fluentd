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

require 'fluent/plugin/output'

module Fluent::Plugin
  class ForwardOutput < Output
    class Error < StandardError; end
    class NoNodesAvailable < Error; end
    class ConnectionClosedError < Error; end
    module WriteDisconnected
      attr_accessor :reused_connection
    end
    class SendTimeoutError < Error; end
    class HandshakeError < Error; end
    class HeloError < HandshakeError; end
    class PingpongError < HandshakeError; end
  end
end
