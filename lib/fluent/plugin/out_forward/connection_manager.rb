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
require 'fluent/plugin/out_forward/error'

module Fluent::Plugin
  class ForwardOutput < Output
    class ConnectionManager
      RequestInfo = Struct.new(:state, :shared_key_nonce, :auth, :reused)

      # @param log [Logger]
      # @param secure [Boolean]
      # @param connection_factory [Proc]
      # @param socket_cache [Fluent::ForwardOutput::SocketCache]
      def initialize(log:, secure:, connection_factory:, socket_cache:)
        @log = log
        @secure = secure
        @connection_factory = connection_factory
        @socket_cache = socket_cache
      end

      def stop
        @socket_cache && @socket_cache.clear
      end

      # @param ack [Fluent::Plugin::ForwardOutput::AckHandler::Ack|nil]
      def connect(host:, port:, hostname:, ack: nil, &block)
        if @socket_cache
          return connect_keepalive(host: host, port: port, hostname: hostname, ack: ack, &block)
        end

        @log.debug('connect new socket')
        socket = @connection_factory.call(host, port, hostname)
        request_info = RequestInfo.new(@secure ? :helo : :established, nil, nil, false)

        unless block_given?
          return [socket, request_info]
        end

        send_failed = false
        begin
          yield(socket, request_info)
        rescue SendTimeoutError
          # The server is not reading but keeps the connection, so the ack check would close the socket and
          # disable the node only after ack_response_timeout. With TLS 1.3, the wait can also block the ACK thread.
          # Disable the node now, as after other failed sends.
          ack.node.disable! if ack
          ack = nil
          raise
        rescue
          # The caller retries this send by itself. Other ways to leave the block, such as a killed thread, do not.
          send_failed = true
          raise
        ensure
          # A failed send also waits for the ack check, which disables the node. It only skips the rollback.
          # A timed out send does not wait, so its socket is closed here.
          if ack
            ack.enqueue(socket, send_failed: send_failed)
          else
            close_socket(socket)
          end
        end
      end

      def purge_obsolete_socks
        unless @socket_cache
          raise "Do not call this method without keepalive option"
        end
        @socket_cache.purge_obsolete_socks
      end

      def close(sock)
        if @socket_cache
          @socket_cache.checkin(sock)
        else
          close_socket(sock)
        end
      end

      # Drop a socket instead of returning it to the keepalive reuse pool.
      #
      # Used when a chunk's ack timed out or came back with a mismatched chunk
      # id: such a connection may still carry an in-flight/stale ack for a
      # previous chunk. Reusing it would let that stale ack be read against a
      # chunk sent on the reused socket, permanently offsetting every following
      # ack and flooding the log with 'ack in response and chunk id in sent data
      # are different' warnings (see #4057). Revoking removes it from the pool so
      # the next chunk uses a fresh connection with a clean ack stream.
      def discard(sock)
        if @socket_cache
          @socket_cache.revoke(sock)
        else
          close_socket(sock)
        end
      end

      private

      def close_socket(sock)
        # IO#close_write makes Ruby keep the GVL while close waits for SO_LINGER. shutdown does not.
        begin
          sock.respond_to?(:shutdown) ? sock.shutdown(:WR) : sock.close_write
        rescue StandardError
        end
        sock.close rescue nil
      end

      def connect_keepalive(host:, port:, hostname:, ack: nil)
        request_info = RequestInfo.new(:established, nil, nil, true)
        socket = @socket_cache.checkout_or([host, port, hostname]) do
          s = @connection_factory.call(host, port, hostname)
          request_info = RequestInfo.new(@secure ? :helo : :established, nil, nil, false) # overwrite if new connection
          s
        end

        unless block_given?
          return [socket, request_info]
        end

        ret = nil
        begin
          ret = yield(socket, request_info)
        rescue
          @socket_cache.revoke(socket)
          raise
        else
          if ack
            ack.enqueue(socket)
          else
            @socket_cache.checkin(socket)
          end
        end

        ret
      end
    end
  end
end
