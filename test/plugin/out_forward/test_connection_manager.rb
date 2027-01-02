require_relative '../../helper'
require 'fluent/test/driver/output'
require 'flexmock/test_unit'

require 'fluent/plugin/out_forward'
require 'fluent/plugin/out_forward/connection_manager'
require 'fluent/plugin/out_forward/socket_cache'

class ConnectionManager < Test::Unit::TestCase
  sub_test_case '#connect' do
    sub_test_case 'when socket_cache is nil' do
      test 'creates socket and does not close when block is not given' do
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) { sock = 'sock'; mock(sock).close.never; sock },
          socket_cache: nil,
        )

        mock.proxy(cm).connect_keepalive(anything).never
        sock, ri = cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil)
        assert_equal(sock, 'sock')
        assert_equal(ri.state, :established)
      end

      test 'creates socket and calls close when block is given' do
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) {
            sock = 'sock'
            mock(sock).close.once
            mock(sock).shutdown(:WR).once
            sock
          },
          socket_cache: nil,
        )

        mock.proxy(cm).connect_keepalive(anything).never
        cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil) do |sock, ri|
          assert_equal(sock, 'sock')
          assert_equal(ri.state, :established)
        end
      end

      test 'when secure is true, state is helo' do
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: true,
          connection_factory: -> (_, _, _) { sock = 'sock'; mock(sock).close.never; sock },
          socket_cache: nil,
        )

        mock.proxy(cm).connect_keepalive(anything).never
        sock, ri = cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil)
        assert_equal(sock, 'sock')
        assert_equal(ri.state, :helo)
      end

      test 'when passed ack' do
        sock = 'sock'
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) {
            mock(sock).close.never
            mock(sock).close_write.never
            sock
          },
          socket_cache: nil,
        )

        mock.proxy(cm).connect_keepalive(anything).never
        ack = mock('ack').enqueue(sock, send_failed: false).once.subject
        cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: ack) do |sock, ri|
          assert_equal(sock, 'sock')
          assert_equal(ri.state, :established)
        end
      end

      test 'waits for ack without rollback when block raises' do
        sock = 'sock'
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) {
            mock(sock).close.never
            mock(sock).close_write.never
            sock
          },
          socket_cache: nil,
        )

        ack = mock('ack').enqueue(sock, send_failed: true).once.subject
        assert_raise(RuntimeError.new('failed')) do
          cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: ack) do |_sock, _ri|
            raise 'failed'
          end
        end
      end

      test 'closes the socket and disables the node without waiting for ack when the send times out' do
        sock = 'sock'
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) {
            mock(sock).close.once
            mock(sock).shutdown(:WR).once
            sock
          },
          socket_cache: nil,
        )

        node = mock('node').disable!.once.subject
        ack = mock('ack').enqueue(anything, anything).never.subject
        stub(ack).node { node }
        assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
          cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: ack) do |_sock, _ri|
            raise Fluent::Plugin::ForwardOutput::SendTimeoutError
          end
        end
      end

      test 'waits for ack with rollback when block is left without an error' do
        sock = 'sock'
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) {
            mock(sock).close.never
            mock(sock).close_write.never
            sock
          },
          socket_cache: nil,
        )

        ack = mock('ack').enqueue(sock, send_failed: false).once.subject
        catch(:left) do
          cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: ack) do |_sock, _ri|
            throw :left
          end
        end
      end
    end

    sub_test_case 'when socket_cache exists' do
      test 'calls connect_keepalive' do
        cache = Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log)
        mock(cache).checkin('sock').never

        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) { sock = 'sock'; mock(sock).close.never; sock },
          socket_cache: cache,
        )

        mock.proxy(cm).connect_keepalive(host: 'host', port: 1234, hostname: 'hostname', ack: nil).once

        sock, ri = cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil)
        assert_equal(sock, 'sock')
        assert_equal(ri.state, :established)
      end

      test 'calls connect_keepalive and closes socket with block' do
        cache = Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log)
        mock(cache).checkin('sock').once

        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) { sock = 'sock'; mock(sock); sock },
          socket_cache: cache,
        )

        mock.proxy(cm).connect_keepalive(host: 'host', port: 1234, hostname: 'hostname', ack: nil).once

        cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil) do |sock, ri|
          assert_equal(sock, 'sock')
          assert_equal(ri.state, :established)
        end
      end

      test 'does not call dec_ref when ack is passed' do
        cache = Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log)
        mock(cache).checkin('sock').never
        sock = 'sock'
        ack = stub('ack').enqueue(sock).once.subject

        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) {
            mock(sock).close.never
            mock(sock).close_write.never
            sock
          },
          socket_cache: cache,
        )

        mock.proxy(cm).connect_keepalive(host: 'host', port: 1234, hostname: 'hostname', ack: ack).once
        cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: ack) do |sock, ri|
          assert_equal(sock, 'sock')
          assert_equal(ri.state, :established)
        end
      end

      test 'marks RequestInfo#reused false for fresh connections and true for pooled connections' do
        cache = Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log)
        cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
          log: $log,
          secure: false,
          connection_factory: -> (_, _, _) { Object.new },
          socket_cache: cache,
        )

        first_reused = nil
        cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil) do |_sock, ri|
          first_reused = ri.reused
        end
        second_reused = nil
        cm.connect(host: 'host', port: 1234, hostname: 'hostname', ack: nil) do |_sock, ri|
          second_reused = ri.reused
        end

        assert_false first_reused
        assert_true second_reused
      end
    end
  end

  sub_test_case '#discard' do
    test 'closes the socket directly when socket_cache is nil' do
      sock = 'sock'
      cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
        log: $log,
        secure: false,
        connection_factory: -> (_, _, _) { sock },
        socket_cache: nil,
      )

      mock(sock).shutdown(:WR).once
      mock(sock).close.once
      cm.discard(sock)
    end

    test 'revokes a keepalive socket instead of returning it to the reuse pool' do
      cache = Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log)
      mock(cache).revoke('sock').once
      mock(cache).checkin('sock').never

      cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
        log: $log,
        secure: false,
        connection_factory: -> (_, _, _) { 'sock' },
        socket_cache: cache,
      )

      cm.discard('sock')
    end

    test 'a discarded keepalive socket is not reused, unlike a checked-in one' do
      ack = Object.new
      def ack.enqueue(_sock); end

      # Baseline: a checked-in socket is returned to the pool and reused.
      reused = []
      reuse_cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
        log: $log,
        secure: false,
        connection_factory: -> (_, _, _) { s = "sock#{reused.size}"; reused << s; s },
        socket_cache: Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log),
      )
      reuse_cm.connect(host: 'host', port: 1234, hostname: 'name', ack: ack) { |_s, _ri| }
      reuse_cm.close('sock0')
      reuse_cm.connect(host: 'host', port: 1234, hostname: 'name', ack: ack) { |_s, _ri| }
      assert_equal(['sock0'], reused)

      # A discarded socket is dropped, so the next checkout builds a fresh one.
      discarded = []
      discard_cm = Fluent::Plugin::ForwardOutput::ConnectionManager.new(
        log: $log,
        secure: false,
        connection_factory: -> (_, _, _) { s = "sock#{discarded.size}"; discarded << s; s },
        socket_cache: Fluent::Plugin::ForwardOutput::SocketCache.new(10, $log),
      )
      discard_cm.connect(host: 'host', port: 1234, hostname: 'name', ack: ack) { |_s, _ri| }
      discard_cm.discard('sock0')
      discard_cm.connect(host: 'host', port: 1234, hostname: 'name', ack: ack) { |_s, _ri| }
      assert_equal(['sock0', 'sock1'], discarded)
    end
  end
end
