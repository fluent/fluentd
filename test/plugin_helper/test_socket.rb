require_relative '../helper'
require 'fluent/plugin_helper/socket'
require 'fluent/plugin/base'

require 'socket'
require 'openssl'
require 'tempfile'

class SocketHelperTest < Test::Unit::TestCase
  CERT_DIR = File.expand_path(File.dirname(__FILE__) + '/data/cert/without_ca')
  CA_CERT_DIR = File.expand_path(File.dirname(__FILE__) + '/data/cert/with_ca')
  CERT_CHAINS_DIR = File.expand_path(File.dirname(__FILE__) + '/data/cert/cert_chains')

  def setup
    @port = unused_port(protocol: :tcp)
  end

  def teardown
    @port = nil
  end

  class SocketHelperTestPlugin < Fluent::Plugin::TestBase
    helpers :socket
  end

  class EchoTLSServer
    def initialize(port, host: '127.0.0.1', cert_path: nil, private_key_path: nil, ca_path: nil)
      server = TCPServer.open(host, port)
      ctx = OpenSSL::SSL::SSLContext.new
      ctx.cert = OpenSSL::X509::Certificate.new(File.read(cert_path)) if cert_path

      cert_store = OpenSSL::X509::Store.new
      cert_store.set_default_paths
      cert_store.add_file(ca_path) if ca_path
      ctx.cert_store = cert_store

      ctx.key = OpenSSL::PKey::RSA.new(File.read(private_key_path)) if private_key_path
      ctx.verify_mode = OpenSSL::SSL::VERIFY_PEER
      ctx.verify_hostname = false

      @server = OpenSSL::SSL::SSLServer.new(server, ctx)
      @thread = nil
      @r, @w = IO.pipe
    end

    def start
      do_start

      if block_given?
        begin
          yield
          @thread.join(5)
        ensure
          stop
        end
      end
    end

    def stop
      unless @w.closed?
        @w.write('stop')
      end

      [@server, @w, @r].each do |s|
        next if s.closed?
        s.close
      end

      @thread.join(5)
    end

    private

    def do_start
      @thread = Thread.new(@server) do |s|
        socks, _, _ = IO.select([s.to_io, @r], nil, nil)

        unless socks.include?(@r)
          begin
            sock = s.accept
            buf = sock.readpartial(1024)
            sock.write(buf)
          rescue EOFError, OpenSSL::SSL::SSLError, SystemCallError
          ensure
            sock.close if sock
          end
        end
      end
    end
  end

  def create_san_certificate(subject_alt_name)
    key = OpenSSL::PKey::RSA.new(2048)
    cert = OpenSSL::X509::Certificate.new
    cert.version = 2
    cert.serial = 1
    cert.subject = OpenSSL::X509::Name.parse('/CN=server.testing.fluentd.org')
    cert.issuer = cert.subject
    cert.public_key = key.public_key
    cert.not_before = Time.now
    cert.not_after = Time.now + 3600

    extension_factory = OpenSSL::X509::ExtensionFactory.new
    extension_factory.subject_certificate = cert
    extension_factory.issuer_certificate = cert
    cert.add_extension(extension_factory.create_extension('subjectAltName', subject_alt_name))
    cert.sign(key, OpenSSL::Digest::SHA256.new)

    [cert, key]
  end

  def write_tempfile(contents)
    file = Tempfile.new('fluentd-test-cert')
    file.write(contents)
    file.flush
    file
  end

  def with_san_certificate(subject_alt_name)
    cert, key = create_san_certificate(subject_alt_name)
    cert_file = write_tempfile(cert.to_pem)
    private_key_file = write_tempfile(key.to_pem)

    begin
      yield cert_file.path, private_key_file.path
    ensure
      cert_file.close!
      private_key_file.close!
    end
  end

  def with_ip_san_certificate(ip_address, &block)
    with_san_certificate("IP:#{ip_address}", &block)
  end

  test 'with self-signed cert/key pair' do
    cert_path = File.join(CERT_DIR, 'cert.pem')
    private_key_path = File.join(CERT_DIR, 'cert-key.pem')

    EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
      client = SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, verify_fqdn: false, cert_paths: [cert_path])
      client.write('hello')
      assert_equal 'hello', client.readpartial(100)
      client.close
    end
  end

  test 'with cert/key signed by self-signed CA' do
    cert_path = File.join(CA_CERT_DIR, 'cert.pem')
    private_key_path = File.join(CA_CERT_DIR, 'cert-key.pem')

    ca_cert_path = File.join(CA_CERT_DIR, 'ca-cert.pem')

    EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
      client = SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, verify_fqdn: false, cert_paths: [ca_cert_path])
      client.write('hello')
      assert_equal 'hello', client.readpartial(100)
      client.close
    end
  end

  test 'with cert/key signed by self-signed CA in server and client cert chain' do
    cert_path = File.join(CERT_DIR, 'cert.pem')
    private_key_path = File.join(CERT_DIR, 'cert-key.pem')

    client_ca_cert_path = File.join(CERT_CHAINS_DIR, 'ca-cert.pem')
    client_cert_path = File.join(CERT_CHAINS_DIR, 'cert.pem')
    client_private_key_path = File.join(CERT_CHAINS_DIR, 'cert-key.pem')

    EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path, ca_path: client_ca_cert_path).start do
      client = SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, verify_fqdn: false, cert_path: client_cert_path, private_key_path: client_private_key_path, cert_paths: [cert_path])
      client.write('hello')
      assert_equal 'hello', client.readpartial(100)
      client.close
    end
  end

  test 'with IP address subjectAltName' do
    with_ip_san_certificate('127.0.0.1') do |cert_path, private_key_path|
      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        client = SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, cert_paths: [cert_path])
        client.write('hello')
        assert_equal 'hello', client.readpartial(100)
        client.close
      end
    end
  end

  test 'with mismatched IP address subjectAltName' do
    with_ip_san_certificate('127.0.0.2') do |cert_path, private_key_path|
      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        error = assert_raise(OpenSSL::SSL::SSLError) do
          SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, cert_paths: [cert_path])
        end
        assert_match(/"127\.0\.0\.1" does not match the server certificate/, error.message)
      end
    end
  end

  test 'with IP address in DNS subjectAltName' do
    with_san_certificate('DNS:127.0.0.1') do |cert_path, private_key_path|
      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        error = assert_raise(OpenSSL::SSL::SSLError) do
          SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, cert_paths: [cert_path])
        end
        assert_match(/"127\.0\.0\.1" does not match the server certificate/, error.message)
      end
    end
  end

  test 'with fqdn for a host given as an IP address' do
    cert_path = File.join(CERT_DIR, 'cert.pem')
    private_key_path = File.join(CERT_DIR, 'cert-key.pem')

    EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
      client = SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, fqdn: 'server.testing.fluentd.org', cert_paths: [cert_path])
      client.write('hello')
      assert_equal 'hello', client.readpartial(100)
      client.close
    end
  end

  test 'with empty cert file' do
    cert_path = File.expand_path(File.dirname(__FILE__) + '/data/cert/empty.pem')

    assert_raise Fluent::ConfigError do
      SocketHelperTestPlugin.new.socket_create_tls('127.0.0.1', @port, cert_path: cert_path)
    end
  end

  sub_test_case 'socket cleanup on TLS setup, handshake, and verification errors' do
    def plugin_capturing_tcpsock
      plugin = SocketHelperTestPlugin.new
      captured = []
      stub.proxy(plugin).socket_create_tcp do |sock|
        captured << sock
        sock
      end
      [plugin, captured]
    end

    def with_plain_tcp_server(&block)
      server = TCPServer.new('127.0.0.1', @port)
      stop = false
      clients = []
      thread = Thread.new do
        until stop
          ready = IO.select([server], nil, nil, 0.05)
          next unless ready
          clients << server.accept
        end
      rescue IOError, Errno::EBADF
      end
      yield
    ensure
      stop = true
      server.close unless server.closed?
      thread&.join(1)
      clients.each { |c| c.close unless c.closed? }
    end

    data('connect_timeout nil' => nil,
         'connect_timeout 5' => 5)
    test 'closes socket on OpenSSL::SSL::SSLError during handshake' do |connect_timeout|
      cert_path = File.join(CERT_DIR, 'cert.pem')
      private_key_path = File.join(CERT_DIR, 'cert-key.pem')
      plugin, captured = plugin_capturing_tcpsock

      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        assert_raise(OpenSSL::SSL::SSLError) do
          plugin.socket_create_tls('127.0.0.1', @port, verify_fqdn: false, connect_timeout: connect_timeout)
        end
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    data('ECONNRESET without connect_timeout' => [Errno::ECONNRESET, nil],
         'ECONNRESET with connect_timeout' => [Errno::ECONNRESET, 5],
         'EOFError without connect_timeout' => [EOFError, nil],
         'EOFError with connect_timeout' => [EOFError, 5])
    test 'closes socket on handshake read/reset errors' do |(error_class, connect_timeout)|
      plugin, captured = plugin_capturing_tcpsock
      stub.any_instance_of(Fluent::PluginHelper::Socket::WrappedSocket::TLS).connect do
        raise error_class, 'simulated handshake failure'
      end

      with_plain_tcp_server do
        assert_raise(error_class) do
          plugin.socket_create_tls('127.0.0.1', @port, insecure: true, connect_timeout: connect_timeout)
        end
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'closes socket on Timeout::Error during handshake' do
      plugin, captured = plugin_capturing_tcpsock

      with_plain_tcp_server do
        assert_raise(Timeout::Error) do
          plugin.socket_create_tls('127.0.0.1', @port, insecure: true, connect_timeout: 0.1)
        end
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'closes underlying tcpsock if TLS wrapper initialization fails' do
      plugin, captured = plugin_capturing_tcpsock
      stub(Fluent::PluginHelper::Socket::WrappedSocket::TLS).new do |*_args|
        raise RuntimeError, 'simulated TLS init failure'
      end

      with_plain_tcp_server do
        assert_raise(RuntimeError) do
          plugin.socket_create_tls('127.0.0.1', @port, insecure: true)
        end
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'closes socket when post-handshake verify_result is not OK' do
      cert_path = File.join(CERT_DIR, 'cert.pem')
      private_key_path = File.join(CERT_DIR, 'cert-key.pem')
      plugin, captured = plugin_capturing_tcpsock
      stub.any_instance_of(Fluent::PluginHelper::Socket::WrappedSocket::TLS).verify_result { 99 }

      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        assert_raise(RuntimeError) do
          plugin.socket_create_tls('127.0.0.1', @port, fqdn: 'server.testing.fluentd.org', cert_paths: [cert_path])
        end
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'closes socket when post-handshake peer_cert is nil' do
      cert_path = File.join(CERT_DIR, 'cert.pem')
      private_key_path = File.join(CERT_DIR, 'cert-key.pem')
      plugin, captured = plugin_capturing_tcpsock
      stub.any_instance_of(Fluent::PluginHelper::Socket::WrappedSocket::TLS).peer_cert { nil }

      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        assert_raise(NoMethodError) do
          plugin.socket_create_tls('127.0.0.1', @port, fqdn: 'server.testing.fluentd.org', cert_paths: [cert_path])
        end
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'preserves original exception if cleanup close fails' do
      plugin, captured = plugin_capturing_tcpsock
      stub.any_instance_of(Fluent::PluginHelper::Socket::WrappedSocket::TLS).connect do
        raise OpenSSL::SSL::SSLError, 'handshake failed'
      end
      stub.any_instance_of(Fluent::PluginHelper::Socket::WrappedSocket::TLS).close do
        raise IOError, 'close failed'
      end

      with_plain_tcp_server do
        error = assert_raise(OpenSSL::SSL::SSLError) do
          plugin.socket_create_tls('127.0.0.1', @port, insecure: true)
        end
        assert_equal 'handshake failed', error.message
      end

      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'closes socket once on handshake failure without double-closing tcpsock' do
      plugin = SocketHelperTestPlugin.new
      captured = []
      tls_close_calls = 0
      tcp_close_calls = 0
      stub.proxy(plugin).socket_create_tcp do |sock|
        stub.proxy(sock).close do |r|
          tcp_close_calls += 1
          r
        end
        captured << sock
        sock
      end
      stub.proxy(Fluent::PluginHelper::Socket::WrappedSocket::TLS).new do |tls_sock|
        stub(tls_sock).connect { raise EOFError, 'eof' }
        stub.proxy(tls_sock).close do |r|
          tls_close_calls += 1
          r
        end
        tls_sock
      end

      with_plain_tcp_server do
        assert_raise(EOFError) do
          plugin.socket_create_tls('127.0.0.1', @port, insecure: true)
        end
      end

      assert_equal 1, tls_close_calls
      assert_equal 1, tcp_close_calls # closed once by SSLSocket#close via sync_close = true
      assert_equal 1, captured.size
      assert_true captured.first.closed?
    end

    test 'successful TLS connection with connect_timeout remains open and usable' do
      cert_path = File.join(CERT_DIR, 'cert.pem')
      private_key_path = File.join(CERT_DIR, 'cert-key.pem')

      EchoTLSServer.new(@port, cert_path: cert_path, private_key_path: private_key_path).start do
        client = SocketHelperTestPlugin.new.socket_create_tls(
          '127.0.0.1', @port,
          fqdn: 'server.testing.fluentd.org',
          cert_paths: [cert_path],
          connect_timeout: 5
        )
        assert_false client.closed?
        client.write('hello')
        assert_equal 'hello', client.readpartial(100)
        client.close
        assert_true client.closed?
      end
    end
  end
end
