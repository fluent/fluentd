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
end
