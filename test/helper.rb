# simplecov must be loaded before any of target code
if ENV['SIMPLE_COV']
  require 'simplecov'
  if defined?(SimpleCov::SourceFile)
    mod = SimpleCov::SourceFile
    def mod.new(*args, &block)
      m = allocate
      m.instance_eval do
        begin
          initialize(*args, &block)
        rescue Encoding::UndefinedConversionError
          @src = "".force_encoding('UTF-8')
        end
      end
      m
    end
  end
  unless SimpleCov.running
    SimpleCov.start do
      add_filter '/test/'
      add_filter '/gems/'
    end
  end
end

# Some tests use Hash instead of Element for configure.
# We should rewrite these tests in the future and remove this ad-hoc code
class Hash
  def corresponding_proxies
    @corresponding_proxies ||= []
  end

  def to_masked_element
    self
  end
end

require 'rr'
require 'test/unit'
require 'test/unit/rr'
require 'fileutils'
require 'fluent/config/element'
require 'fluent/log'
require 'fluent/test'
require 'fluent/test/helpers'
require 'fluent/plugin/base'
require 'fluent/plugin_id'
require 'fluent/plugin_helper'
require 'fluent/msgpack_factory'
require 'fluent/time'
require 'serverengine'
require_relative 'helpers/fuzzy_assert'
require_relative 'helpers/process_extenstion'

module Fluent
  module Plugin
    class TestBase < Base
      # a base plugin class, but not input nor output
      # mainly for helpers and owned plugins
      include PluginId
      include PluginLoggerMixin
      include PluginHelper::Mixin
    end
  end
end

unless defined?(Test::Unit::AssertionFailedError)
  class Test::Unit::AssertionFailedError < StandardError
  end
end

include Fluent::Test::Helpers

def unused_port(num = 1, protocol:, bind: "0.0.0.0")
  case protocol
  when :tcp, :tls
    unused_port_tcp(num)
  when :udp
    unused_port_udp(num, bind: bind)
  when :all
    unused_port_tcp_udp(num)
  else
    raise ArgumentError, "unknown protocol: #{protocol}"
  end
end

# Windows components such as Hyper-V, WinNAT, and HNS may reserve dynamic
# excluded port ranges. These exclusions are commonly observed in blocks of
# roughly 100 ports and multiple ranges may coexist, so use a sufficiently
# wide candidate range to reduce the probability that all candidates are
# excluded.
# Those reservations are taken from the dynamic port range (49152-65535 on
# Windows, observed on GitHub Actions runners), and a port can become
# reserved even between the checks below and the actual bind, which then
# fails with EACCES. So keep the candidate range outside the dynamic port
# range of every platform (Linux uses 32768-60999) to avoid competing with
# the OS for ports in the first place.
# About dynamic excluded port ranges, see:
# > netsh interface ipv4 show excludedportrange protocol=tcp
# > netsh interface ipv4 show excludedportrange protocol=udp
PORT_RANGE_TCP_UDP = (20000..30000)

def unused_port_tcp_udp(num = 1, retries: 1000)
  raise "not support num > 1" if num > 1

  # Try random candidate ports until one can be bound for both TCP and UDP.
  retries.times do
    port = rand(PORT_RANGE_TCP_UDP)
    return port if port_bindable_udp?(port) && port_bindable_tcp?(port)
  end

  raise "can't find unused port"
end

# Bind the loopback address that the tests using unused_port(protocol: :all)
# actually bind, so that a successful check means the same bind can succeed.
BIND_ADDRESS_TCP_UDP = "127.0.0.1"

def port_bindable_udp?(port)
  u = UDPSocket.new(::Socket::AF_INET)
  u.bind(BIND_ADDRESS_TCP_UDP, port)
  true
rescue SystemCallError
  false
ensure
  u.close
end

def port_bindable_tcp?(port)
  TCPServer.open(BIND_ADDRESS_TCP_UDP, port).close
  true
rescue SystemCallError
  false
end

def unused_port_tcp(num = 1)
  ports = []
  sockets = []
  num.times do
    s = TCPServer.open(0)
    sockets << s
    ports << s.addr[1]
  end
  sockets.each(&:close)
  if num == 1
    return ports.first
  else
    return *ports
  end
end

PORT_RANGE_AVAILABLE = (1024...65535)

def unused_port_udp(num = 1, port_list: [], bind: "0.0.0.0")
  family = IPAddr.new(IPSocket.getaddress(bind)).ipv4? ? ::Socket::AF_INET : ::Socket::AF_INET6
  ports = []
  sockets = []

  use_random_port = port_list.empty?
  i = 0
  loop do
    port = use_random_port ? rand(PORT_RANGE_AVAILABLE) : port_list[i]
    u = UDPSocket.new(family)
    # On Windows, a bind to the wildcard address succeeds even when another socket, such as
    # an OS service, holds the port on the loopback address. So check the loopback address first.
    if (bind != "0.0.0.0" || port_bindable_udp?(port)) && (u.bind(bind, port) rescue nil)
      ports << port
      sockets << u
    else
      u.close
    end
    i += 1
    break if ports.size >= num
    break if !use_random_port && i >= port_list.size
  end
  sockets.each(&:close)
  if num == 1
    return ports.first
  else
    return *ports
  end
end

def waiting(seconds, logs: nil, plugin: nil)
  begin
    Timeout.timeout(seconds) do
      yield
    end
  rescue Timeout::Error
    if logs
      STDERR.print(*logs)
    elsif plugin
      STDERR.print(*plugin.log.out.logs)
    end
    raise
  end
end

def ipv6_enabled?
  require 'socket'

  begin
    # Try to actually bind to an IPv6 address to verify it works
    sock = Socket.new(Socket::AF_INET6, Socket::SOCK_STREAM, 0)
    sock.bind(Socket.sockaddr_in(0, '::1'))
    sock.close

    # Also test that we can resolve IPv6 addresses
    # This is needed because some systems can bind but can't connect
    Socket.getaddrinfo('::1', nil, Socket::AF_INET6)
    true
  rescue Errno::EADDRNOTAVAIL, Errno::EAFNOSUPPORT, SocketError
    false
  end
end

# On Windows, Ruby before 4.1 drops a UDP datagram larger than the receive buffer with EMSGSIZE.
# Ruby 4.1 returns it truncated as on other platforms (ruby/ruby@cb27ac1418).
def udp_drops_oversized_datagram?
  Fluent.windows? && Gem::Version.new(RUBY_VERSION) < Gem::Version.new("4.1")
end

dl_opts = {}
dl_opts[:log_level] = ServerEngine::DaemonLogger::WARN
logdev = Fluent::Test::DummyLogDevice.new
logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
$log ||= Fluent::Log.new(logger)
