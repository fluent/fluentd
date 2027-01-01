require_relative '../helper'
require 'fluent/test/driver/output'
require 'fluent/plugin/out_forward'
require 'flexmock/test_unit'
require 'timecop'

require 'fluent/test/driver/input'
require 'fluent/plugin/in_forward'
require 'fluent/plugin/buffer/file_chunk'

class ForwardOutputTest < Test::Unit::TestCase
  def setup
    Fluent::Test.setup
    FileUtils.rm_rf(TMP_DIR)
    FileUtils.mkdir_p(TMP_DIR)
    @d = nil
    # forward plugin uses TCP and UDP sockets on the same port number
    @target_port = unused_port(protocol: :all)
  end

  def teardown
    @d.instance_shutdown if @d
    @port = nil
  end

  TMP_DIR = File.join(__dir__, "../tmp/out_forward#{ENV['TEST_ENV_NUMBER']}")

  TARGET_HOST = '127.0.0.1'

  def config
    %[
      send_timeout 51
      heartbeat_type udp
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ]
  end

  def target_config
    %[
      port #{@target_port}
      bind #{TARGET_HOST}
    ]
  end

  def create_driver(conf=config)
    Fluent::Test::Driver::Output.new(Fluent::Plugin::ForwardOutput) {
      attr_reader :sent_chunk_ids, :ack_handler, :discovery_manager

      def initialize
        super
        @sent_chunk_ids = []
      end

      def try_write(chunk)
        retval = super
        @sent_chunk_ids << chunk.unique_id
        retval
      end
    }.configure(conf)
  end

  test 'configure' do
    @d = d = create_driver(%[
      self_hostname localhost
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ])
    nodes = d.instance.nodes
    assert_equal 60, d.instance.send_timeout
    assert_equal :transport, d.instance.heartbeat_type
    assert_equal 1, nodes.length
    assert_nil d.instance.connect_timeout
    node = nodes.first
    assert_equal "test", node.name
    assert_equal '127.0.0.1', node.host
    assert_equal @target_port, node.port
  end

  test 'configure_traditional' do
    @d = d = create_driver(<<EOL)
      self_hostname localhost
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
      buffer_chunk_limit 10m
EOL
    instance = d.instance
    assert instance.chunk_key_tag
    assert !instance.chunk_key_time
    assert_equal [], instance.chunk_keys
    assert{ instance.buffer.is_a?(Fluent::Plugin::MemoryBuffer) }
    assert_equal( 10*1024*1024, instance.buffer.chunk_limit_size )
  end

  test 'configure timeouts' do
    @d = d = create_driver(%[
      send_timeout 30
      connect_timeout 10
      hard_timeout 15
      ack_response_timeout 20
      <server>
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ])
    assert_equal 30, d.instance.send_timeout
    assert_equal 10, d.instance.connect_timeout
    assert_equal 15, d.instance.hard_timeout
    assert_equal 20, d.instance.ack_response_timeout
  end

  test 'configure_udp_heartbeat' do
    @d = d = create_driver(config + "\nheartbeat_type udp")
    assert_equal :udp, d.instance.heartbeat_type
  end

  test 'configure_none_heartbeat' do
    @d = d = create_driver(config + "\nheartbeat_type none")
    assert_equal :none, d.instance.heartbeat_type
  end

  test 'configure_expire_dns_cache' do
    @d = d = create_driver(config + "\nexpire_dns_cache 5")
    assert_equal 5, d.instance.expire_dns_cache
  end

  test 'configure_dns_round_robin udp' do
    assert_raise(Fluent::ConfigError) do
      create_driver(config + "\nheartbeat_type udp\ndns_round_robin true")
    end
  end

  test 'configure_dns_round_robin transport' do
    @d = d = create_driver(config + "\nheartbeat_type transport\ndns_round_robin true")
    assert_equal true, d.instance.dns_round_robin
  end

  test 'configure_dns_round_robin none' do
    @d = d = create_driver(config + "\nheartbeat_type none\ndns_round_robin true")
    assert_equal true, d.instance.dns_round_robin
  end

  test 'configure_no_server' do
    assert_raise(Fluent::ConfigError, 'forward output plugin requires at least one <server> is required') do
      create_driver('')
    end
  end

  test 'send_keepalive_packet is disabled by default' do
    @d = d = create_driver(config)
    assert_false d.instance.send_keepalive_packet
  end

  test 'send_keepalive_packet can be enabled' do
    @d = d = create_driver(config + %[
      keepalive true
      send_keepalive_packet true
    ])
    assert_true d.instance.send_keepalive_packet
  end

  test 'send_keepalive_packet without keepalive raises error' do
    assert_raise(Fluent::ConfigError.new("'send_keepalive_packet' is enabled but 'keepalive' is not. Enable 'keepalive' to use TCP keepalive.")) do
      create_driver(config + %[
        send_keepalive_packet true
      ])
    end
  end

  test 'configure with ignore_network_errors_at_startup' do
    normal_conf = config_element('match', '**', {}, [
        config_element('server', '', {'name' => 'test', 'host' => 'unexisting.yaaaaaaaaaaaaaay.host.example.com'})
      ])

    if Socket.const_defined?(:ResolutionError) # as of Ruby 3.3
      error_class = Socket::ResolutionError
    else
      error_class = SocketError
    end

    assert_raise error_class do
      create_driver(normal_conf)
    end

    conf = config_element('match', '**', {'ignore_network_errors_at_startup' => 'true'}, [
        config_element('server', '', {'name' => 'test', 'host' => 'unexisting.yaaaaaaaaaaaaaay.host.example.com'})
      ])
    @d = d = create_driver(conf)
    expected_log = "failed to resolve node name when configured"
    expected_detail = "server=\"test\" error_class=#{error_class.name}"
    logs = d.logs
    assert{ logs.any?{|log| log.include?(expected_log) && log.include?(expected_detail) } }
  end

  sub_test_case 'configure compress' do
    data('default', ['', :text])
    data('gzip', ['compress gzip', :gzip])
    data('zstd', ['compress zstd', :zstd])
    test 'should be applied' do |(option, expected)|
      @d = d = create_driver(config + option)
      node = d.instance.nodes.first

      assert_equal(
        [expected, expected],
        [d.instance.compress, node.instance_variable_get(:@compress)]
      )
    end

    data('default' => '')
    data('gzip' => 'compress gzip')
    data('zstd' => 'compress zstd')
    test 'should log as experimental only for zstd' do |option|
      @d = d = create_driver(config + option)

      log_message = "zstd compression feature is an experimental new feature"
      assert do
        if d.instance.compress == :zstd
          d.logs.any? { |log| log.include?(log_message) }
        else
          d.logs.none? { |log| log.include?(log_message) }
        end
      end
    end

    # TODO add tests that we cannot configure the different compress type between owner and buffer except for :text
    data('gzip', ['compress gzip', :text, :gzip])
    data('zstd', ['compress zstd', :text, :zstd])
    test 'can configure buffer compress separately when owner uses :text' do |(buffer_option, expected_owner_compress, expected_buffer_compress)|
      @d = d = create_driver(config + %[
         <buffer>
           type memory
           #{buffer_option}
         </buffer>
       ])
      node = d.instance.nodes.first

      assert_equal(
        [expected_owner_compress, expected_owner_compress, expected_buffer_compress],
        [d.instance.compress, node.instance_variable_get(:@compress), d.instance.buffer.compress],
      )

      log_message = "buffer is compressed.  If you also want to save the bandwidth of a network, Add `compress` configuration in <match>"
      assert do
        d.logs.any? { |log| log.include?(log_message) }
      end
    end
  end

  data('CA cert'     => 'tls_ca_cert_path',
       'non CA cert' => 'tls_cert_path')
  test 'configure tls_cert_path/tls_ca_cert_path' do |param|
    dummy_cert_path = File.join(TMP_DIR, "dummy_cert.pem")
    FileUtils.touch(dummy_cert_path)
    conf = %[
      send_timeout 5
      transport tls
      tls_insecure_mode true
      #{param} #{dummy_cert_path}
      <server>
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ]

    @d = d = create_driver(conf)
    # In the plugin, tls_ca_cert_path is used for both cases
    assert_equal([dummy_cert_path], d.instance.tls_ca_cert_path)
  end

  sub_test_case "certstore loading parameters for Windows" do
    test 'certstore related config parameters' do
      omit "certstore related values raise error on not Windows" if Fluent.windows?
      conf = %[
        send_timeout 5
        transport tls
        tls_cert_logical_store_name Root
        tls_cert_thumbprint a909502dd82ae41433e6f83886b00d4277a32a7b
        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
      ]

      assert_raise(Fluent::ConfigError) do
        create_driver(conf)
      end
    end

    test 'cert_logical_store_name and tls_cert_thumbprint default values' do
      conf = %[
        send_timeout 5
        transport tls
        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
      ]

      @d = d = create_driver(conf)
      assert_nil d.instance.tls_cert_logical_store_name
      assert_nil d.instance.tls_cert_thumbprint
    end

    data('CA cert'     => 'tls_ca_cert_path',
         'non CA cert' => 'tls_cert_path')
    test 'specify tls_cert_logical_store_name and tls_cert_path should raise error' do |param|
      omit "Loading CertStore feature works only Windows" unless Fluent.windows?
      dummy_cert_path = File.join(TMP_DIR, "dummy_cert.pem")
      FileUtils.touch(dummy_cert_path)
      conf = %[
        send_timeout 5
        transport tls
        #{param} #{dummy_cert_path}
        tls_cert_logical_store_name Root
        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
      ]

      assert_raise(Fluent::ConfigError) do
        create_driver(conf)
      end
    end

    test 'configure cert_logical_store_name and tls_cert_thumbprint' do
      omit "Loading CertStore feature works only Windows" unless Fluent.windows?
      conf = %[
        send_timeout 5
        transport tls
        tls_cert_logical_store_name Root
        tls_cert_thumbprint a909502dd82ae41433e6f83886b00d4277a32a7b
        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
      ]

      @d = d = create_driver(conf)
      assert_equal "Root", d.instance.tls_cert_logical_store_name
      assert_equal "a909502dd82ae41433e6f83886b00d4277a32a7b", d.instance.tls_cert_thumbprint
    end
  end

  test 'server is an abbreviation of static type of service_discovery' do
    @d = d = create_driver(%[
<server>
  host 127.0.0.1
  port 1234
</server>

<service_discovery>
  @type static

  <service>
    host 127.0.0.1
    port 1235
  </service>
</service_discovery>
    ])


    assert_equal(
      [
        { host: '127.0.0.1', port: 1234 },
        { host: '127.0.0.1', port: 1235 },
      ],
      d.instance.discovery_manager.services.collect do |service|
        { host: service.host, port: service.port }
      end
    )
  end

  test 'pass username and password as empty string to HandshakeProtocol' do
    config_path = File.join(TMP_DIR, "sd_file.conf")
    File.open(config_path, 'w') do |file|
      file.write(%[
- 'host': 127.0.0.1
  'port': 1234
  'weight': 1
])
    end

    mock(Fluent::Plugin::ForwardOutput::HandshakeProtocol).new(log: anything, hostname: nil, shared_key: anything, password: '', username: '')
    @d = d = create_driver(%[
<service_discovery>
  @type file
  path #{config_path}
</service_discovery>
    ])

    assert_equal 1, d.instance.discovery_manager.services.size
    assert_equal '127.0.0.1', d.instance.discovery_manager.services[0].host
    assert_equal 1234, d.instance.discovery_manager.services[0].port
  end

  test 'phi_failure_detector disabled' do
    @d = d = create_driver(config + %[phi_failure_detector false \n phi_threshold 0])
    node = d.instance.nodes.first
    stub(node.failure).phi { raise 'Should not be called' }
    node.tick
    assert_true node.available?
  end

  test 'phi_failure_detector enabled' do
    @d = d = create_driver(config + %[phi_failure_detector true \n phi_threshold 0])
    node = d.instance.nodes.first
    node.tick
    assert_false node.available?
  end

  test 'require_ack_response is disabled in default' do
    @d = d = create_driver(config)
    assert_equal false, d.instance.require_ack_response
    assert_equal 190, d.instance.ack_response_timeout
  end

  test 'require_ack_response can be enabled' do
    @d = d = create_driver(config + %[
      require_ack_response true
      ack_response_timeout 2s
    ])
    d.instance_start
    assert d.instance.require_ack_response
    assert_equal 2, d.instance.ack_response_timeout
  end

  test 'suspend_flush is disable before before_shutdown' do
    @d = d = create_driver(config + %[
      require_ack_response true
      ack_response_timeout 2s
    ])
    d.instance_start
    assert_false d.instance.instance_variable_get(:@suspend_flush)
  end

  test 'suspend_flush should be enabled and try_flush returns nil after before_shutdown' do
    @d = d = create_driver(config + %[
      require_ack_response true
      ack_response_timeout 2s
    ])
    d.instance_start
    d.instance.before_shutdown
    assert_true d.instance.instance_variable_get(:@suspend_flush)
    assert_nil d.instance.try_flush
  end

  test 'verify_connection_at_startup is disabled in default' do
    @d = d = create_driver(config)
    assert_false d.instance.verify_connection_at_startup
  end

  test 'verify_connection_at_startup can be enabled' do
    @d = d = create_driver(config + %[
      verify_connection_at_startup true
    ])
    assert_true d.instance.verify_connection_at_startup
  end

  test 'send tags in str (utf-8 strings)' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[flush_interval 1s])

    time = event_time("2011-01-02 13:14:15 UTC")

    tag_in_utf8 = "test.utf8".encode("utf-8")
    tag_in_ascii = "test.ascii".encode("ascii-8bit")

    emit_events = [
      [tag_in_utf8, time, {"a" => 1}],
      [tag_in_ascii, time, {"a" => 2}],
    ]

    stub(d.instance.ack_handler).read_ack_from_sock(anything).never
    assert_rr do
      target_input_driver.run(expect_records: 2) do
        d.run do
          emit_events.each do |tag, t, record|
            d.feed(tag, t, record)
          end
        end
      end
    end

    events = target_input_driver.events
    assert_equal_event_time(time, events[0][1])
    assert_equal ['test.utf8', time, emit_events[0][2]], events[0]
    assert_equal Encoding::UTF_8, events[0][0].encoding
    assert_equal_event_time(time, events[1][1])
    assert_equal ['test.ascii', time, emit_events[1][2]], events[1]
    assert_equal Encoding::UTF_8, events[1][0].encoding
  end

  test 'send_with_time_as_integer' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[flush_interval 1s])

    time = event_time("2011-01-02 13:14:15 UTC")

    records = [
      {"a" => 1},
      {"a" => 2}
    ]

    stub(d.instance.ack_handler).read_ack_from_sock(anything).never
    assert_rr do
      target_input_driver.run(expect_records: 2) do
        d.run(default_tag: 'test') do
          records.each do |record|
            d.feed(time, record)
          end
        end
      end
    end

    events = target_input_driver.events
    assert_equal_event_time(time, events[0][1])
    assert_equal ['test', time, records[0]], events[0]
    assert_equal_event_time(time, events[1][1])
    assert_equal ['test', time, records[1]], events[1]
  end

  test 'send_without_time_as_integer' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[
      flush_interval 1s
      time_as_integer false
    ])

    time = event_time("2011-01-02 13:14:15 UTC")

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    stub(d.instance.ack_handler).read_ack_from_sock(anything).never
    assert_rr do
      target_input_driver.run(expect_records: 2) do
        d.run(default_tag: 'test') do
          records.each do |record|
            d.feed(time, record)
          end
        end
      end
    end

    events = target_input_driver.events
    assert_equal_event_time(time, events[0][1])
    assert_equal ['test', time, records[0]], events[0]
    assert_equal_event_time(time, events[1][1])
    assert_equal ['test', time, records[1]], events[1]
  end

  test 'send_compressed_message_pack_stream_if_compress_is_gzip' do
    target_input_driver = create_target_input_driver(conf: target_config + "skip_invalid_event false")

    @d = d = create_driver(config + %[
      flush_interval 1s
      compress gzip
    ])

    time = event_time('2011-01-02 13:14:15 UTC')

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    target_input_driver.run(expect_records: 2) do
      d.run(default_tag: 'test') do
        records.each do |record|
          d.feed(time, record)
        end
      end
    end

    event_streams = target_input_driver.event_streams
    assert_true event_streams[0][1].is_a?(Fluent::CompressedMessagePackEventStream)

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]
  end

  test 'send_compressed_message_pack_stream_if_compress_is_zstd' do
    target_input_driver = create_target_input_driver(conf: target_config + "skip_invalid_event false")

    @d = d = create_driver(config + %[
      flush_interval 1s
      compress zstd
    ])

    time = event_time('2011-01-02 13:14:15 UTC')

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    target_input_driver.run(expect_records: 2) do
      d.run(default_tag: 'test') do
        records.each do |record|
          d.feed(time, record)
        end
      end
    end

    event_streams = target_input_driver.event_streams
    assert_true event_streams[0][1].is_a?(Fluent::CompressedMessagePackEventStream)

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]
  end

  test 'send_to_a_node_supporting_responses' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[flush_interval 1s])

    time = event_time("2011-01-02 13:14:15 UTC")

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    # not attempt to receive responses
    stub(d.instance.ack_handler).read_ack_from_sock(anything).never
    assert_rr do
      target_input_driver.run(expect_records: 2) do
        d.run(default_tag: 'test') do
          records.each do |record|
            d.feed(time, record)
          end
        end
      end
    end

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]
  end

  test 'send_to_a_node_not_supporting_responses' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[flush_interval 1s])

    time = event_time("2011-01-02 13:14:15 UTC")

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    # not attempt to receive responses
    stub(d.instance.ack_handler).read_ack_from_sock(anything).never
    assert_rr do
      target_input_driver.run(expect_records: 2) do
        d.run(default_tag: 'test') do
          records.each do |record|
            d.feed(time, record)
          end
        end
      end
    end

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]
  end

  test 'a node supporting responses' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[
      require_ack_response true
      <buffer tag>
        flush_mode immediate
        retry_type periodic
        retry_wait 30s
        flush_at_shutdown true
      </buffer>
    ])

    time = event_time("2011-01-02 13:14:15 UTC")

    acked_chunk_ids = []
    nacked = false
    mock.proxy(d.instance.ack_handler).read_ack_from_sock(anything) do |info, success|
      if success
        acked_chunk_ids << info.chunk_id
      else
        nacked = true
      end
      [info, success]
    end

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    target_input_driver.run(expect_records: 2, timeout: 5) do
      d.end_if { acked_chunk_ids.size > 0 || nacked }
      d.run(default_tag: 'test', wait_flush_completion: false, shutdown: false) do
        d.feed([[time, records[0]], [time,records[1]]])
      end
    end

    assert(!nacked, d.instance.log.logs.join)

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]

    assert_equal 1, acked_chunk_ids.size
    assert_equal d.instance.sent_chunk_ids.first, acked_chunk_ids.first
  end

  data(
    'with ack' => ['require_ack_response true', false],
    'with ack and keepalive' => ["require_ack_response true\nkeepalive true", true],
    'without ack' => ['', true],
  )
  test 'a failed send is not rolled back by the ack check' do |(conf, available)|
    server = TCPServer.new(TARGET_HOST, 0)
    socks = []
    server_thread = Thread.new do
      loop { socks << server.accept }
    end

    @d = d = create_driver(%[
      #{conf}
      ack_response_timeout 1s
      <server>
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])
    node = d.instance.nodes.first
    stub(node).send_data_actual { raise Errno::ECONNRESET }
    rollbacks = 0
    stub(d.instance).rollback_write { |*| rollbacks += 1 }
    ack_checks = 0
    stub.proxy(d.instance).ack_check { |ret| ack_checks += 1; ret }

    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
    d.run(shutdown: false) do
      assert_raise(Errno::ECONNRESET) do
        node.send_data('test', chunk)
      end
      unless available
        waiting(5, plugin: d.instance) do
          sleep 0.1 while node.available?
        end
        # The ack check disables the node before it rolls back, so wait until that call returns.
        checked = ack_checks
        waiting(5, plugin: d.instance) do
          sleep 0.1 while ack_checks == checked
        end
      end
      assert_equal(available, node.available?)
      # The flush retries a failed send by itself. A rollback here sends the chunk again.
      assert_equal(0, rollbacks)
    end
  ensure
    server_thread&.kill
    socks&.each(&:close)
    server&.close
  end

  sub_test_case 'an ack timeout after a delayed commit resend' do
    def create_no_ack_thread_driver
      d = create_driver(%[
        require_ack_response true
        ack_response_timeout 3s
        heartbeat_type none
        <server>
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <buffer tag>
          flush_thread_count 0
          delayed_commit_timeout 3s
        </buffer>
      ])
      original_thread_create = d.instance.method(:thread_create)
      d.instance.define_singleton_method(:thread_create) do |title, &block|
        title == :out_forward_receiving_ack ? nil : original_thread_create.call(title, &block)
      end
      d.instance_start
      d
    end

    def use_loopback_connections(instance)
      server_socks = []
      connection_manager = Object.new
      connection_manager.define_singleton_method(:connect) do |host:, port:, hostname:, ack: nil, &block|
        listener = TCPServer.new('127.0.0.1', 0)
        client = TCPSocket.new('127.0.0.1', listener.addr[1])
        server = listener.accept
        listener.close
        server_socks << server
        request_info = Fluent::Plugin::ForwardOutput::ConnectionManager::RequestInfo.new(:established)
        block.call(client, request_info)
        ack.enqueue(client) if ack
      end
      instance.nodes.each do |node|
        node.instance_variable_set(:@connection_manager, connection_manager)
      end
      server_socks
    end

    def send_test_chunk(instance, emit: true)
      if emit
        instance.emit_events('test', Fluent::OneEventStream.new(event_time, {'message' => 'synthetic'}))
        instance.buffer.enqueue_all(true)
      end
      instance.try_flush
    end

    def resend_after_delayed_commit_timeout(instance)
      send_test_chunk(instance)
      info = instance.dequeued_chunks.first
      info.time = Time.now - info.timeout - 1
      instance.try_rollback_write
      send_test_chunk(instance, emit: false)
    end

    test 'does not roll back the newer send' do
      @d = d = create_no_ack_thread_driver
      instance = d.instance
      server_socks = use_loopback_connections(instance)

      resend_after_delayed_commit_timeout(instance)
      chunk_id = instance.sent_chunk_ids.first
      waitings = instance.ack_handler.instance_variable_get(:@ack_waitings)
      assert_equal 2, waitings.size
      assert_not_nil waitings.first.write_id
      assert_not_equal waitings.first.write_id, waitings.last.write_id
      waitings.first.expired_time = Fluent::Clock.now - 1
      waitings.last.expired_time = Float::INFINITY

      instance.__send__(:ack_check, 0)

      assert_equal [chunk_id], instance.buffer.dequeued.keys
      assert_empty instance.buffer.queue
    ensure
      server_socks&.each { |sock| sock.close unless sock.closed? }
    end

    test 'rolls back the current send' do
      @d = d = create_no_ack_thread_driver
      instance = d.instance
      server_socks = use_loopback_connections(instance)

      resend_after_delayed_commit_timeout(instance)
      chunk_id = instance.sent_chunk_ids.first
      retry_state = instance.retry
      waitings = instance.ack_handler.instance_variable_get(:@ack_waitings)
      assert_equal 2, waitings.size
      waitings.last.expired_time = Fluent::Clock.now - 1

      instance.__send__(:ack_check, 0)

      assert_empty instance.buffer.dequeued
      assert_equal [chunk_id], instance.buffer.queue.map(&:unique_id)
      assert_same retry_state, instance.retry
    ensure
      server_socks&.each { |sock| sock.close unless sock.closed? }
    end

    test 'commits the current send with a valid ack' do
      @d = d = create_no_ack_thread_driver
      instance = d.instance
      server_socks = use_loopback_connections(instance)

      resend_after_delayed_commit_timeout(instance)
      chunk_id = instance.sent_chunk_ids.first
      assert_not_nil instance.retry
      server_socks.last.write({'ack' => Base64.encode64(chunk_id)}.to_msgpack)
      waitings = instance.ack_handler.instance_variable_get(:@ack_waitings)
      waitings.each { |waiting| waiting.expired_time = Float::INFINITY }

      instance.__send__(:ack_check, 1)

      assert_empty instance.buffer.dequeued
      assert_empty instance.buffer.queue
      assert_nil instance.retry
    ensure
      server_socks&.each { |sock| sock.close unless sock.closed? }
    end

    test 'does not roll back the newer send through the secondary' do
      @d = d = create_driver(%[
        heartbeat_type none
        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
        <buffer tag>
          flush_thread_count 0
          retry_type periodic
          retry_wait 1s
          retry_randomize false
          retry_timeout 60s
          retry_secondary_threshold 0.1
        </buffer>
        <secondary>
          @type forward
          require_ack_response true
          ack_response_timeout 3s
          heartbeat_type none
          <server>
            host #{TARGET_HOST}
            port #{@target_port}
          </server>
        </secondary>
      ])
      instance = d.instance
      secondary = instance.secondary
      original_thread_create = secondary.method(:thread_create)
      secondary.define_singleton_method(:thread_create) do |title, &block|
        title == :out_forward_receiving_ack ? nil : original_thread_create.call(title, &block)
      end
      d.instance_start
      server_socks = use_loopback_connections(secondary)

      instance.retry_for_error_chunk = true
      stub(instance).write(anything) { raise IOError, 'primary unavailable' }
      send_test_chunk(instance)
      chunk_id = instance.buffer.queue.first.unique_id
      Timecop.freeze(instance.retry.secondary_transition_at)
      assert_true instance.retry.secondary?

      send_test_chunk(instance, emit: false)
      info = instance.dequeued_chunks.first
      info.time = Time.now - info.timeout - 1
      instance.try_rollback_write
      send_test_chunk(instance, emit: false)
      retry_count = instance.statistics["output"]["retry_count"]
      waitings = secondary.instance_variable_get(:@ack_handler).instance_variable_get(:@ack_waitings)
      assert_equal 2, waitings.size

      waitings.last.expired_time = Float::INFINITY
      waitings.first.expired_time = Fluent::Clock.now - 1
      secondary.__send__(:ack_check, 0)

      assert_equal [chunk_id], instance.buffer.dequeued.keys
      assert_equal retry_count, instance.statistics["output"]["retry_count"]

      waitings.last.expired_time = Fluent::Clock.now - 1
      secondary.__send__(:ack_check, 0)

      assert_empty instance.buffer.dequeued
      assert_equal [chunk_id], instance.buffer.queue.map(&:unique_id)
      assert_equal retry_count + 1, instance.statistics["output"]["retry_count"]
    ensure
      Timecop.return
      server_socks&.each { |sock| sock.close unless sock.closed? }
    end
  end

  TLS_CLIENT_CONFIG = "transport tls\ntls_insecure_mode true"

  def create_tls_server_context
    key = OpenSSL::PKey::RSA.new(2048)
    cert = OpenSSL::X509::Certificate.new
    cert.version = 2
    cert.serial = 1
    cert.subject = cert.issuer = OpenSSL::X509::Name.parse('/CN=localhost')
    cert.public_key = key.public_key
    cert.not_before = Time.now - 60
    cert.not_after = Time.now + 3600
    cert.sign(key, OpenSSL::Digest.new('SHA256'))
    OpenSSL::SSL::SSLContext.new.tap do |context|
      context.cert = cert
      context.key = key
    end
  end

  data(
    'memory chunk' => [:memory, ''],
    'file chunk' => [:file, ''],
    'keepalive' => [:memory, 'keepalive true'],
    'require_ack_response' => [:memory, 'require_ack_response true'],
    'tls' => [:memory, TLS_CLIENT_CONFIG],
    'tls and keepalive' => [:memory, "#{TLS_CLIENT_CONFIG}\nkeepalive true"],
  )
  test 'send_timeout stops a send to a server which does not read' do |(chunk_type, conf)|
    server = TCPServer.new(TARGET_HOST, 0)
    tls_context = create_tls_server_context if conf.include?(TLS_CLIENT_CONFIG)
    socks = []
    server_thread = Thread.new do
      loop do
        sock = server.accept
        sock = OpenSSL::SSL::SSLSocket.new(sock, tls_context).tap { |s| s.sync_close = true }.accept if tls_context
        socks << sock
      end
    end

    @d = d = create_driver(%[
      send_timeout 2s
      heartbeat_type none
      #{conf}
      <server>
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])
    node = d.instance.nodes.first

    metadata = Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil)
    chunk_dir = Dir.mktmpdir('out_forward_send_timeout')
    chunk = if chunk_type == :file
              Fluent::Plugin::Buffer::FileChunk.new(metadata, File.join(chunk_dir, 'buffer.*.log'), :create)
            else
              Fluent::Plugin::Buffer::MemoryChunk.new(metadata)
            end
    # Larger than the socket buffers, so the send cannot finish while the server does not read.
    chunk.append(['x' * 1024 * 1024] * 32)
    chunk.commit

    d.run(shutdown: false, timeout: 20) do
      assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
        node.send_data('test', chunk)
      end
      # The server cannot send an ACK for a chunk it did not read.
      assert_empty(d.instance.ack_handler.instance_variable_get(:@ack_waitings)) if d.instance.require_ack_response
    end
  ensure
    chunk&.purge
    FileUtils.rm_rf(chunk_dir) if chunk_dir
    server_thread&.kill
    socks&.each(&:close)
    server&.close
  end

  test 'send_timeout disables the node with require_ack_response' do
    server = TCPServer.new(TARGET_HOST, 0)
    socks = []
    server_thread = Thread.new do
      loop { socks << server.accept }
    end

    @d = d = create_driver(%[
      send_timeout 1s
      require_ack_response true
      <server>
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])
    node = d.instance.nodes.first

    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
    chunk.append(['x' * 1024 * 1024] * 32)
    chunk.commit

    d.run(shutdown: false, timeout: 20) do
      assert_true(node.available?)
      assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
        node.send_data('test', chunk)
      end
      assert_false(node.available?)
    end
  ensure
    chunk&.purge
    server_thread&.kill
    socks&.each(&:close)
    server&.close
  end

  data(
    'tcp' => '',
    'tls' => TLS_CLIENT_CONFIG,
  )
  test 'send_timeout 0 does not limit a send' do |conf|
    server = TCPServer.new(TARGET_HOST, 0)
    tls_context = create_tls_server_context unless conf.empty?
    received = +''
    server_thread = Thread.new do
      sock = server.accept
      sock = OpenSSL::SSL::SSLSocket.new(sock, tls_context).tap { |s| s.sync_close = true }.accept if tls_context
      sleep 1
      loop { received << sock.readpartial(1024 * 1024) }
    rescue EOFError
      sock&.close
    end

    @d = d = create_driver(%[
      send_timeout 0
      heartbeat_type none
      #{conf}
      <server>
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])
    node = d.instance.nodes.first

    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
    chunk.append(['x' * 1024 * 1024] * 32)
    chunk.commit

    d.run(shutdown: false, timeout: 20) do
      assert_nothing_raised do
        node.send_data('test', chunk)
      end
      server_thread.join(10)
    end
    assert_equal(['test', chunk.read], MessagePack.unpack(received)[0, 2])
  ensure
    chunk&.purge
    server_thread&.kill
    server&.close
  end

  test 'send_timeout stops a send when a TLS socket waits for data from the server' do
    server = TCPServer.new(TARGET_HOST, 0)
    @d = d = create_driver(%[
      send_timeout 1s
      heartbeat_type none
      <server>
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])
    node = d.instance.nodes.first
    io = TCPSocket.new(TARGET_HOST, server.local_address.ip_port)
    # A TLS socket returns :wait_readable when the write needs a TLS record from the server first.
    sock = Object.new
    stub(sock).write_nonblock { :wait_readable }
    stub(sock).to_io { io }

    assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
      node.__send__(:write_with_timeout, sock, 'data')
    end
  ensure
    io&.close
    server&.close
  end

  test 'send_timeout keeps an earlier chunk sent on a keepalive connection' do
    server = TCPServer.new(TARGET_HOST, 0)
    server.setsockopt(Socket::SOL_SOCKET, Socket::SO_RCVBUF, 8 * 1024)
    received = +''
    send_timed_out = Queue.new
    server_wrote = Queue.new
    start_reading = Queue.new
    server_thread = Thread.new do
      sock = server.accept
      send_timed_out.pop
      # Unread data makes close reset the connection. TLS 1.3 session tickets can arrive this late.
      sock.write('unread')
      server_wrote << true
      start_reading.pop
      loop { received << sock.readpartial(1024 * 1024) }
    rescue EOFError, SystemCallError
      sock&.close
    end

    @d = d = create_driver(%[
      send_timeout 1s
      heartbeat_type none
      keepalive true
      <server>
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])
    node = d.instance.nodes.first
    # The first chunk must fit in the send buffer on every platform, and must not fit in the receive buffer of the server.
    stub.proxy(d.instance).socket_create_tcp do |sock|
      sock.setsockopt(Socket::SOL_SOCKET, Socket::SO_SNDBUF, 1024 * 1024)
      sock
    end

    metadata = Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil)
    first = Fluent::Plugin::Buffer::MemoryChunk.new(metadata)
    first.append(['x' * 64 * 1024])
    first.commit
    second = Fluent::Plugin::Buffer::MemoryChunk.new(metadata)
    second.append(['y' * 1024 * 1024] * 32)
    second.commit

    d.run(shutdown: false, timeout: 20) do
      node.send_data('test', first)
      assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
        node.send_data('test', second)
      end
      send_timed_out << true
      server_wrote.pop
      sleep 0.1
      d.instance.__send__(:on_purge_obsolete_socks)
      start_reading << true
      server_thread.join(10)
    end
    first_message = MessagePack::Unpacker.new.tap { |u| u.feed(received) }.read
    assert_equal(['test', first.read], first_message[0, 2])
  ensure
    first&.purge
    second&.purge
    server_thread&.kill
    server&.close
  end

  test 'a node supporting responses after stop' do
    target_input_driver = create_target_input_driver

    @d = d = create_driver(config + %[
      require_ack_response true
      <buffer tag>
        flush_mode immediate
        retry_type periodic
        retry_wait 30s
        flush_at_shutdown true
      </buffer>
    ])

    time = event_time("2011-01-02 13:14:15 UTC")

    acked_chunk_ids = []
    nacked = false
    mock.proxy(d.instance.ack_handler).read_ack_from_sock(anything) do |info, success|
      if success
        acked_chunk_ids << info.chunk_id
      else
        nacked = true
      end
      [info, success]
    end

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    target_input_driver.run(expect_records: 2, timeout: 5) do
      d.end_if { acked_chunk_ids.size > 0 || nacked }
      d.run(default_tag: 'test', wait_flush_completion: false, shutdown: false) do
        d.instance.stop
        d.feed([[time, records[0]], [time,records[1]]])
        d.instance.before_shutdown
        d.instance.shutdown
        d.instance.after_shutdown
      end
    end

    assert(!nacked, d.instance.log.logs.join)

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]

    assert_equal 1, acked_chunk_ids.size
    assert_equal d.instance.sent_chunk_ids.first, acked_chunk_ids.first
  end

  data('ack true' => true,
       'ack false' => false)
  test 'TLS transport and ack parameter combination' do |ack|
    omit "TLS and 'ack false' always fails on AppVeyor. Need to debug" if Fluent.windows? && !ack

    input_conf = target_config + %[
                   <transport tls>
                     insecure true
                   </transport>
                 ]
    target_input_driver = create_target_input_driver(conf: input_conf)

    output_conf = %[
      send_timeout 5
      require_ack_response #{ack}
      transport tls
      tls_insecure_mode true
      <server>
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
      <buffer>
        #flush_mode immediate
        flush_interval 0s
        flush_at_shutdown false # suppress errors in d.instance_shutdown
      </buffer>
    ]
    @d = d = create_driver(output_conf)

    time = event_time("2011-01-02 13:14:15 UTC")
    records = [{"a" => 1}, {"a" => 2}]
    target_input_driver.run(expect_records: 2, timeout: 3) do
      d.run(default_tag: 'test', wait_flush_completion: false, shutdown: false) do
        records.each do |record|
          d.feed(time, record)
        end
      end
    end

    events = target_input_driver.events
    assert{ events != [] }
    assert_equal(['test', time, records[0]], events[0])
    assert_equal(['test', time, records[1]], events[1])
  end

  test 'a destination node not supporting responses by just ignoring' do
    target_input_driver = create_target_input_driver(response_stub: ->(_option) { nil }, disconnect: false)

    @d = d = create_driver(config + %[
      require_ack_response true
      ack_response_timeout 1s
      <buffer tag>
        flush_mode immediate
        retry_type periodic
        retry_wait 30s
        flush_at_shutdown false # suppress errors in d.instance_shutdown
        flush_thread_interval 30s
      </buffer>
    ])

    node = d.instance.nodes.first
    delayed_commit_timeout_value = nil

    time = event_time("2011-01-02 13:14:15 UTC")

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    target_input_driver.end_if{ d.instance.rollback_count > 0 }
    target_input_driver.end_if{ !node.available? }
    target_input_driver.run(expect_records: 2, timeout: 25) do
      d.run(default_tag: 'test', timeout: 20, wait_flush_completion: false, shutdown: false, flush: false) do
        delayed_commit_timeout_value = d.instance.delayed_commit_timeout
        d.feed([[time, records[0]], [time,records[1]]])
      end
    end

    assert_equal (1 + 2), delayed_commit_timeout_value

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]

    assert{ d.instance.rollback_count > 0 }

    logs = d.instance.log.logs
    assert{ logs.any?{|log| log.include?("no response from node. regard it as unavailable.") } }
  end

  test 'a destination node not supporting responses by disconnection' do
    target_input_driver = create_target_input_driver(response_stub: ->(_option) { nil }, disconnect: true)

    @d = d = create_driver(config + %[
      require_ack_response true
      ack_response_timeout 1s
      <buffer tag>
        flush_mode immediate
        retry_type periodic
        retry_wait 30s
        flush_at_shutdown false # suppress errors in d.instance_shutdown
        flush_thread_interval 30s
      </buffer>
    ])

    node = d.instance.nodes.first
    delayed_commit_timeout_value = nil

    time = event_time("2011-01-02 13:14:15 UTC")

    records = [
      {"a" => 1},
      {"a" => 2}
    ]
    target_input_driver.end_if{ d.instance.rollback_count > 0 }
    target_input_driver.end_if{ !node.available? }
    target_input_driver.run(expect_records: 2, timeout: 25) do
      d.run(default_tag: 'test', timeout: 20, wait_flush_completion: false, shutdown: false, flush: false) do
        delayed_commit_timeout_value = d.instance.delayed_commit_timeout
        d.feed([[time, records[0]], [time,records[1]]])
      end
    end

    assert_equal (1 + 2), delayed_commit_timeout_value

    events = target_input_driver.events
    assert_equal ['test', time, records[0]], events[0]
    assert_equal ['test', time, records[1]], events[1]

    assert{ d.instance.rollback_count > 0 }

    logs = d.instance.log.logs
    assert{ logs.any?{|log| log.include?("no response from node. regard it as unavailable.") } }
  end

  test 'authentication_with_shared_key' do
    input_conf = target_config + %[
                   <security>
                     self_hostname in.localhost
                     shared_key fluentd-sharedkey
                     <client>
                       host 127.0.0.1
                     </client>
                   </security>
                 ]
    target_input_driver = create_target_input_driver(conf: input_conf)

    output_conf = %[
      send_timeout 51
      <security>
        self_hostname localhost
        shared_key fluentd-sharedkey
      </security>
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
        shared_key fluentd-sharedkey
      </server>
    ]
    @d = d = create_driver(output_conf)

    time = event_time("2011-01-02 13:14:15 UTC")
    records = [
      {"a" => 1},
      {"a" => 2}
    ]

    target_input_driver.run(expect_records: 2, timeout: 15) do
      d.run(default_tag: 'test') do
        records.each do |record|
          d.feed(time, record)
        end
      end
    end

    events = target_input_driver.events
    assert{ events != [] }
    assert_equal(['test', time, records[0]], events[0])
    assert_equal(['test', time, records[1]], events[1])
  end

  data(
    'without name' => ['', TARGET_HOST],
    'with name' => ['name mynode', 'mynode'],
  )
  test 'handshake failure shows the name of the server, or the host without a name' do |(name_line, expected)|
    server = TCPServer.new(TARGET_HOST, 0)
    server_thread = Thread.new do
      sock = server.accept
      sock.write(['HELO'].to_msgpack)
    ensure
      sock&.close
    end

    @d = d = create_driver(%[
      heartbeat_type none
      <security>
        self_hostname localhost
        shared_key fluentd-sharedkey
      </security>
      <server>
        #{name_line}
        host #{TARGET_HOST}
        port #{server.local_address.ip_port}
      </server>
    ])

    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
    d.run(shutdown: false) do
      assert_raise(Fluent::Plugin::ForwardOutput::ConnectionClosedError.new("failed to establish connection with node #{expected}")) do
        d.instance.nodes.first.send_data('test', chunk)
      end
    end
    assert(d.logs.any? { |log| log.include?("received invalid helo message from #{expected}\n") }, d.logs.join)
  ensure
    server_thread&.kill
    server&.close
  end

  data(
    'without name' => ['', 'name=nil'],
    'with name' => ['name mynode', 'name="mynode"'],
  )
  test 'detached and recovered warnings show the name of the server as a field' do |(name_line, expected)|
    @d = d = create_driver(%[
      <server>
        #{name_line}
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ])
    node = d.instance.nodes.first
    server = "#{expected} host=\"#{TARGET_HOST}\" port=#{@target_port}"

    hard_timeout = true
    stub(node.failure).hard_timeout? { hard_timeout }
    assert_true node.tick
    assert(d.logs.any? { |log| log.include?("detached forwarding server #{server} hard_timeout=true\n") }, d.logs.join)

    stub(node.failure).sample_size { d.instance.recover_sample_size + 1 }
    assert_true node.heartbeat
    assert(d.logs.any? { |log| log.include?("recovered forwarding server #{server}\n") }, d.logs.join)

    hard_timeout = false
    stub(node.failure).phi { d.instance.phi_threshold + 1 }
    assert_true node.tick
    assert(d.logs.any? { |log| log.include?("detached forwarding server #{server} phi=#{d.instance.phi_threshold + 1} phi_threshold=#{d.instance.phi_threshold}\n") }, d.logs.join)
  end

  test 'keepalive + shared_key' do
    input_conf = target_config + %[
                   <security>
                     self_hostname in.localhost
                     shared_key fluentd-sharedkey
                   </security>
                 ]
    target_input_driver = create_target_input_driver(conf: input_conf)

    output_conf = %[
      send_timeout 51
      keepalive true
      <security>
        self_hostname localhost
        shared_key fluentd-sharedkey
      </security>
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ]
    @d = d = create_driver(output_conf)

    time = event_time('2011-01-02 13:14:15 UTC')
    records = [{ 'a' => 1 }, { 'a' => 2 }]
    records2 = [{ 'b' => 1}, { 'b' => 2}]
    target_input_driver.run(expect_records: 4, timeout: 15) do
      d.run(default_tag: 'test') do
        records.each do |record|
          d.feed(time, record)
        end

        d.flush # emit buffer to reuse same socket later
        records2.each do |record|
          d.feed(time, record)
        end
      end
    end

    events = target_input_driver.events
    assert{ events != [] }
    assert_equal(['test', time, records[0]], events[0])
    assert_equal(['test', time, records[1]], events[1])
    assert_equal(['test', time, records2[0]], events[2])
    assert_equal(['test', time, records2[1]], events[3])
  end

   test 'authentication_with_user_auth' do
    input_conf = target_config + %[
                   <security>
                     self_hostname in.localhost
                     shared_key fluentd-sharedkey
                     user_auth true
                     <user>
                       username fluentd
                       password fluentd
                     </user>
                     <client>
                       host 127.0.0.1
                     </client>
                   </security>
                 ]
    target_input_driver = create_target_input_driver(conf: input_conf)

    output_conf = %[
      send_timeout 51
      <security>
        self_hostname localhost
        shared_key fluentd-sharedkey
      </security>
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
        shared_key fluentd-sharedkey
        username fluentd
        password fluentd
      </server>
    ]
    @d = d = create_driver(output_conf)

    time = event_time("2011-01-02 13:14:15 UTC")
    records = [
      {"a" => 1},
      {"a" => 2}
    ]

    target_input_driver.run(expect_records: 2, timeout: 15) do
      d.run(default_tag: 'test') do
        records.each do |record|
          d.feed(time, record)
        end
      end
    end

    events = target_input_driver.events
    assert{ events != [] }
    assert_equal(['test', time, records[0]], events[0])
    assert_equal(['test', time, records[1]], events[1])
  end

  # This test is not 100% but test failed with previous Node implementation which has race condition
  test 'Node with security is thread-safe on multi threads' do
    input_conf = target_config + %[
                   <security>
                     self_hostname in.localhost
                     shared_key fluentd-sharedkey
                     <client>
                       host 127.0.0.1
                     </client>
                   </security>
                 ]
    target_input_driver = create_target_input_driver(conf: input_conf)
    output_conf = %[
      send_timeout 51
      <security>
        self_hostname localhost
        shared_key fluentd-sharedkey
      </security>
      <server>
        name test
        host #{TARGET_HOST}
        port #{@target_port}
        shared_key fluentd-sharedkey
      </server>
    ]
    @d = d = create_driver(output_conf)

    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
    target_input_driver.run(timeout: 15) do
      d.run(shutdown: false) do
        node = d.instance.nodes.first
        arr = []
        4.times {
          arr << Thread.new {
            node.send_data('test', chunk) rescue nil
          }
        }
        arr.each { |a| a.join }
      end
    end

    logs = d.logs
    assert_false(logs.any? { |log|
                   log.include?("invalid format for PONG message") || log.include?("shared key mismatch")
                 }, "Actual log:\n#{logs.join}")
  end

  def create_target_input_driver(response_stub: nil, disconnect: false, conf: target_config)
    require 'fluent/plugin/in_forward'

    # TODO: Support actual TCP heartbeat test
    Fluent::Test::Driver::Input.new(Fluent::Plugin::ForwardInput) {
      if response_stub.nil?
        # do nothing because in_forward responds for ack option in default
      else
        define_method(:response) do |options|
          return response_stub.(options)
        end
      end
    }.configure(conf)
  end

  test 'heartbeat_type_none' do
    @d = d = create_driver(config + "\nheartbeat_type none")
    node = d.instance.nodes.first
    assert_equal Fluent::Plugin::ForwardOutput::NoneHeartbeatNode, node.class

    d.instance_start
    assert_nil d.instance.instance_variable_get(:@loop)   # no HeartbeatHandler, or HeartbeatRequestTimer
    assert_nil d.instance.instance_variable_get(:@thread) # no HeartbeatHandler, or HeartbeatRequestTimer

    stub(node.failure).phi { raise 'Should not be called' }
    node.tick
    assert_true node.available?
  end

  test 'heartbeat_type_udp' do
    @d = d = create_driver(config + "\nheartbeat_type udp")

    d.instance_start
    usock = d.instance.instance_variable_get(:@usock)
    servers = d.instance.instance_variable_get(:@_servers)
    timers = d.instance.instance_variable_get(:@_timers)
    assert_equal Fluent::PluginHelper::Socket::WrappedSocket::UDP, usock.class
    assert_kind_of UDPSocket, usock
    assert servers.find{|s| s.title == :out_forward_heartbeat_receiver }
    assert timers.include?(:out_forward_heartbeat_request)

    mock(usock).send("\0", 0, Socket.pack_sockaddr_in(@target_port, '127.0.0.1')).once
    d.instance.send(:on_heartbeat_timer)
  end

  test 'acts_as_secondary' do
    i = Fluent::Plugin::ForwardOutput.new
    conf = config_element(
      'match',
      'primary.**',
      {'@type' => 'forward'},
      [
        config_element('server', '', {'host' => '127.0.0.1'}),
        config_element('secondary', '', {}, [
            config_element('server', '', {'host' => '192.168.1.2'}),
            config_element('server', '', {'host' => '192.168.1.3'})
          ]),
      ]
    )
    assert_nothing_raised do
      i.configure(conf)
    end
  end

  test 'when out_forward has @id' do
    # cancel https://github.com/fluent/fluentd/blob/077508ac817b7637307434d0c978d7cdc3d1c534/lib/fluent/plugin_id.rb#L43-L53
    # it always return true in test
    mock.proxy(Fluent::Plugin).new_sd('static', parent: anything) { |v|
      stub(v).plugin_id_for_test? { false }
    }.once

    output = Fluent::Test::Driver::Output.new(Fluent::Plugin::ForwardOutput) {
      def plugin_id_for_test?
        false
      end
    }

    assert_nothing_raised do
      output.configure(config + %[
        @id unique_out_forward
      ])
    end
  end

  sub_test_case 'verify_connection_at_startup' do
    test 'nodes are not available' do
      @d = d = create_driver(config + %[
        verify_connection_at_startup true
      ])
      e = assert_raise Fluent::UnrecoverableError do
        d.instance_start
      end
      if Fluent.windows?
        assert_match(/No connection could be made because the target machine actively refused it/, e.message)
      else
        assert_match(/Connection refused/, e.message)
      end

      d.instance_shutdown
    end

    test 'nodes_shared_key_miss_match' do
      input_conf = target_config + %[
                   <security>
                     self_hostname in.localhost
                     shared_key fluentd-sharedkey
                   </security>
                 ]
      target_input_driver = create_target_input_driver(conf: input_conf)
      output_conf = %[
        transport tcp
        verify_connection_at_startup true
        <security>
          self_hostname localhost
          shared_key key_miss_match
        </security>

        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
      ]
      @d = d = create_driver(output_conf)

      target_input_driver.run(expect_records: 1, timeout: 1) do
        e = assert_raise Fluent::UnrecoverableError do
          d.instance_start
        end
        assert_match(/failed to establish connection/, e.message)
      end
    end

    test 'nodes_shared_key_miss_match with TLS' do
      input_conf = target_config + %[
                   <security>
                     self_hostname in.localhost
                     shared_key fluentd-sharedkey
                   </security>
                   <transport tls>
                     insecure true
                   </transport>
                 ]
      target_input_driver = create_target_input_driver(conf: input_conf)
      output_conf = %[
        transport tls
        tls_insecure_mode true
        verify_connection_at_startup true
        <security>
          self_hostname localhost
          shared_key key_miss_match
        </security>

        <server>
          host #{TARGET_HOST}
          port #{@target_port}
        </server>
      ]
      @d = d = create_driver(output_conf)

      target_input_driver.run(expect_records: 1, timeout: 1) do
        e = assert_raise Fluent::UnrecoverableError do
          d.instance_start
        end

        assert_match(/failed to establish connection/, e.message)
      end
    end

    test 'nodes_shared_key_match' do
      input_conf = target_config + %[
                       <security>
                         self_hostname in.localhost
                         shared_key fluentd-sharedkey
                       </security>
                     ]
      target_input_driver = create_target_input_driver(conf: input_conf)
      output_conf = %[
          verify_connection_at_startup true
          <security>
            self_hostname localhost
            shared_key fluentd-sharedkey
          </security>
          <server>
            name test
            host #{TARGET_HOST}
            port #{@target_port}
          </server>
      ]
      @d = d = create_driver(output_conf)

      time = event_time("2011-01-02 13:14:15 UTC")
      records = [{ "a" => 1 }, { "a" => 2 }]

      target_input_driver.run(expect_records: 2, timeout: 3) do
        d.run(default_tag: 'test') do
          records.each do |record|
            d.feed(time, record)
          end
        end
      end

      events = target_input_driver.events
      assert_false events.empty?
      assert_equal(['test', time, records[0]], events[0])
      assert_equal(['test', time, records[1]], events[1])
    end
  end

  test 'Create new connection per send_data' do
    target_input_driver = create_target_input_driver(conf: target_config)
    output_conf = config
    d = create_driver(output_conf)

    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
    mock.proxy(d.instance).socket_create_tcp(TARGET_HOST, @target_port,
                                             linger_timeout: anything,
                                             send_timeout: anything,
                                             recv_timeout: anything,
                                             connect_timeout: anything,
                                             send_keepalive_packet: anything
                                            ) { |sock| mock(sock).close.once; sock }.twice

    target_input_driver.run(timeout: 15) do
      d.run do
        node = d.instance.nodes.first
        2.times do
          node.send_data('test', chunk) rescue nil
        end
      end
    end
  end

  test 'if no available node' do
    # do not create output driver
    d = create_driver(%[
    <server>
      name test
      standby
      host #{TARGET_HOST}
      port #{@target_port}
    </server>
    ])
    assert_nothing_raised { d.run }
  end

  sub_test_case 'keepalive' do
    test 'Do not create connection per send_data' do
      target_input_driver = create_target_input_driver(conf: target_config)
      output_conf = config + %[
        keepalive true
        keepalive_timeout 2
      ]
      d = create_driver(output_conf)

      chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
      mock.proxy(d.instance).socket_create_tcp(TARGET_HOST, @target_port,
                                               linger_timeout: anything,
                                               send_timeout: anything,
                                               recv_timeout: anything,
                                               connect_timeout: anything,
                                               send_keepalive_packet: anything
                                              ) { |sock| mock(sock).close.once; sock }.once

      target_input_driver.run(timeout: 15) do
        d.run do
          node = d.instance.nodes.first
          2.times do
            node.send_data('test', chunk) rescue nil
          end
        end
      end
    end

    test 'create timer of purging obsolete sockets' do
      output_conf = config + %[keepalive true]
      @d = d = create_driver(output_conf)

      mock(d.instance).timer_execute(:out_forward_heartbeat_request, 1).once
      mock(d.instance).timer_execute(:out_forward_keep_alived_socket_watcher, 5).once
      d.instance_start
    end

    sub_test_case 'with require_ack_response' do
      test 'Create connection per send_data' do
        target_input_driver = create_target_input_driver(conf: target_config)
        output_conf = config + %[
          require_ack_response true
          keepalive true
          keepalive_timeout 2
        ]
        d = create_driver(output_conf)

        chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, nil, nil))
        mock.proxy(d.instance).socket_create_tcp(TARGET_HOST, @target_port,
                                                 linger_timeout: anything,
                                                 send_timeout: anything,
                                                 recv_timeout: anything,
                                                 connect_timeout: anything,
                                                 send_keepalive_packet: anything) { |sock|
          mock(sock).close.once; sock
        }.twice

        target_input_driver.run(timeout: 15) do
          d.run do
            node = d.instance.nodes.first
            2.times do
              node.send_data('test', chunk) rescue nil
            end
          end
        end
      end
    end
  end

  test 'can use metrics plugins and fallback methods' do
    @d = create_driver

    %w[healthy_nodes_count_metrics registered_nodes_count_metrics].each do |metric_name|
      assert_true @d.instance.instance_variable_get(:"@#{metric_name}").is_a?(Fluent::Plugin::Metrics)
    end

    assert_equal 0, @d.instance.healthy_nodes_count
    assert_equal 0, @d.instance.registered_nodes_count
  end

  test 'establish_connection_timeout' do
    @d = d = create_driver(%[
      hard_timeout 1
      <server>
        host #{TARGET_HOST}
        port #{@target_port}
      </server>
    ])

    node = d.instance.nodes.first
    mock_sock = flexmock('socket')
    mock_sock.should_receive(:read_nonblock).with(512).and_return('').at_least.once

    ri = Fluent::Plugin::ForwardOutput::ConnectionManager::RequestInfo.new(:helo)

    assert_true node.available?
    node.establish_connection(mock_sock, ri)
    assert_false node.available?

    logs = d.logs
    assert{ logs.any?{|log| log.include?('handshake timeout after 1.0s') } }
  end

  sub_test_case 'ack_check discards tainted keepalive sockets (#4057)' do
    def create_ack_driver
      create_driver(config + %[
        require_ack_response true
        keepalive true
      ])
    end

    # A keepalive socket whose ack failed or came back mismatched may still
    # carry an in-flight/stale ack for a previous chunk. Returning it to the
    # reuse pool lets that stale ack be read against a chunk sent on the reused
    # socket, permanently offsetting every following ack and flooding the log
    # with 'ack in response and chunk id in sent data are different' warnings.
    data(
      'mismatched ack' => Fluent::Plugin::ForwardOutput::AckHandler::Result::CHUNKID_UNMATCHED,
      'failed ack' => Fluent::Plugin::ForwardOutput::AckHandler::Result::FAILED,
    )
    test 'discards the socket instead of reusing it' do |result|
      @d = d = create_ack_driver
      instance = d.instance
      node = instance.nodes.first
      sock = 'sock'

      # One-shot: only the explicit ack_check below yields; the collect_response
      # that after_shutdown triggers during teardown stays silent.
      fake_ack_handler = Object.new
      fake_ack_handler.instance_variable_set(:@yielded, false)
      fake_ack_handler.define_singleton_method(:collect_response) do |_interval, &block|
        next if @yielded
        @yielded = true
        block.call('chunk-id', node, sock, result, false, 42)
      end
      instance.instance_variable_set(:@ack_handler, fake_ack_handler)
      mock(instance).rollback_write('chunk-id', update_retry: false, write_id: 42).once

      cm = instance.instance_variable_get(:@connection_manager)
      mock(cm).discard(sock).once
      mock(cm).close(sock).never

      instance.__send__(:ack_check, 0)
    end

    test 'reuses the socket on a successful ack' do
      @d = d = create_ack_driver
      instance = d.instance
      node = instance.nodes.first
      sock = 'sock'

      fake_ack_handler = Object.new
      fake_ack_handler.instance_variable_set(:@yielded, false)
      fake_ack_handler.define_singleton_method(:collect_response) do |_interval, &block|
        next if @yielded
        @yielded = true
        block.call('chunk-id', node, sock, Fluent::Plugin::ForwardOutput::AckHandler::Result::SUCCESS)
      end
      instance.instance_variable_set(:@ack_handler, fake_ack_handler)
      stub(instance).commit_write

      cm = instance.instance_variable_get(:@connection_manager)
      mock(cm).close(sock).once
      mock(cm).discard(sock).never

      instance.__send__(:ack_check, 0)
    end
  end

  class FakeSocket < StringIO
    def initialize(on_write: nil)
      super(+'')
      @on_write = on_write
    end

    def write_nonblock(data, exception: false)
      return @on_write.call(data) if @on_write

      write(data)
    end

    def shutdown(_how); end
  end

  def data_chunk(tag = 'test')
    chunk = Fluent::Plugin::Buffer::MemoryChunk.new(Fluent::Plugin::Buffer::Metadata.new(nil, tag, nil))
    chunk.concat([Fluent::EventTime.now, { 'message' => 'test' }].to_msgpack, 1)
    chunk.commit
    chunk
  end

  def reset_socket
    FakeSocket.new(on_write: ->(_data) { raise Errno::ECONNRESET })
  end

  def timeout_socket
    FakeSocket.new(on_write: ->(_data) { raise Fluent::Plugin::ForwardOutput::SendTimeoutError, 'stalled' })
  end

  def ok_socket
    FakeSocket.new
  end

  def stub_node_socket(node, host: TARGET_HOST, &factory)
    stub(@instance).socket_create_tcp(host, node.port, linger_timeout: anything, send_timeout: anything,
                                     recv_timeout: anything, connect_timeout: anything,
                                     send_keepalive_packet: anything, &factory)
  end

  def forwarded_tags(sockets)
    tags = []
    (sockets.is_a?(Array) ? sockets : [sockets]).each do |socket|
      MessagePack::Unpacker.new.feed_each(socket.string) { |message| tags << message.first }
    end
    tags
  end

  def create_custom_driver(servers_conf, conf: '')
    @d = create_driver(%[
      heartbeat_type transport
      recover_wait 3s
      #{conf}
      #{servers_conf}
    ])
    @instance = @d.instance
    @instance.nodes.each { |n| stub(n).send_heartbeat { false } }
    @instance
  end

  def force_route_order(nodes)
    lb = @instance.instance_variable_get(:@load_balancer)
    lb.instance_variable_set(:@weight_array, nodes)
    lb.instance_variable_set(:@rr, 0)
  end

  sub_test_case 'a node disabled outside the heartbeat' do
    def create_standby_driver(primary_host: TARGET_HOST, conf: '')
      @d = create_driver(%[
        heartbeat_type transport
        recover_wait 0
        #{conf}
        <server>
          name primary
          host #{primary_host}
          port #{@target_port}
        </server>
        <server>
          name standby
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby true
        </server>
      ])
      @instance = @d.instance
      @primary = @instance.nodes.find { |n| n.name == 'primary' }
      @standby = @instance.nodes.find { |n| n.name == 'standby' }
      @instance.nodes.each { |n| stub(n).send_heartbeat { false } }
    end

    def run_heartbeat_timer
      @instance.__send__(:on_heartbeat_timer)
    end

    def selected_node
      _, node = @instance.__send__(:service_discovery_select_service) { |n| n }
      node
    end

    test 'the heartbeat timer switches to the standby node' do
      create_standby_driver
      @primary.disable!
      run_heartbeat_timer

      assert_equal @standby, selected_node
    end

    test 'rebuilds the weight array only once 
    while the availability stays the same' do
      create_standby_driver
      mock.proxy(@instance.instance_variable_get(:@load_balancer)).rebalance(anything).once

      @primary.disable!
      2.times { run_heartbeat_timer }
    end

    test 'the heartbeat timer switches to the standby node again after the primary recovers' do
      create_standby_driver
      @primary.disable!
      run_heartbeat_timer
      stub(@primary).send_heartbeat { @primary.heartbeat }
      run_heartbeat_timer
      assert_equal @primary, selected_node

      stub(@primary).send_heartbeat { false }
      @primary.disable!
      run_heartbeat_timer

      assert_equal @standby, selected_node
    end

    test 'the heartbeat timer switches to the standby node for a primary disabled at startup' do
      create_standby_driver(primary_host: 'unexisting.yaaaaaaaaaaaaaay.host.example.com', conf: 'ignore_network_errors_at_startup true')
      assert_false @primary.available?

      run_heartbeat_timer

      assert_equal @standby, selected_node
    end

    data(
      'default (without keepalive or ACKs)' => '',
      'with keepalive and without ACKs' => 'keepalive true',
    )
    test 'a primary that resets writes is replaced by the standby and clears failure history' do |conf|
      create_standby_driver(conf: "#{conf}\nrecover_wait 3s")
      # Warm the failure detector past recover_sample_size so a single heartbeat would
      # otherwise immediately re-enable the primary if @failure were not cleared.
      (@instance.recover_sample_size + 2).times { @primary.heartbeat(false) }
      assert_operator @primary.failure.sample_size, :>, @instance.recover_sample_size

      standby_sock = ok_socket
      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      @instance.write(data_chunk('first'))

      assert_false @primary.available?
      assert_equal 0, @primary.failure.sample_size
      assert_equal ['first'], forwarded_tags(standby_sock)
      assert_true @d.logs.any? { |line| line.include?('detached forwarding server') && line.include?('primary') }

      # A single successful heartbeat must not immediately flip the primary back on.
      @primary.heartbeat(true)
      assert_false @primary.available?
      assert_equal @standby, selected_node
    end

    test 'a recovering primary does not prevent the failed flush from reaching standby with recover_wait 0' do
      create_standby_driver(conf: 'recover_wait 0')
      standby_sock = ok_socket
      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      @instance.write(data_chunk('recovering'))

      assert_false @primary.available?
      assert_equal ['recovering'], forwarded_tags(standby_sock)
    end

    data(
      'without ACKs' => '',
      'with ACKs' => 'require_ack_response true',
    )
    test 'multiple resets on reused keepalive connections alone do not disable server A (A, A, B)' do |ack_conf|
      servers = %[
        <server>
          name a
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name b
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      create_custom_driver(servers, conf: "keepalive true\n#{ack_conf}")
      node_a = @instance.nodes.find { |n| n.name == 'a' }
      node_b = @instance.nodes.find { |n| n.name == 'b' }
      cache = @instance.instance_variable_get(:@connection_manager).instance_variable_get(:@socket_cache)

      # Populate two pooled keepalive sockets for A (check out both before checkin).
      pooled_a = Array.new(2) { reset_socket }
      key_a = [TARGET_HOST, node_a.port, 'a']
      pooled_a.each { |sock| cache.checkout_or(key_a) { sock } }
      pooled_a.each { |sock| cache.checkin(sock) }

      b_sock = ok_socket
      fresh_a_opened = false
      stub_node_socket(node_a) { fresh_a_opened = true; reset_socket }
      stub_node_socket(node_b) { b_sock }

      force_route_order([node_a, node_a, node_b])
      if ack_conf.empty?
        @instance.write(data_chunk('via_b'))
      else
        @instance.try_write(data_chunk('via_b'))
      end

      assert_false fresh_a_opened
      assert_equal 0, cache.instance_variable_get(:@available_sockets)[key_a].size
      assert_true node_a.available?
      assert_equal ['via_b'], forwarded_tags(b_sock)
    end

    test 'a reused keepalive reset followed by a fresh connection reset disables server A when B succeeds' do
      servers = %[
        <server>
          name a
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name b
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      create_custom_driver(servers, conf: 'keepalive true')
      node_a = @instance.nodes.find { |n| n.name == 'a' }
      node_b = @instance.nodes.find { |n| n.name == 'b' }
      cache = @instance.instance_variable_get(:@connection_manager).instance_variable_get(:@socket_cache)

      reused_a = reset_socket
      key_a = [TARGET_HOST, node_a.port, 'a']
      cache.checkout_or(key_a) { reused_a }
      cache.checkin(reused_a)

      b_sock = ok_socket
      fresh_a_opened = false
      stub_node_socket(node_a) { fresh_a_opened = true; reset_socket }
      stub_node_socket(node_b) { b_sock }

      force_route_order([node_a, node_a, node_b])
      @instance.write(data_chunk('via_b'))

      assert_true fresh_a_opened
      assert_equal 0, cache.instance_variable_get(:@available_sockets)[key_a].size
      assert_false node_a.available?
      assert_equal 0, node_a.failure.sample_size
      assert_equal ['via_b'], forwarded_tags(b_sock)
    end

    data(
      'without keepalive' => '',
      'with keepalive' => 'keepalive true',
    )
    test 'same-flush reconnect succeeds without disabling primary or using standby' do |conf|
      create_standby_driver(conf: "#{conf}\nrecover_wait 3s")
      standby_sock = ok_socket
      recovery_sock = ok_socket
      attempts = 0
      stub_node_socket(@primary) do
        attempts += 1
        attempts == 1 ? reset_socket : recovery_sock
      end
      stub_node_socket(@standby) { standby_sock }

      @instance.write(data_chunk('reconnected'))

      assert_equal 2, attempts
      assert_true @primary.available?
      assert_equal [], forwarded_tags(standby_sock)
      assert_equal ['reconnected'], forwarded_tags(recovery_sock)
      assert_false @d.logs.any? { |line| line.include?('detached forwarding server') }
    end

    test 'two regular servers that both reset in one flush stay available for the next retry' do
      servers = %[
        <server>
          name a
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name b
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      create_custom_driver(servers)
      node_a = @instance.nodes.find { |n| n.name == 'a' }
      node_b = @instance.nodes.find { |n| n.name == 'b' }
      [node_a, node_b].each do |node|
        (@instance.recover_sample_size + 2).times { node.heartbeat(false) }
      end
      samples_a = node_a.failure.sample_size
      samples_b = node_b.failure.sample_size

      phase = :reset
      sock_a = ok_socket
      sock_b = ok_socket
      stub_node_socket(node_a) { phase == :reset ? reset_socket : sock_a }
      stub_node_socket(node_b) { phase == :reset ? reset_socket : sock_b }

      assert_raise(Errno::ECONNRESET) do
        @instance.write(data_chunk('retry_both'))
      end

      assert_true node_a.available?
      assert_true node_b.available?
      assert_equal samples_a, node_a.failure.sample_size
      assert_equal samples_b, node_b.failure.sample_size

      phase = :recover
      @instance.write(data_chunk('retry_both'))

      assert_equal ['retry_both'], forwarded_tags([sock_a, sock_b])
      assert_true node_a.available?
      assert_true node_b.available?
    end

    test 'single server stays available and preserves failure history after write disconnect' do
      servers = %[
        <server>
          name only
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      create_custom_driver(servers)
      only = @instance.nodes.first
      only.heartbeat(false)
      samples_before = only.failure.sample_size

      attempts = 0
      recovery_sock = ok_socket
      stub_node_socket(only) do
        attempts += 1
        attempts <= 6 ? reset_socket : recovery_sock
      end

      assert_raise(Errno::ECONNRESET) do
        @instance.write(data_chunk('retry_me'))
      end
      assert_true only.available?
      assert_equal samples_before, only.failure.sample_size

      # Next retry reaches the recovered server immediately.
      @instance.write(data_chunk('retry_me'))
      assert_equal ['retry_me'], forwarded_tags(recovery_sock)
    end

    test 'primary with unavailable standby stays available when write disconnects' do
      create_standby_driver(conf: 'recover_wait 3s')
      @standby.disable!
      run_heartbeat_timer

      stub_node_socket(@primary) { reset_socket }
      assert_raise(Errno::ECONNRESET) do
        @instance.write(data_chunk('no_alt'))
      end

      assert_true @primary.available?
    end

    test 'local chunk read error after a write disconnect propagates as unrecoverable without disabling primary' do
      create_standby_driver(conf: 'recover_wait 3s')
      standby_sock = ok_socket
      stub_node_socket(@standby) { standby_sock }

      attempts = 0
      stub_node_socket(@primary) { ok_socket }
      stub(@primary).send_data_actual do |_sock, _tag, _chunk|
        attempts += 1
        if attempts == 1
          err = Errno::ECONNRESET.new
          err.extend(Fluent::Plugin::ForwardOutput::WriteDisconnected)
          raise err
        end
        raise ArgumentError, 'bad local chunk'
      end

      assert_raise(ArgumentError) do
        @instance.write(data_chunk('local_err'))
      end

      assert_true @primary.available?
      assert_equal [], forwarded_tags(standby_sock)
    end

    data(
      'P, P, O' => [:p, :p, :o],
      'O, P, P' => [:o, :p, :p],
    )
    test 'failover to standby is independent of round-robin order' do |order|
      servers = %[
        <server>
          name p
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name o
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name s
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby true
        </server>
      ]
      create_custom_driver(servers)
      nodes = {
        p: @instance.nodes.find { |n| n.name == 'p' },
        o: @instance.nodes.find { |n| n.name == 'o' },
        s: @instance.nodes.find { |n| n.name == 's' },
      }
      standby_sock = ok_socket

      stub_node_socket(nodes[:p]) { reset_socket }
      stub_node_socket(nodes[:o]) { raise Errno::ECONNREFUSED }
      stub_node_socket(nodes[:s]) { standby_sock }

      force_route_order(order.map { |k| nodes[k] })
      @instance.write(data_chunk('via_standby'))

      assert_false nodes[:p].available?
      assert_true nodes[:o].available?
      assert_equal ['via_standby'], forwarded_tags(standby_sock)
    end

    test 'regular server with broken handshake is skipped so healthy server B receives chunks' do
      servers = %[
        <server>
          name a
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name b
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      create_custom_driver(servers)
      node_a = @instance.nodes.find { |n| n.name == 'a' }
      node_b = @instance.nodes.find { |n| n.name == 'b' }
      b_sock = ok_socket

      stub_node_socket(node_a) { ok_socket }
      stub(node_a).ensure_established_connection { raise MessagePack::MalformedFormatError, 'invalid helo' }
      stub_node_socket(node_b) { b_sock }

      force_route_order([node_a, node_b])
      @instance.write(data_chunk('via_b'))

      assert_equal ['via_b'], forwarded_tags(b_sock)
      assert_true node_b.available?
    end

    test 'broken standby handshake after primary reset preserves retryable error for recovered primary' do
      create_standby_driver(conf: 'recover_wait 3s')
      primary_phase = :reset
      recovered_sock = ok_socket
      stub_node_socket(@primary) { primary_phase == :reset ? reset_socket : recovered_sock }
      stub_node_socket(@standby) { ok_socket }
      stub(@standby).ensure_established_connection { raise MessagePack::MalformedFormatError, 'invalid helo' }

      assert_raise(Errno::ECONNRESET) do
        @instance.write(data_chunk('retry_primary'))
      end
      assert_true @primary.available?

      primary_phase = :recover
      @instance.write(data_chunk('retry_primary'))
      assert_equal ['retry_primary'], forwarded_tags(recovered_sock)
    end

    test 'promoted standby refusing connections falls back to next healthy standby without retrying it' do
      servers = %[
        <server>
          name p
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          weight 60
        </server>
        <server>
          name s1
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          weight 60
          standby true
        </server>
        <server>
          name s2
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          weight 60
          standby true
        </server>
      ]
      create_custom_driver(servers)
      node_p = @instance.nodes.find { |n| n.name == 'p' }
      node_s1 = @instance.nodes.find { |n| n.name == 's1' }
      node_s2 = @instance.nodes.find { |n| n.name == 's2' }

      s1_attempts = 0
      s2_sock_1 = ok_socket
      s2_sock_2 = ok_socket
      flush_num = 1
      stub_node_socket(node_p) { reset_socket }
      stub_node_socket(node_s1) { s1_attempts += 1; raise Errno::ECONNREFUSED }
      stub_node_socket(node_s2) { flush_num == 1 ? s2_sock_1 : s2_sock_2 }

      # Flush 1: P resets, S1 refuses, S2 accepts -> P is detached and routes promote only S1.
      @instance.write(data_chunk('first'))
      assert_false node_p.available?
      assert_equal ['first'], forwarded_tags(s2_sock_1)

      # Flush 2: S1 is in @weight_array (6 copies for weight 60) and refuses; S2 must take over
      # without select_standby re-attempting S1.
      lb = @instance.instance_variable_get(:@load_balancer)
      s1_routes_count = lb.instance_variable_get(:@weight_array).count(node_s1)
      assert_operator s1_routes_count, :>, 0
      s1_attempts = 0
      flush_num = 2

      @instance.write(data_chunk('second'))
      assert_equal s1_routes_count, s1_attempts
      assert_equal ['second'], forwarded_tags(s2_sock_2)
    end

    test 'write disconnect followed by ECONNREFUSED on same node still fails over and detaches it' do
      create_standby_driver(conf: 'recover_wait 3s')
      standby_sock = ok_socket
      attempts = 0
      stub_node_socket(@primary) do
        attempts += 1
        attempts == 1 ? reset_socket : raise(Errno::ECONNREFUSED)
      end
      stub_node_socket(@standby) { standby_sock }

      @instance.write(data_chunk('reset_then_refused'))

      assert_false @primary.available?
      assert_equal ['reset_then_refused'], forwarded_tags(standby_sock)
    end

    test 'promoted standby with a broken handshake falls back to the next healthy standby' do
      servers = %w[p s1 s2].map { |name| <<~CONF }.join
        <server>
          name #{name}
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby #{name != 'p'}
        </server>
      CONF
      create_custom_driver(servers)
      node_p, node_s1, node_s2 = @instance.nodes
      s2_socks = []
      stub_node_socket(node_p) { reset_socket }
      stub_node_socket(node_s1) { ok_socket }
      stub(node_s1).ensure_established_connection { raise MessagePack::MalformedFormatError, 'invalid helo' }
      stub_node_socket(node_s2) { ok_socket.tap { |s| s2_socks << s } }

      @instance.write(data_chunk('first'))
      assert_false node_p.available?
      @instance.write(data_chunk('second'))

      assert_equal ['first', 'second'], forwarded_tags(s2_socks)
    end

    test 'promoted standby that disables itself does not block the next standby' do
      servers = %w[p s1 s2].map { |name| <<~CONF }.join
        <server>
          name #{name}
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby #{name != 'p'}
        </server>
      CONF
      create_custom_driver(servers)
      node_p, node_s1, node_s2 = @instance.nodes
      s1_connections = 0
      s2_socks = []
      stub_node_socket(node_p) { reset_socket }
      stub_node_socket(node_s1) { ok_socket }
      stub(node_s1).ensure_established_connection do
        s1_connections += 1
        if s1_connections > 1
          node_s1.disable!
          raise Fluent::Plugin::ForwardOutput::ConnectionClosedError
        end
      end
      stub_node_socket(node_s2) { ok_socket.tap { |s| s2_socks << s } }

      @instance.write(data_chunk('first'))
      assert_false node_p.available?
      @instance.write(data_chunk('second'))
      assert_false node_s1.available?
      @instance.write(data_chunk('third'))

      assert_equal ['second', 'third'], forwarded_tags(s2_socks)
    end

    test 'in ACK mode, a failed server is not logged for a chunk of fluent.warn events' do
      create_standby_driver(conf: "require_ack_response true\nkeepalive true")
      standby_sock = ok_socket
      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      @instance.try_write(data_chunk('fluent.warn'))

      assert_equal ['fluent.warn'], forwarded_tags(standby_sock)
      assert_equal [], @d.logs.grep(/sent it to another server/)
    end

    test 'in ACK mode with keepalive, primary write disconnect logs warning with server and error' do
      create_standby_driver(conf: "require_ack_response true\nkeepalive true\nrecover_wait 3s")
      standby_sock = ok_socket
      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      @instance.try_write(data_chunk('ack_warn'))

      assert_equal ['ack_warn'], forwarded_tags(standby_sock)
      assert_true @primary.available?
      assert_true @d.logs.any? { |line|
        line.include?('failed to send a chunk to a forwarding server, sent it to another server') &&
          line.include?('name="primary"') &&
          line.include?('Errno::ECONNRESET')
      }
    end

    test 'slow flush finishing after recovery does not detach the recovered primary' do
      create_standby_driver(conf: 'recover_wait 1s')
      entered_slow_standby = Queue.new
      release_slow_standby = Queue.new
      standby_calls = 0
      standby_mutex = Mutex.new
      standby_sock_fast = ok_socket
      standby_sock_slow = ok_socket

      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) do
        call_num = standby_mutex.synchronize { standby_calls += 1 }
        if call_num == 1
          entered_slow_standby << true
          release_slow_standby.pop
          standby_sock_slow
        else
          standby_sock_fast
        end
      end

      slow_thread = Thread.new do
        @instance.write(data_chunk('slow'))
      end
      entered_slow_standby.pop

      # Fast flush fails on primary and detaches it via standby.
      @instance.write(data_chunk('fast'))
      assert_false @primary.available?

      # Primary recovers via heartbeats while the slow flush is still in flight on standby.
      stub(@primary).send_heartbeat { @primary.heartbeat(true) }
      (@instance.recover_sample_size + 1).times { run_heartbeat_timer }
      assert_true @primary.available?

      # Slow flush finishes on standby and must not detach the recovered primary.
      release_slow_standby << true
      slow_thread.join(5)
      assert_false slow_thread.alive?
      assert_true @primary.available?
    end

    test 'fallback distributes chunks evenly across equal-weight standbys in ACK mode with keepalive' do
      servers = %[
        <server>
          name primary
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          weight 120
        </server>
        <server>
          name s1
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          weight 60
          standby true
        </server>
        <server>
          name s2
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          weight 60
          standby true
        </server>
      ]
      create_custom_driver(servers, conf: "require_ack_response true\nkeepalive true")
      primary = @instance.nodes.find { |n| n.name == 'primary' }
      s1 = @instance.nodes.find { |n| n.name == 's1' }
      s2 = @instance.nodes.find { |n| n.name == 's2' }

      s1_socks = []
      s2_socks = []
      stub_node_socket(primary) { reset_socket }
      stub_node_socket(s1) { ok_socket.tap { |s| s1_socks << s } }
      stub_node_socket(s2) { ok_socket.tap { |s| s2_socks << s } }

      12.times { |i| @instance.try_write(data_chunk("chunk_#{i}")) }

      assert_equal 6, forwarded_tags(s1_socks).size
      assert_equal 6, forwarded_tags(s2_socks).size
    end

    test 'local chunk IO error (Errno::ENOENT) after a write disconnect does not disable primary' do
      create_standby_driver(conf: 'recover_wait 3s')
      standby_sock = ok_socket
      stub_node_socket(@standby) { standby_sock }

      attempts = 0
      stub_node_socket(@primary) { ok_socket }
      stub(@primary).send_data_actual do |_sock, _tag, _chunk|
        attempts += 1
        if attempts == 1
          err = Errno::ECONNRESET.new
          err.extend(Fluent::Plugin::ForwardOutput::WriteDisconnected)
          raise err
        end
        raise Errno::ENOENT, 'chunk file missing'
      end

      assert_raise(Errno::ENOENT) do
        @instance.write(data_chunk('missing_chunk'))
      end

      assert_true @primary.available?
      assert_equal [], forwarded_tags(standby_sock)
    end

    test 'ack_check skips rollback and logs no unexpected error for failed send EOF' do
      create_standby_driver(conf: "require_ack_response true\nkeepalive false\nrecover_wait 3s")
      fake_ack_handler = Object.new
      fake_ack_handler.instance_variable_set(:@yielded, false)
      primary = @primary
      sock = ok_socket
      fake_ack_handler.define_singleton_method(:collect_response) do |_interval, &block|
        next if @yielded
        @yielded = true
        block.call('chunk-id', primary, sock, Fluent::Plugin::ForwardOutput::AckHandler::Result::FAILED, true, 99)
      end
      @instance.instance_variable_set(:@ack_handler, fake_ack_handler)
      mock(@instance).rollback_write(anything, update_retry: anything, write_id: anything).never

      @instance.__send__(:ack_check, 1)

      assert_false @d.logs.any? { |line| line.include?('unexpected error while receiving ack') }
    end

    data('DNS changes before detach' => false,
         'DNS changes after first failed heartbeat' => true)
    test 'detached primary clears DNS cache and recovers on new address' do |fail_heartbeat_first|
      create_standby_driver(primary_host: 'primary.example.test', conf: "ignore_network_errors_at_startup true\nrecover_wait 1s\nhard_timeout 1s")
      @primary.instance_variable_set(:@available, true)
      stub(@primary).resolve_dns! { '127.0.0.1' }
      assert_equal '127.0.0.1', @primary.resolved_host

      standby_sock = ok_socket
      stub_node_socket(@primary, host: '127.0.0.1') { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      @instance.write(data_chunk('failover'))
      assert_false @primary.available?
      assert_nil @primary.instance_variable_get(:@resolved_host)
      assert_equal ['failover'], forwarded_tags(standby_sock)

      if fail_heartbeat_first
        # Simulate heartbeat re-caching the old IP and then stalling past hard_timeout.
        @primary.instance_variable_set(:@resolved_host, '127.0.0.1')
        @primary.failure.clear
        @primary.tick
        assert_nil @primary.instance_variable_get(:@resolved_host)
      end

      stub(@primary).resolve_dns! { '127.0.0.2' }
      assert_equal '127.0.0.2', @primary.resolved_host

      recovered_sock = ok_socket
      stub_node_socket(@primary, host: '127.0.0.2') { recovered_sock }
      stub(@primary).send_heartbeat { @primary.heartbeat(true) }
      (@instance.recover_sample_size + 1).times { run_heartbeat_timer }

      assert_true @primary.available?
      @instance.write(data_chunk('after_recovery'))
      assert_equal ['after_recovery'], forwarded_tags(recovered_sock)
    end

    test 'heartbeat_type none never detaches or fails over to standby on write disconnect' do
      @d = create_driver(%[
        heartbeat_type none
        <server>
          name primary
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name standby
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby true
        </server>
      ])
      @instance = @d.instance
      @primary = @instance.nodes.find { |n| n.name == 'primary' }
      @standby = @instance.nodes.find { |n| n.name == 'standby' }
      standby_sock = ok_socket
      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      assert_raise(Errno::ECONNRESET) do
        @instance.write(data_chunk('none_hb'))
      end

      assert_true @primary.available?
      assert_equal [], forwarded_tags(standby_sock)
    end

    test 'stale write generation prevents detaching a primary after a concurrent successful write' do
      create_standby_driver(conf: 'recover_wait 3s')
      old_generation = @primary.write_generation
      @primary.heartbeat(false)

      changed = @primary.detach_after_send_failure(Errno::ECONNRESET.new, old_generation)

      assert_false changed
      assert_true @primary.available?
    end

    test 'in ACK mode, standby write without ACK does not prematurely detach primary' do
      create_standby_driver(conf: "require_ack_response true\nkeepalive true\nrecover_wait 3s")
      standby_sock = ok_socket
      stub_node_socket(@primary) { reset_socket }
      stub_node_socket(@standby) { standby_sock }

      @instance.try_write(data_chunk('ack_isolated'))

      assert_equal ['ack_isolated'], forwarded_tags(standby_sock)
      # Detachment in ACK mode is intentionally deferred until ACK-mode semantics are confirmed.
      assert_true @primary.available?
    end

    test 'in ACK mode with keepalive, retry reaches recovered primary when standby closes without ACK' do
      primary_port = unused_port(protocol: :tcp)
      standby_port = unused_port(protocol: :tcp)
      primary_phase = :reset
      primary_received = []
      standby_received = []
      servers = []
      mutex = Mutex.new

      primary_server = TCPServer.new(TARGET_HOST, primary_port)
      servers << [primary_server, Thread.new do
        loop do
          sock = primary_server.accept
          Thread.new(sock) do |conn|
            unpacker = MessagePack::Unpacker.new
            while (data = conn.readpartial(65536) rescue nil)
              unpacker.feed_each(data) do |tag, _entries, option|
                mutex.synchronize { primary_received << tag }
                conn.write({ 'ack' => option['chunk'] }.to_msgpack)
              end
            end
            conn.close rescue nil
          end
        end
      rescue IOError, Errno::EBADF
      end]

      standby_server = TCPServer.new(TARGET_HOST, standby_port)
      servers << [standby_server, Thread.new do
        loop do
          sock = standby_server.accept
          Thread.new(sock) do |conn|
            unpacker = MessagePack::Unpacker.new
            while (data = conn.readpartial(65536) rescue nil)
              unpacker.feed_each(data) do |tag, _entries, _option|
                mutex.synchronize do
                  standby_received << tag
                  # Primary recovers after standby accepts the chunk without returning an ACK.
                  primary_phase = :accept
                end
                conn.close
                break
              end
            end
          rescue IOError, Errno::ECONNRESET
            conn.close rescue nil
          end
        end
      rescue IOError, Errno::EBADF
      end]

      begin
        @d = create_driver(%[
          heartbeat_type transport
          require_ack_response true
          keepalive true
          ack_response_timeout 2
          <server>
            name primary
            host #{TARGET_HOST}
            port #{primary_port}
          </server>
          <server>
            name standby
            host #{TARGET_HOST}
            port #{standby_port}
            standby true
          </server>
          <buffer tag>
            @type memory
            flush_mode immediate
            flush_thread_interval 0.05
            flush_thread_burst_interval 0.05
            flush_at_shutdown false
            retry_type periodic
            retry_randomize false
            retry_wait 0.25
            retry_max_times 2
          </buffer>
        ])
        # Intercept primary sockets during the initial reset phase while letting real TCP handle
        # the standby connection and the recovered primary retry.
        orig_tcp = @d.instance.method(:socket_create_tcp)
        @d.instance.define_singleton_method(:socket_create_tcp) do |host, port, **opts, &block|
          if port == primary_port && mutex.synchronize { primary_phase == :reset }
            sock = FakeSocket.new(on_write: ->(_data) { raise Errno::ECONNRESET })
            block ? block.call(sock) : sock
          else
            orig_tcp.call(host, port, **opts, &block)
          end
        end

        @d.run(default_tag: 'ack_retry', timeout: 15, wait_flush_completion: false, shutdown: false, flush: false, force_flush_retry: true) do
          @d.feed(event_time, { 'k' => 'v' })
          waiting(10) { sleep 0.05 until mutex.synchronize { primary_received.include?('ack_retry') } }
        end

        assert_equal ['ack_retry'], mutex.synchronize { standby_received }, -> { @d.logs.join }
        assert_equal ['ack_retry'], mutex.synchronize { primary_received }, -> { @d.logs.join }
        assert_false @d.logs.any? { |line| line.include?('Hit limit for retries') }, -> { @d.logs.join }
      ensure
        servers.each do |server, thread|
          server.close rescue nil
          thread.join(1)
        end
      end
    end
  end

  sub_test_case 'as secondary with a destination that never acks' do
    setup do
      @silent_server = TCPServer.new(TARGET_HOST, 0)
      @silent_port = @silent_server.addr[1]
      @silent_connections = 0
      @silent_thread = Thread.new do
        loop do
          sock = @silent_server.accept
          @silent_connections += 1
          Thread.new(sock) { |s| s.read rescue nil }
        end
      rescue IOError, Errno::EBADF
      end
    end

    teardown do
      @silent_server.close rescue nil
      @silent_thread.join(1)
    end

    data('retry_max_times' => {'retry_type' => 'exponential_backoff', 'retry_max_times' => '2'},
         'retry_timeout' => {'retry_type' => 'periodic', 'retry_timeout' => '4s'})
    test 'the retry limit ends the retry after ack timeouts of the secondary' do |retry_conf|
      @d = d = create_driver(%[
        heartbeat_type none
        require_ack_response true
        ack_response_timeout 1s
        # Windows takes about 2 seconds to refuse a connection to a closed port, and one
        # flush tries the only node several times.
        connect_timeout 0.2
        <server>
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <buffer>
          @type memory
          flush_mode immediate
          flush_at_shutdown false
          retry_wait 1s
          retry_randomize false
          retry_secondary_threshold 0.25
          #{retry_conf.map { |k, v| "#{k} #{v}" }.join("\n")}
        </buffer>
        <secondary>
          @type forward
          heartbeat_type none
          require_ack_response true
          ack_response_timeout 1s
          <server>
            host #{TARGET_HOST}
            port #{@silent_port}
          </server>
        </secondary>
      ])
      buffer = d.instance.buffer
      limit_reached = lambda do
        @silent_connections > 0 &&
          d.instance.retry.nil? &&
          buffer.stage.empty? && buffer.queue.empty? && buffer.dequeued.empty?
      end
      d.run(default_tag: 'test', timeout: 20, wait_flush_completion: false, shutdown: false, flush: false, force_flush_retry: true) do
        d.feed(event_time, {"a" => 1})
        waiting(15) { sleep 0.1 until limit_reached.call }
      end

      assert_true limit_reached.call
    end
  end

  sub_test_case 'as secondary after the retry has ended' do
    # Acks the chunks whose tag is in ack_tags, or every chunk without ack_tags.
    def start_ack_server(port, received, ack_tags = nil)
      server = TCPServer.new(TARGET_HOST, port)
      thread = Thread.new do
        loop do
          Thread.new(server.accept) do |sock|
            unpacker = MessagePack::Unpacker.new
            while (data = sock.readpartial(65536) rescue nil)
              unpacker.feed_each(data) do |tag, _entries, option|
                received << tag
                sock.write({'ack' => option['chunk']}.to_msgpack) if ack_tags.nil? || ack_tags.include?(tag)
              end
            end
            sock.close rescue nil
          end
        end
      rescue IOError, Errno::EBADF
      end
      [server, thread]
    end

    setup do
      @servers = []
    end

    teardown do
      @servers.each do |server, thread|
        server.close rescue nil
        thread.join(1)
      end
    end

    test 'an ack timeout on the secondary does not start a new retry' do
      primary_port = unused_port(protocol: :tcp)
      secondary_port = unused_port(protocol: :tcp)
      primary_received = []
      secondary_received = []
      @servers << start_ack_server(secondary_port, secondary_received, ['good'])
      @d = d = create_driver(%[
        heartbeat_type none
        require_ack_response true
        ack_response_timeout 60s
        # Windows takes about 2 seconds to refuse a connection to a closed port, and one
        # flush tries the only node several times.
        connect_timeout 0.2
        <server>
          host #{TARGET_HOST}
          port #{primary_port}
        </server>
        <buffer tag>
          @type memory
          flush_mode immediate
          flush_thread_interval 0.05
          flush_thread_burst_interval 0.05
          queued_chunks_limit_size 20
          flush_at_shutdown false
          retry_type periodic
          retry_wait 2s
          retry_max_times 3
          retry_timeout 30s
          retry_randomize false
          retry_secondary_threshold 0.2
        </buffer>
        <secondary>
          @type forward
          heartbeat_type none
          require_ack_response true
          ack_response_timeout 3s
          <server>
            host #{TARGET_HOST}
            port #{secondary_port}
          </server>
        </secondary>
      ])
      rollback_count = nil
      d.run(timeout: 30, wait_flush_completion: false, shutdown: false, flush: false, force_flush_retry: true) do
        d.feed('slow', event_time, {"a" => 1})
        d.feed('good', event_time, {"a" => 2})
        waiting(10) { sleep 0.05 until secondary_received.include?('slow') && secondary_received.include?('good') && d.instance.retry.nil? }
        # The retry has ended by the success of good, and slow still waits for its ack.
        @servers << start_ack_server(primary_port, primary_received)
        rollback_count = d.instance.statistics['output']['rollback_count']
        waiting(10) { sleep 0.05 until d.instance.statistics['output']['rollback_count'] > rollback_count }
        assert_nil d.instance.retry

        d.feed('fresh', event_time, {"a" => 3})
        waiting(10) { sleep 0.05 until primary_received.include?('fresh') && primary_received.include?('slow') }
      end

      assert_nil d.instance.retry
      assert_equal ['fresh', 'slow'], primary_received.sort
    end
  end

  sub_test_case 'SendTimeoutError behavior' do

    data(
      'default' => ['', false, false],
      'keepalive without ACKs' => ['keepalive true', true, false],
      'keepalive with ACKs' => ["keepalive true\nrequire_ack_response true", true, true],
      'ACKs without keepalive' => ['require_ack_response true', false, true],
    )
    test 'single server SendTimeoutError preserves failure history and allows retry after recovery' do |args|
      conf, keepalive, require_ack = args
      servers = %[
        <server>
          name only
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      instance = create_custom_driver(servers, conf: conf)
      only = instance.nodes.first
      (instance.recover_sample_size + 2).times { only.heartbeat(false) }
      samples_before = only.failure.sample_size

      recovery_sock = ok_socket
      phase = :timeout
      stub_node_socket(only) { phase == :timeout ? timeout_socket : recovery_sock }

      assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
        if require_ack
          instance.try_write(data_chunk('retry_once'))
        else
          instance.write(data_chunk('retry_once'))
        end
      end

      assert_equal samples_before, only.failure.sample_size
      if require_ack
        assert_empty instance.ack_handler.instance_variable_get(:@ack_waitings)
      end

      if !keepalive && require_ack
        # ConnectionManager#connect disables the node immediately on SendTimeoutError without clearing @failure.
        assert_false only.available?
        # Because @failure was preserved, a single heartbeat recovers the node immediately without waiting recover_wait.
        stub(only).send_heartbeat { only.heartbeat(true) }
        instance.__send__(:on_heartbeat_timer)
        assert_true only.available?
      else
        assert_true only.available?
      end

      phase = :ok
      if keepalive
        cache = instance.instance_variable_get(:@connection_manager).instance_variable_get(:@socket_cache)
        key = [TARGET_HOST, only.port, only.name]
        assert_equal 0, Array(cache.instance_variable_get(:@available_sockets)[key]).size
      end

      if require_ack
        instance.try_write(data_chunk('retry_once'))
      else
        instance.write(data_chunk('retry_once'))
      end
      assert_equal ['retry_once'], forwarded_tags(recovery_sock)
    end

    data(
      'without ACKs' => ['', true],
      'with ACKs' => ['require_ack_response true', false],
    )
    test 'regular server timeout fails over to another regular server in the same flush' do |args|
      conf, expected_a_available = args
      servers = %[
        <server>
          name a
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name b
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      instance = create_custom_driver(servers, conf: conf)
      node_a = instance.nodes.find { |n| n.name == 'a' }
      node_b = instance.nodes.find { |n| n.name == 'b' }
      b_sock = ok_socket
      stub_node_socket(node_a) { timeout_socket }
      stub_node_socket(node_b) { b_sock }

      force_route_order([node_a, node_b])

      if conf.empty?
        instance.write(data_chunk('via_b'))
      else
        instance.try_write(data_chunk('via_b'))
      end

      assert_equal expected_a_available, node_a.available?
      assert_true node_b.available?
      assert_equal ['via_b'], forwarded_tags(b_sock)
    end

    data(
      'default' => ['', true],
      'keepalive without ACKs' => ['keepalive true', true],
      'keepalive with ACKs' => ["keepalive true\nrequire_ack_response true", true],
      'ACKs without keepalive' => ['require_ack_response true', false],
    )
    test 'primary SendTimeoutError does not trigger same-flush standby fallback and only disables on non-keepalive ACK mode' do |args|
      conf, expected_primary_available = args
      servers = %[
        <server>
          name primary
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name standby
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby true
        </server>
      ]
      instance = create_custom_driver(servers, conf: conf)
      primary = instance.nodes.find { |n| n.name == 'primary' }
      standby = instance.nodes.find { |n| n.name == 'standby' }
      standby_sock = ok_socket
      stub_node_socket(primary) { timeout_socket }
      stub_node_socket(standby) { standby_sock }

      assert_raise(Fluent::Plugin::ForwardOutput::SendTimeoutError) do
        if conf.include?('require_ack_response true')
          instance.try_write(data_chunk('standby_check'))
        else
          instance.write(data_chunk('standby_check'))
        end
      end

      assert_equal expected_primary_available, primary.available?
      assert_equal [], forwarded_tags(standby_sock)

      # On the next heartbeat timer, only the disabled non-keepalive ACK case promotes the standby.
      instance.__send__(:on_heartbeat_timer)
      _, next_node = instance.__send__(:service_discovery_select_service) { |n| n }
      assert_equal(expected_primary_available ? primary : standby, next_node)
    end

    test 'SendTimeoutError followed by local ArgumentError propagates without disabling primary or using standby' do
      servers = %[
        <server>
          name primary
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name standby
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
          standby true
        </server>
      ]
      instance = create_custom_driver(servers)
      primary = instance.nodes.find { |n| n.name == 'primary' }
      standby = instance.nodes.find { |n| n.name == 'standby' }
      standby_sock = ok_socket
      attempts = 0
      stub_node_socket(primary) { ok_socket }
      stub(primary).send_data_actual do |_sock, _tag, _chunk|
        attempts += 1
        if attempts == 1
          raise Fluent::Plugin::ForwardOutput::SendTimeoutError, 'stalled'
        end
        raise ArgumentError, 'bad local chunk'
      end
      stub_node_socket(standby) { standby_sock }

      assert_raise(ArgumentError) do
        instance.write(data_chunk('local_err'))
      end

      assert_true primary.available?
      assert_equal [], forwarded_tags(standby_sock)
    end

    test 'in non-keepalive ACK mode, SendTimeoutError on node A disables A before a local ArgumentError on node B' do
      servers = %[
        <server>
          name a
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
        <server>
          name b
          host #{TARGET_HOST}
          port #{unused_port(protocol: :tcp)}
        </server>
      ]
      instance = create_custom_driver(servers, conf: 'require_ack_response true')
      node_a = instance.nodes.find { |n| n.name == 'a' }
      node_b = instance.nodes.find { |n| n.name == 'b' }
      stub_node_socket(node_a) { timeout_socket }
      stub_node_socket(node_b) { ok_socket }
      stub(node_b).send_data_actual { raise ArgumentError, 'bad local chunk' }

      force_route_order([node_a, node_b])

      assert_raise(ArgumentError) do
        instance.try_write(data_chunk('local_err_b'))
      end

      assert_false node_a.available?
      assert_true node_b.available?
      waitings = instance.ack_handler.instance_variable_get(:@ack_waitings)
      # Node A (SendTimeoutError) is never enqueued for ACK; node B (ArgumentError) is enqueued with send_failed: true.
      assert_equal [node_b], waitings.map(&:node)
      assert_true waitings.first.send_failed
    end
  end
end
