require_relative '../helper'
require 'fluent/test/driver/input'
require 'fluent/plugin/in_syslog'

class SyslogInputTest < Test::Unit::TestCase
  def setup
    Fluent::Test.setup
    @port = unused_port(protocol: :udp)
  end

  def teardown
    @port = nil
  end

  def ipv4_config(port = @port)
    %[
      port #{port}
      bind 127.0.0.1
      tag syslog
    ]
  end

  def ipv6_config(port = @port)
    %[
      port #{port}
      bind ::1
      tag syslog
    ]
  end

  def create_driver(conf=ipv4_config)
    Fluent::Test::Driver::Input.new(Fluent::Plugin::SyslogInput).configure(conf)
  end

  data(
    ipv4: ['127.0.0.1', :ipv4, ::Socket::AF_INET],
    ipv6: ['::1', :ipv6, ::Socket::AF_INET6],
  )
  def test_configure(data)
    bind_addr, protocol, family = data
    config = send("#{protocol}_config")
    omit "IPv6 unavailable" if family == ::Socket::AF_INET6 && !ipv6_enabled?

    d = create_driver(config)
    assert_equal @port, d.instance.port
    assert_equal bind_addr, d.instance.bind
  end

  sub_test_case 'source_hostname_key and source_address_key features' do
    test 'resolve_hostname must be true with source_hostname_key' do
      assert_raise(Fluent::ConfigError) {
        create_driver(ipv4_config + <<EOS)
resolve_hostname false
source_hostname_key hostname
EOS
      }
    end

    data('resolve_hostname' => 'resolve_hostname true',
         'source_hostname_key' => 'source_hostname_key source_host')
    def test_configure_resolve_hostname(param)
      d = create_driver([ipv4_config, param].join("\n"))
      assert_true d.instance.resolve_hostname
    end
  end

  data('Use protocol_type' => ['protocol_type tcp', :tcp, :udp],
       'Use transport' => ["<transport tcp>\n </transport>", nil, :tcp],
       'Use transport and protocol' => ["protocol_type udp\n<transport tcp>\n </transport>", :udp, :tcp])
  def test_configure_protocol(param)
    conf, proto_type, transport_proto_type = *param
    port = unused_port(protocol: proto_type ? proto_type : transport_proto_type)
    d = create_driver([ipv4_config(port), conf].join("\n"))

    assert_equal(d.instance.protocol_type, proto_type)
    assert_equal(d.instance.transport_config.protocol, transport_proto_type)
  end

  # For backward compat
  def test_respect_protocol_type_than_transport
    d = create_driver([ipv4_config, "<transport tcp> \n</transport>", "protocol_type udp"].join("\n"))
    tests = create_test_case

    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests)
  end


  data(
    ipv4: ['127.0.0.1', :ipv4, ::Socket::AF_INET],
    ipv6: ['::1', :ipv6, ::Socket::AF_INET6],
  )
  def test_time_format(data)
    bind_addr, protocol, family = data
    config = send("#{protocol}_config")
    omit "IPv6 unavailable" if family == ::Socket::AF_INET6 && !ipv6_enabled?

    d = create_driver(config)

    tests = [
      {'msg' => '<6>Dec 11 00:00:00 localhost logger: foo', 'expected' => event_time('Dec 11 00:00:00', format: '%b %d %H:%M:%S')},
      {'msg' => '<6>Dec  1 00:00:00 localhost logger: foo', 'expected' => event_time('Dec  1 00:00:00', format: '%b  %d %H:%M:%S')},
    ]
    d.run(expect_emits: 2) do
      u = UDPSocket.new(family)
      u.connect(bind_addr, @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    events = d.events
    assert(events.size > 0)
    events.each_index {|i|
      assert_equal_event_time(tests[i]['expected'], events[i][1])
    }
  end

  data(
    'regexp/rfc3164/parser priority' => ['regexp', 'rfc3164', true],
    'string/rfc3164/parser priority' => ['string', 'rfc3164', true],
    'regexp/auto/parser priority' => ['regexp', 'auto', true],
    'string/auto/parser priority' => ['string', 'auto', true],
    'regexp/rfc3164/input priority' => ['regexp', 'rfc3164', false],
    'string/rfc3164/input priority' => ['string', 'rfc3164', false],
    'regexp/auto/input priority' => ['regexp', 'auto', false],
    'string/auto/input priority' => ['string', 'auto', false],
  )
  def test_space_between_rfc3164_priority_and_header(data)
    parser_engine, message_format, with_priority = data
    d = create_driver([
      ipv4_config,
      'severity_key severity',
      'facility_key facility',
      '<parse>',
      "  parser_engine #{parser_engine}",
      "  message_format #{message_format}",
      "  with_priority #{with_priority}",
      '</parse>',
    ].join("\n"))

    message = 'Apr 25 16:43:29 PAA-SW1-1 General[procLOG]: main.c(257) 272264 %% Stopping System API  application'
    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      u.send("<14>#{message}", 0)
      u.send("<14> #{message}", 0)
    end

    assert_equal(2, d.events.size)
    assert_equal(d.events[0][1], d.events[1][1])
    assert_equal(d.events[0][2], d.events[1][2])
    d.events.each do |tag, time, record|
      assert_equal('syslog.user.info', tag)
      assert_equal(event_time('Apr 25 16:43:29', format: '%b %d %H:%M:%S'), time)
      assert_equal('user', record['facility'])
      assert_equal('info', record['severity'])
      assert_equal('PAA-SW1-1', record['host'])
      assert_equal('General', record['ident'])
      assert_equal('main.c(257) 272264 %% Stopping System API  application', record['message'])
    end
  end

  data('regexp' => 'regexp', 'string' => 'string')
  def test_space_after_input_owned_priority_preserves_input_priority_syntax(parser_engine)
    d = create_driver([
      ipv4_config,
      'emit_unmatched_lines true',
      '<parse>',
      "  parser_engine #{parser_engine}",
      '  with_priority false',
      '</parse>',
    ].join("\n"))

    messages = [
      '<0134>Apr 25 16:43:29 host app: message',
      '<0134> Apr 25 16:43:29 host app: message',
      '<ab> Apr 25 16:43:29 host app: message',
    ]
    d.run(expect_emits: 3) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      messages.each { |message| u.send(message, 0) }
    end

    assert_equal(3, d.events.size)
    assert_equal(d.events[0], d.events[1])
    assert_equal('syslog.unmatched', d.events[2][0])
    assert_equal(messages[2], d.events[2][2]['unmatched_line'])
  end

  def test_priority_on_a_later_line_is_unmatched_when_input_parses_priority
    d = create_driver([
      ipv4_config,
      'emit_unmatched_lines true',
      '<parse>',
      '  @type none',
      '</parse>',
    ].join("\n"))

    message = "first line\n<14>second line"
    d.run(expect_emits: 1) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      u.send(message, 0)
    end

    assert_equal(1, d.events.size)
    assert_equal('syslog.unmatched', d.events[0][0])
    assert_equal(message, d.events[0][2]['unmatched_line'])
  end

  data('with_priority' => [],
       'without_priority' => ['<parse>', '  @type syslog', '  with_priority false', '</parse>'])
  def test_priority_out_of_range_is_unmatched(parse_conf)
    d = create_driver(([ipv4_config, 'emit_unmatched_lines true'] + parse_conf).join("\n"))

    messages = [
      '<192>Apr 25 16:43:29 host app: msg',
      '<1234>Apr 25 16:43:29 host app: msg',
      '<191>Apr 25 16:43:29 host app: msg',
    ]
    d.run(expect_emits: 3) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      messages.each { |message| u.send(message, 0) }
    end

    assert_equal(['syslog.unmatched', 'syslog.unmatched', 'syslog.local7.debug'], d.events.map { |tag, _time, _record| tag })
    assert_equal(messages[0, 2], d.events[0, 2].map { |_tag, _time, record| record['unmatched_line'] })
  end

  def test_msg_size
    d = create_driver
    tests = create_test_case

    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests)
  end

  def test_msg_size_udp_for_large_msg
    d = create_driver(ipv4_config + %[
      message_length_limit 5k
    ])
    tests = create_test_case(large_message: true)

    d.run(expect_emits: 3) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests)
  end

  def test_msg_size_with_tcp
    port = unused_port(protocol: :tcp)
    d = create_driver([ipv4_config(port), "<transport tcp> \n</transport>"].join("\n"))
    tests = create_test_case

    d.run(expect_emits: 2) do
      tests.each {|test|
        TCPSocket.open('127.0.0.1', port) do |s|
          s.send(test['msg'], 0)
        end
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests)
  end

  def test_emit_rfc5452
    d = create_driver([ipv4_config, "facility_key pri\n<parse>\n message_format rfc5424\nwith_priority true\n</parse>"].join("\n"))
    msg = '<1>1 2017-02-06T13:14:15.003Z myhostname 02abaf0687f5 10339 02abaf0687f5 - method=POST db=0.00'

    d.run(expect_emits: 1, timeout: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      u.send(msg, 0)
    end

    tag, _, event = d.events[0]
    assert_equal('syslog.kern.alert', tag)
    assert_equal('kern', event['pri'])
  end

  def test_msg_size_with_same_tcp_connection
    port = unused_port(protocol: :tcp)
    d = create_driver([ipv4_config(port), "<transport tcp> \n</transport>"].join("\n"))
    tests = create_test_case

    d.run(expect_emits: 2) do
      TCPSocket.open('127.0.0.1', port) do |s|
        tests.each {|test|
          s.send(test['msg'], 0)
        }
      end
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests)
  end

  def test_msg_size_with_json_format
    d = create_driver([ipv4_config, 'format json'].join("\n"))
    time = Time.parse('2013-09-18 12:00:00 +0900').to_i
    tests = ['Hello!', 'Syslog!'].map { |msg|
      event = {'time' => time, 'message' => msg}
      {'msg' => '<6>' + event.to_json + "\n", 'expected' => msg}
    }

    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests)
  end

  def test_msg_size_with_include_source_host
    d = create_driver([ipv4_config, 'include_source_host true'].join("\n"))
    tests = create_test_case

    host = nil
    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      host = u.peeraddr[2]
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests, {host: host})
  end

  data(
    severity_key: 'severity_key',
    priority_key: 'priority_key',
  )
  def test_msg_size_with_severity_key(param_name)
    d = create_driver([ipv4_config, "#{param_name} severity"].join("\n"))
    tests = create_test_case

    severity = 'info'
    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests, {severity: severity})
  end

  def test_msg_size_with_facility_key
    d = create_driver([ipv4_config, 'facility_key facility'].join("\n"))
    tests = create_test_case

    facility = 'kern'
    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests, {facility: facility})
  end

  def test_msg_size_with_source_address_key
    d = create_driver([ipv4_config, 'source_address_key source_address'].join("\n"))
    tests = create_test_case

    address = nil
    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      address = u.peeraddr[3]
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests, {address: address})
  end

  def test_msg_size_with_source_hostname_key
    d = create_driver([ipv4_config, 'source_hostname_key source_hostname'].join("\n"))
    tests = create_test_case

    hostname = nil
    d.run(expect_emits: 2) do
      u = UDPSocket.new
      u.do_not_reverse_lookup = false
      u.connect('127.0.0.1', @port)
      hostname = u.peeraddr[2]
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert(d.events.size > 0)
    compare_test_result(d.events, tests, {hostname: hostname})
  end

  def create_test_case(large_message: false)
    # actual syslog message has "\n"
    if large_message
      [
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 100 + "\n", 'expected' => 'x' * 100},
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 1024 + "\n", 'expected' => 'x' * 1024},
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 4096 + "\n", 'expected' => 'x' * 4096},
      ]
    else
      [
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 100 + "\n", 'expected' => 'x' * 100},
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 1024 + "\n", 'expected' => 'x' * 1024},
      ]
    end
  end

  def compare_test_result(events, tests, options = {})
    events.each_index { |i|
      assert_equal('syslog.kern.info', events[i][0]) # <6> means kern.info
      assert_equal(tests[i]['expected'], events[i][2]['message'])
      assert_equal(options[:host], events[i][2]['source_host']) if options[:host]
      assert_equal(options[:address], events[i][2]['source_address']) if options[:address]
      assert_equal(options[:hostname], events[i][2]['source_hostname']) if options[:hostname]
      assert_equal(options[:severity], events[i][2]['severity']) if options[:severity]
      assert_equal(options[:facility], events[i][2]['facility']) if options[:facility]
    }
  end

  sub_test_case 'octet counting frame' do
    def test_msg_size_with_tcp
      port = unused_port(protocol: :tcp)
      d = create_driver([ipv4_config(port), "<transport tcp> \n</transport>", 'frame_type octet_count'].join("\n"))
      tests = create_test_case

      d.run(expect_emits: 2) do
        tests.each {|test|
          TCPSocket.open('127.0.0.1', port) do |s|
            s.send(test['msg'], 0)
          end
        }
      end

      assert(d.events.size > 0)
      compare_test_result(d.events, tests)
    end

    def test_msg_size_with_same_tcp_connection
      port = unused_port(protocol: :tcp)
      d = create_driver([ipv4_config(port), "<transport tcp> \n</transport>", 'frame_type octet_count'].join("\n"))
      tests = create_test_case

      d.run(expect_emits: 2) do
        TCPSocket.open('127.0.0.1', port) do |s|
          tests.each {|test|
            s.send(test['msg'], 0)
          }
        end
      end

      assert(d.events.size > 0)
      compare_test_result(d.events, tests)
    end

    def create_test_case(large_message: false)
      msgs = [
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 100, 'expected' => 'x' * 100},
        {'msg' => '<6>Sep 10 00:00:00 localhost logger: ' + 'x' * 1024, 'expected' => 'x' * 1024},
      ]
      msgs.each { |msg|
        m = msg['msg']
        msg['msg'] = "#{m.size} #{m}"
      }
      msgs
    end
  end

  def create_unmatched_lines_test_case
    [
      # valid message
      {'msg' => '<6>Sep 10 00:00:00 localhost logger: xxx', 'expected' => {'host'=>'localhost', 'ident'=>'logger', 'message'=>'xxx'}},
      # missing priority
      {'msg' => 'hello world', 'expected' => {'unmatched_line' => 'hello world'}},
      # timestamp parsing failure
      {'msg' => '<6>ZZZ 99 99:99:99 localhost logger: xxx', 'expected' => {'unmatched_line' => '<6>ZZZ 99 99:99:99 localhost logger: xxx'}},
    ]
  end

  def compare_unmatched_lines_test_result(events, tests, options = {})
    events.each_index { |i|
      expected = tests[i]['expected'].dup
      expected['source_address'] = options[:address] if options[:address]
      expected['source_hostname'] = options[:hostname] if options[:hostname]
      assert_equal expected, events[i][2]
      assert_equal('syslog.unmatched', events[i][0], 'tag does not match syslog.unmatched') unless i==0
    }
  end

  def test_emit_unmatched_lines
    d = create_driver([ipv4_config, 'emit_unmatched_lines true'].join("\n"))
    tests = create_unmatched_lines_test_case

    d.run(expect_emits: 3) do
      u = UDPSocket.new
      u.do_not_reverse_lookup = false
      u.connect('127.0.0.1', @port)
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert_equal tests.size, d.events.size
    compare_unmatched_lines_test_result(d.events, tests)
  end

  def test_emit_unmatched_lines_with_hostname
    d = create_driver([ipv4_config, 'emit_unmatched_lines true', 'source_hostname_key source_hostname'].join("\n"))
    tests = create_unmatched_lines_test_case

    hostname = nil
    d.run(expect_emits: 3) do
      u = UDPSocket.new
      u.do_not_reverse_lookup = false
      u.connect('127.0.0.1', @port)
      hostname = u.peeraddr[2]
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert_equal tests.size, d.events.size
    compare_unmatched_lines_test_result(d.events, tests, {hostname: hostname})
  end

  def test_emit_unmatched_lines_with_address
    d = create_driver([ipv4_config, 'emit_unmatched_lines true', 'source_address_key source_address'].join("\n"))
    tests = create_unmatched_lines_test_case

    address = nil
    d.run(expect_emits: 3) do
      u = UDPSocket.new
      u.do_not_reverse_lookup = false
      u.connect('127.0.0.1', @port)
      address = u.peeraddr[3]
      tests.each {|test|
        u.send(test['msg'], 0)
      }
    end

    assert_equal tests.size, d.events.size
    compare_unmatched_lines_test_result(d.events, tests, {address: address})
  end

  data(
    'invalid syslog message' => [
      '<ab>Sep 10 00:00:00 localhost logger: hello',
      'invalid syslog message',
      'unmatched_reason',
      ['<parse>', '  @type syslog', '  with_priority false', '</parse>'],
    ],
    'failed to parse message' => ['hello world', 'failed to parse message', 'unmatched_reason', []],
    'invalid syslog priority' => [
      '<192>Sep 10 00:00:00 localhost logger: hello',
      'invalid syslog priority',
      'unmatched_reason',
      [],
    ],
    'invalid input' => [
      '<6>ZZZ v',
      'invalid input',
      'unmatched_reason',
      [
        '<parse>',
        '  @type regexp',
        '  expression /^(?<time>[^ ]*) (?<k>.*)$/',
        '  time_key time',
        '  time_format %Y-%m-%d',
        '  with_priority false',
        '</parse>',
      ],
    ],
    'configured key name' => ['hello world', 'failed to parse message', 'reason', []],
  )
  def test_emit_unmatched_lines_with_reason_key(data)
    message, reason, key, parse_conf = data
    d = create_driver(([ipv4_config, 'emit_unmatched_lines true', "unmatched_reason_key #{key}"] + parse_conf).join("\n"))

    d.run(expect_emits: 1) do
      u = UDPSocket.new
      u.connect('127.0.0.1', @port)
      u.send(message, 0)
    end

    assert_equal(1, d.events.size)
    assert_equal('syslog.unmatched', d.events[0][0])
    assert_equal({'unmatched_line' => message, key => reason}, d.events[0][2])
  end

  sub_test_case 'logging received data' do
    regexp_parse = [
      '<parse>',
      '  @type regexp',
      '  expression /^(?<time>[^ ]*) (?<k>.*)$/',
      '  time_key time',
      '  time_format %Y-%m-%d',
      '  with_priority false',
      '</parse>',
    ]
    syslog_ok = '<6>Sep 10 00:00:00 localhost logger: ok'
    regexp_ok = '<6>2026-12-07 v'

    # The second message is parsed, so the event it emits tells us that the
    # first one has already been handled and its log event is there.
    def log_event_records(bad_message, good_message, parse_config)
      d = create_driver(([ipv4_config] + parse_config).join("\n"))
      yield d.instance if block_given?
      records = []
      stub(Fluent::Engine).push_log_event { |tag, _time, record| records << record if tag.start_with?('fluent.') }
      d.run(expect_emits: 1, timeout: 10) do
        # Plugin::Base#start copies the global setting, so turn it on after start.
        d.instance.log.log_event_enabled = true
        u = UDPSocket.new
        u.connect('127.0.0.1', @port)
        u.send(bad_message, 0)
        u.send(good_message, 0)
      end
      assert_equal(1, d.events.size, 'the parsed message was not emitted')
      records
    end

    data('failed to parse message' => ["a\xFFb", syslog_ok, []],
         'invalid syslog priority' => ["<999>Sep 10 00:00:00 host app: a\xFFb", syslog_ok, []],
         'invalid input' => ["<6>a\xFFb x", regexp_ok, regexp_parse])
    test 'log data that is not valid UTF-8 as valid JSON' do |(message, good_message, parse_config)|
      records = log_event_records(message.b, good_message, parse_config)

      assert_equal(1, records.size)
      assert_equal(message.b.dump, records.first['data'])
      assert_nothing_raised { JSON.generate(records.first) }
    end

    data('failed to parse message' => ["café", syslog_ok, []],
         'invalid syslog priority' => ["<999>Sep 10 00:00:00 host app: café", syslog_ok, []],
         'invalid input' => ["<6>café x", regexp_ok, regexp_parse])
    test 'log valid UTF-8 data that is not ASCII as UTF-8' do |(message, good_message, parse_config)|
      records = log_event_records(message.b, good_message, parse_config)

      assert_equal(1, records.size)
      assert_equal([message, Encoding::UTF_8], [records.first['data'], records.first['data'].encoding])
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'log ASCII data as before' do
      records = log_event_records("\x01".b, syslog_ok, [])

      assert_equal(1, records.size)
      assert_equal("\x01".b, records.first['data'])
      assert_include(records.first['message'], 'data="\\x01"')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'log a parser error that is not valid UTF-8 as valid JSON' do
      records = log_event_records("<6>a\xFFb x".b, regexp_ok, regexp_parse)

      assert_equal(1, records.size)
      assert_include(records.first['error'], 'Fluent::Plugin::Parser::ParserError')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'log a parser error with valid UTF-8 data as UTF-8' do
      records = log_event_records("<6>café x".b, regexp_ok, regexp_parse)

      assert_equal(1, records.size)
      assert_include(records.first['error'], 'café')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    # json 2.x accepts binary data that is valid UTF-8 and json 3.x refuses it,
    # so that message is logged as the record or as the received message.
    data('ASCII' => ['cafe', '"message":"cafe"', true],
         'invalid UTF-8' => ["a\xFFb", 'logger: a\xFFb', true],
         'valid UTF-8' => ["café", 'café', true],
         'invalid UTF-8 without emit_unmatched_lines' => ["a\xFFb", 'logger: a\xFFb', false],
         'valid UTF-8 without emit_unmatched_lines' => ["café", 'café', false])
    test 'log the emit error and keep reading when a message fails to be emitted' do |(message, logged_message, emit_unmatched_lines)|
      port = unused_port(protocol: :tcp)
      d = create_driver([ipv4_config(port), "<transport tcp>\n</transport>", "emit_unmatched_lines #{emit_unmatched_lines}"].join("\n"))
      router = d.instance.router
      original_emit = router.method(:emit)
      router.define_singleton_method(:emit) do |tag, time, record|
        raise Fluent::Plugin::Buffer::BufferOverflowError, "refused: #{record['message']}" unless record['message'] == 'ok'
        original_emit.call(tag, time, record)
      end
      records = []
      stub(Fluent::Engine).push_log_event { |tag, _time, record| records << record if tag == 'fluent.error' }
      d.run(expect_emits: 1, timeout: 10) do
        # Plugin::Base#start copies the global setting, so turn it on after start.
        d.instance.log.log_event_enabled = true
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("<6>Sep 10 00:00:00 localhost logger: #{message}\n#{syslog_ok}\n")
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal(['ok'], d.events.map { |_tag, _time, record| record['message'] })
      assert_equal(1, records.size)
      assert_include(records.first['message'], 'syslog failed to emit error_class=Fluent::Plugin::Buffer::BufferOverflowError')
      assert_include(records.first['record'], logged_message)
      assert_nothing_raised { JSON.generate(records.first) }
    end

    # inspect raises for an out-of-range time, so the received message is logged instead.
    test 'log the received message when a record cannot be inspected' do
      port = unused_port(protocol: :tcp)
      d = create_driver(([
        ipv4_config(port),
        "<transport tcp>\n</transport>",
        "emit_unmatched_lines true",
        '<parse>',
        '  @type regexp',
        '  expression /^(?<stamp>\\d+) (?<message>.*)$/',
        '  types stamp:time:unixtime',
        '</parse>',
      ]).join("\n"))
      router = d.instance.router
      original_emit = router.method(:emit)
      router.define_singleton_method(:emit) do |tag, time, record|
        raise Fluent::Plugin::Buffer::BufferOverflowError, "refused: #{record['message']}" if record.key?('message') && record['message'] != 'ok'
        original_emit.call(tag, time, record)
      end
      records = []
      stub(Fluent::Engine).push_log_event { |tag, _time, record| records << record if tag == 'fluent.error' }
      d.run(expect_emits: 1, timeout: 10) do
        # Plugin::Base#start copies the global setting, so turn it on after start.
        d.instance.log.log_event_enabled = true
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("<134>9999999999999999999 café\n<14>1 ok\n")
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal(['ok'], d.events.map { |_tag, _time, record| record['message'] })
      assert_equal(1, records.size)
      assert_include(records.first['message'], 'syslog failed to emit error_class=Fluent::Plugin::Buffer::BufferOverflowError')
      assert_include(records.first['record'], 'café')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'log the emit error and keep reading when an output raises UnrecoverableError with another exception' do
      port = unused_port(protocol: :tcp)
      d = create_driver([ipv4_config(port), "<transport tcp>\n</transport>", "emit_unmatched_lines true"].join("\n"))
      router = d.instance.router
      original_emit = router.method(:emit)
      router.define_singleton_method(:emit) do |tag, time, record|
        raise Fluent::UnrecoverableError, RuntimeError.new('refused') unless record['message'] == 'ok'
        original_emit.call(tag, time, record)
      end
      d.run(expect_emits: 1, timeout: 10) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("<6>Sep 10 00:00:00 localhost logger: cafe\n#{syslog_ok}\n")
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal(['ok'], d.events.map { |_tag, _time, record| record['message'] })
      assert_equal(1, d.logs.count { |line| line.include?('syslog failed to emit error_class=Fluent::UnrecoverableError') })
    end

    data('to_s is not a String' => Class.new(StandardError) { def to_s = 42 },
         'message is not implemented' => Class.new(StandardError) { def message = raise(NotImplementedError) },
         'message raises LoadError' => Class.new(StandardError) { def message = raise(LoadError) },
         'message raises SecurityError' => Class.new(StandardError) { def message = raise(SecurityError) },
         'message calls itself' => Class.new(StandardError) { def message = message() },
         'copy raises LoadError' => Class.new(StandardError) { def to_s = 'café'; def initialize_copy(*) = raise(LoadError) })
    test 'log the emit error and keep reading when an output raises an exception without a usable message' do |error_class|
      port = unused_port(protocol: :tcp)
      d = create_driver([ipv4_config(port), "<transport tcp>\n</transport>", "emit_unmatched_lines true"].join("\n"))
      router = d.instance.router
      original_emit = router.method(:emit)
      router.define_singleton_method(:emit) do |tag, time, record|
        raise error_class unless record['message'] == 'ok'
        original_emit.call(tag, time, record)
      end
      d.run(expect_emits: 1, timeout: 10) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("<6>Sep 10 00:00:00 localhost logger: cafe\n#{syslog_ok}\n")
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal(['ok'], d.events.map { |_tag, _time, record| record['message'] })
      assert_equal(1, d.logs.count { |line| line.include?('syslog failed to emit') })
    end

    utf16 = '漢字'.encode(Encoding::UTF_16LE)
    no_utf8_form = "a\x81".dup.force_encoding(Encoding::Windows_1252)
    message_only = RuntimeError.new('failed').tap { |e| def e.message = 'café'.b }
    data('parser error with text only in message' => [:parse, message_only, 'café'],
         'parser error in UTF-16' => [:parse, utf16, '漢字'],
         'emit error in UTF-16' => [:emit, utf16, '漢字'],
         'parser error that has no UTF-8 form' => [:parse, no_utf8_form, '"a\x81"'],
         'emit error that has no UTF-8 form' => [:emit, no_utf8_form, '"a\x81"'])
    test 'log an error message in another encoding as UTF-8' do |(name, error_message, logged_message)|
      records = log_event_records('<6>Sep 10 00:00:00 localhost logger: bad', syslog_ok, []) do |plugin|
        target = name == :emit ? plugin.router : plugin.instance_variable_get(:@parser)
        original = target.method(name)
        target.define_singleton_method(name) do |*args, &block|
          raise error_message if args.last.to_s.include?('bad')
          original.call(*args, &block)
        end
      end

      assert_equal(["#<RuntimeError: #{logged_message}>"], records.map { |record| record['error'] })
    end

    # The regexp parser in regexp_parse has no priority support, so
    # message_handler runs the PRI regexp itself.
    test 'escape an invalid syslog message' do
      d = create_driver(([ipv4_config, '@log_level warn'] + regexp_parse).join("\n"))
      d.run(expect_emits: 1, timeout: 10) do
        u = UDPSocket.new
        u.connect('127.0.0.1', @port)
        u.send("a\x01b".b, 0)
        u.send(regexp_ok, 0)
      end

      assert_equal(1, d.logs.count { |log| log.include?('invalid syslog message: "a\x01b"') })
    end

    test 'do not escape an invalid syslog message when the warn level is disabled' do
      d = create_driver(([ipv4_config, '@log_level error'] + regexp_parse).join("\n"))
      data = "a\x01b".b
      dumped = false
      stub.proxy(data).dump { |escaped| dumped = true; escaped }
      d.instance.send(:message_handler, data, nil)

      assert_false(dumped)
      assert_empty(d.logs)
    end
  end

  def test_send_keepalive_packet_is_disabled_by_default
    port = unused_port(protocol: :tcp)
    d = create_driver(ipv4_config(port) + %[
      <transport tcp>
      </transport>
      protocol tcp
    ])
    assert_false d.instance.send_keepalive_packet
  end

  def test_send_keepalive_packet_can_be_enabled
    addr = "127.0.0.1"
    port = unused_port(protocol: :tcp)
    d = create_driver(ipv4_config(port) + %[
      <transport tcp>
      </transport>
      send_keepalive_packet true
    ])
    assert_true d.instance.send_keepalive_packet
    mock.proxy(d.instance).server_create_connection(
      :in_syslog_tcp_server, port,
      bind: addr,
      resolve_name: nil,
      send_keepalive_packet: true)
    d.run do
      TCPSocket.open(addr, port)
    end
  end

  def test_send_keepalive_packet_can_not_be_enabled_for_udp
    assert_raise(Fluent::ConfigError) do
      create_driver(ipv4_config + %[
        send_keepalive_packet true
      ])
    end
  end

  sub_test_case 'empty delimiter' do
    test 'is rejected for tcp with traditional frame' do
      assert_raise(Fluent::ConfigError.new("'delimiter' parameter must not be empty")) do
        create_driver(ipv4_config + %[
          delimiter ""
          <transport tcp>
          </transport>
        ])
      end
    end

    data('udp' => '',
         'octet_count' => "<transport tcp>\n</transport>\nframe_type octet_count")
    test 'is accepted when the delimiter is not used' do |conf|
      d = create_driver(ipv4_config + %[delimiter ""\n] + conf)
      assert_equal "", d.instance.delimiter
    end
  end

  def test_non_ascii_delimiter_with_tcp
    port = unused_port(protocol: :tcp)
    d = create_driver(ipv4_config(port) + %[
      delimiter "§"
      <transport tcp>
      </transport>
    ])

    d.run(expect_emits: 2, timeout: 10) do
      TCPSocket.open('127.0.0.1', port) do |s|
        s.write("<6>Sep 10 00:00:00 localhost logger: hello§<6>Sep 10 00:00:00 localhost logger: world§")
      end
    end

    assert_equal(["hello", "world"], d.events.collect { |event| event[2]["message"] })
  end

  sub_test_case 'message_length_limit for tcp' do
    LIMIT = 1024
    NORMAL_MESSAGE = '<6>Sep 10 00:00:00 localhost logger: hello'

    def create_tcp_driver(port, frame_type: :traditional)
      create_driver([
        ipv4_config(port),
        "<transport tcp>\n</transport>",
        "frame_type #{frame_type}",
        "message_length_limit #{LIMIT}",
      ].join("\n"))
    end

    def max_buffer_size(d)
      conns = d.instance.instance_variable_get(:@_server_connections)
      conns.filter_map { |conn|
        conn.instance_variable_get(:@callback_connection)&.buffer&.bytesize
      }.max || 0
    end

    # The plugin closes the connection by sending RST (SO_LINGER 0), so both EOF and
    # ECONNRESET mean that the connection was closed by the plugin.
    def wait_until_closed(sock, timeout: 10)
      waiting(timeout) do
        loop do
          begin
            return true if sock.read_nonblock(1024).nil?
          rescue EOFError, Errno::ECONNRESET
            return true
          rescue IO::WaitReadable
            IO.select([sock], nil, nil, 0.1)
          end
        end
      end
    rescue Timeout::Error
      false
    end

    def test_default_message_length_limit
      assert_equal 8192, create_driver(ipv4_config).instance.message_length_limit
    end

    test 'traditional: the buffer does not grow unboundedly without delimiter' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port)
      observed_max = 0

      d.run(expect_emits: 1, timeout: 30) do
        TCPSocket.open('127.0.0.1', port) do |s|
          # Send 200KB without any delimiter.
          100.times do
            s.write('x' * 2048)
            s.flush
            sleep 0.01
            size = max_buffer_size(d)
            observed_max = size if size > observed_max
          end

          # The tail of the oversized data is discarded up to the next delimiter,
          # and the subsequent message must be still handled.
          s.write("\n#{NORMAL_MESSAGE}\n")
          s.flush
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert do
        observed_max <= 32 * 1024 # much smaller than the 200KB we sent
      end
      assert_equal 1, d.events.size
      assert_equal 'hello', d.events[0][2]['message']
    end

    test 'traditional: a message larger than the limit is dropped and the next one is emitted' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port)

      d.run(expect_emits: 1, timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("<6>Sep 10 00:00:00 localhost logger: #{'x' * (LIMIT * 2)}\n")
          s.write("#{NORMAL_MESSAGE}\n")
          s.flush
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal 1, d.events.size
      assert_equal 'hello', d.events[0][2]['message']
    end

    test 'traditional: the clear is logged only once for one long message' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port)

      cleared = "[info]: The buffer size exceeds 'message_length_limit', cleared:"

      d.run(expect_emits: 1, timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write('x' * (LIMIT + 1))
          s.flush
          waiting(10) { sleep 0.1 until d.logs.any? { |log| log.include?(cleared) } }
          2.times do
            s.write('x' * (LIMIT + 1))
            s.flush
            sleep 1 # To make the server read data and clear the buffer each time.
          end
          s.write("\n#{NORMAL_MESSAGE}\n")
          s.flush
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal(
        {
          logs: 1,
          messages: ['hello'],
        },
        {
          logs: d.logs.count { |log| log.include?(cleared) },
          messages: d.events.collect { |event| event[2]['message'] },
        }
      )
    end

    test 'traditional: a multi-byte delimiter split between reads is not cut by the clear' do
      port = unused_port(protocol: :tcp)
      d = create_driver([
        ipv4_config(port),
        "<transport tcp>\n</transport>",
        'delimiter "\\r\\n"',
        "message_length_limit #{LIMIT}",
      ].join("\n"))

      cleared = "[info]: The buffer size exceeds 'message_length_limit', cleared:"

      d.run(expect_emits: 1, timeout: 30) do
        TCPSocket.open('127.0.0.1', port) do |s|
          3.times do |i|
            s.write((i.zero? ? "" : "\n") + 'x' * (LIMIT + 1) + "\r")
            s.flush
            waiting(10) { sleep 0.1 until d.logs.count { |log| log.include?(cleared) } >= i + 1 }
          end
          s.write("\n#{NORMAL_MESSAGE}\r\n")
          s.flush
          waiting(10) { sleep 0.1 until d.events.size >= 1 }
        end
      end

      assert_equal(
        {
          logs: 3,
          messages: ['hello'],
        },
        {
          logs: d.logs.count { |log| log.include?(cleared) },
          messages: d.events.collect { |event| event[2]['message'] },
        }
      )
    end

    test 'traditional: accept a message at the limit when the delimiter is split' do
      port = unused_port(protocol: :tcp)
      at_limit = '<6>Sep 10 00:00:00 localhost logger: at-limit'
      d = create_driver([
        ipv4_config(port),
        "<transport tcp>\n</transport>",
        'delimiter "\\r\\n"',
        "message_length_limit #{at_limit.bytesize}",
      ].join("\n"))

      d.run(expect_emits: 1, timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |sock|
          sock.write(at_limit + "\r")
          # Wait for the prefix to reach the receive callback before sending LF.
          waiting(10) do
            connections = d.instance.instance_variable_get(:@_server_connections)
            until connections.first&.instance_variable_get(:@callback_connection)&.buffer&.end_with?("\r")
              sleep 0.01
            end
          end
          sock.write("\n#{NORMAL_MESSAGE}\r\n")
          waiting(10) { sleep 0.01 until d.events.any? { |event| event[2]["message"] == "hello" } }
        end
      end

      assert_equal(["at-limit", "hello"], d.events.map { |event| event[2]["message"] })
    end

    test 'traditional: a message split into multiple chunks is reassembled' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port)

      d.run(expect_emits: 1, timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          NORMAL_MESSAGE.each_char do |c|
            s.write(c)
            s.flush
          end
          s.write("\n")
          s.flush
        end
      end

      assert_equal 1, d.events.size
      assert_equal 'hello', d.events[0][2]['message']
    end

    test 'octet_count: a declared length larger than the limit closes the connection' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port, frame_type: :octet_count)
      closed = false

      d.run(timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("#{LIMIT + 1} #{NORMAL_MESSAGE}")
          s.flush
          closed = wait_until_closed(s)
        end
      end
      assert_true closed
      assert_equal 0, d.events.size
    end

    test 'octet_count: data without delimiter beyond the limit closes the connection' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port, frame_type: :octet_count)
      closed = false

      d.run(timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write('x' * (LIMIT * 2)) # no space delimiter at all
          s.flush
          closed = wait_until_closed(s)
        end
      end
      assert_true closed
      assert_equal 0, d.events.size
    end

    test 'octet_count: a message split into multiple chunks is reassembled' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port, frame_type: :octet_count)

      d.run(expect_emits: 1, timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write("#{NORMAL_MESSAGE.size} ")
          s.flush
          sleep 0.1
          s.write(NORMAL_MESSAGE[0...10])
          s.flush
          sleep 0.1
          s.write(NORMAL_MESSAGE[10..-1])
          s.flush
        end
      end

      assert_equal 1, d.events.size
      assert_equal 'hello', d.events[0][2]['message']
    end

    test 'octet_count: a near-limit message is not treated as an attack' do
      port = unused_port(protocol: :tcp)
      d = create_tcp_driver(port, frame_type: :octet_count)
      message = "<6>Sep 10 00:00:00 localhost logger: #{'x' * (LIMIT - 37)}"
      assert_equal LIMIT, message.size

      d.run(expect_emits: 1, timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          # The length header + this partial frame (1025 bytes) exceeds the limit,
          # but it must not be treated as an attack because the frame is legitimate.
          s.write("#{message.size} #{message[0...1020]}")
          s.flush
          sleep 0.1
          s.write(message[1020..-1])
          s.flush
        end
      end

      assert_equal 1, d.events.size
      assert_equal 'x' * (LIMIT - 37), d.events[0][2]['message']
    end

    dropped = "The received data is larger than 'message_length_limit'"
    exceeded = "The buffer size exceeds 'message_length_limit'"
    data(
      'traditional: dropped' => [:traditional, "\xff" * (LIMIT + 1) + "\n", dropped],
      'traditional: cleared' => [:traditional, "\xff" * (LIMIT + 1), exceeded],
      'octet_count: closing connection' => [:octet_count, "\xff" * (LIMIT + 1), exceeded],
    )
    test 'log the head as an escaped string at debug level' do |data|
      frame_type, payload, message = data
      port = unused_port(protocol: :tcp)
      d = create_driver([
        ipv4_config(port),
        "@log_level debug",
        "<transport tcp>\n</transport>",
        "frame_type #{frame_type}",
        "message_length_limit #{LIMIT}",
      ].join("\n"))

      d.run(timeout: 20) do
        TCPSocket.open('127.0.0.1', port) do |s|
          s.write(payload.b)
          s.flush
          waiting(10) { sleep 0.1 until d.logs.any? { |log| log.include?("[info]: #{message}") } }
        end
      end

      head = ("\xff" * 32).b.dump
      assert_equal(1, d.logs.count { |log| log.include?("[debug]: #{message}: head=#{head.dump}") })
    end
  end
end
