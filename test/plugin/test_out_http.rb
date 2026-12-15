require_relative "../helper"
require 'fluent/test/driver/output'
require 'fluent/plugin/out_http'

require 'webrick'
require 'webrick/https'
require 'net/http'
require 'uri'
require 'json'
require 'aws-sdk-core'

# WEBrick's ProcHandler doesn't handle PUT by default
module WEBrick::HTTPServlet
  class ProcHandler < AbstractServlet
    alias do_PUT do_GET
  end
end

class HTTPOutputTest < Test::Unit::TestCase
  include Fluent::Test::Helpers

  TMP_DIR = File.join(__dir__, "../tmp/out_http#{ENV['TEST_ENV_NUMBER']}")
  DEFAULT_LOGGER = ::WEBrick::Log.new(::STDOUT, ::WEBrick::BasicLog::FATAL)

  class << self
    # Share one server in each test case to reduce server start/shutdown time.
    # Don't use a class variable for it, because sub test cases share it
    # and lose the server of the parent test case.
    attr_accessor :http_server_thread, :server_port

    def startup
      @@result = nil
      @@auth_handler = nil
      @http_server_thread = nil
      @server_port = unused_port(protocol: :tcp)
    end

    def shutdown
      @http_server_thread.kill
      @http_server_thread.join
    rescue
    end
  end

  def server_port
    self.class.server_port
  end

  def base_endpoint
    "http://127.0.0.1:#{server_port}"
  end

  def server_config
    config = {BindAddress: '127.0.0.1', Port: server_port}
    # Suppress webrick logs
    config[:Logger] = DEFAULT_LOGGER
    config[:AccessLog] = []
    config
  end

  def http_client(**opts, &block)
    opts = opts.merge(open_timeout: 1, read_timeout: 1)
    if block_given?
      Net::HTTP.start('127.0.0.1', server_port, **opts, &block)
    else
      Net::HTTP.start('127.0.0.1', server_port, **opts)
    end
  end

  def run_http_server
    server = ::WEBrick::HTTPServer.new(server_config)
    server.mount_proc('/test') { |req, res|
      if @@auth_handler
        @@auth_handler.call(req, res)
      end

      @@result.method = req.request_method
      @@result.content_type = req.content_type
      req.each do |key, value|
        @@result.headers[key] = value
      end

      body = ""
      data = []

      case req['content-encoding']
      when 'gzip'
        body = Zlib::GzipReader.new(StringIO.new(req.body)).read
      else
        body = req.body
      end

      case req.content_type
      when 'application/x-ndjson'
        body.each_line { |l|
          data << JSON.parse(l)
        }
      when 'application/json'
        data = JSON.parse(body)
      when 'text/plain'
        # Use single_value in this test
        body.each_line { |line|
          data << line.chomp
        }
      else
        data << body
      end
      @@result.data = data

      res.status = 200
      res.body = "success"
    }
    server.mount_proc('/503') { |_, res|
      res.status = 503
      res.body = 'Service Unavailable'
    }
    server.mount_proc('/404') { |_, res|
      res.status = 404
      res.body = 'Not Found'
    }
    # For start check
    server.mount_proc('/') { |_, res|
      res.status = 200
      res.body = 'Hello Fluentd!'
    }
    server.start
  ensure
    server.shutdown rescue nil
  end

  Result = Struct.new("Result", :method, :content_type, :headers, :data)

  setup do
    Fluent::Test.setup
    FileUtils.rm_rf(TMP_DIR)

    @@result = Result.new(nil, nil, {}, nil)
    self.class.http_server_thread ||= Thread.new do
      run_http_server
    end

    now = Time.now
    started = false
    until started
      raise "Server not started" if (Time.now - now > 10.0)
      begin
        http_client { |c| c.request_get('/') }
        started = true
      rescue
        sleep 0.5
      end
    end
  end

  teardown do
    @@result = nil
    @@auth_handler = nil
  end

  def create_driver(conf)
    Fluent::Test::Driver::Output.new(Fluent::Plugin::HTTPOutput).configure(conf)
  end

  def config
    %[
      endpoint #{base_endpoint}/test
    ]
  end

  def test_events
    [
      {"message" => "hello", "num" => 10, "bool" => true},
      {"message" => "hello", "num" => 11, "bool" => false}
    ]
  end

  def test_configure
    d = create_driver(config)
    assert_equal "http://127.0.0.1:#{server_port}/test", d.instance.endpoint
    assert_equal :post, d.instance.http_method
    assert_equal 'application/x-ndjson', d.instance.content_type
    assert_equal [503], d.instance.retryable_response_codes
    assert_true d.instance.error_response_as_unrecoverable
    assert_nil d.instance.proxy
    assert_nil d.instance.headers
  end

  def test_configure_with_warn
    d = create_driver(config)
    assert_match(/Status code 503 is going to be removed/, d.instance.log.out.logs.join)
  end

  def test_configure_without_warn
    d = create_driver(<<~CONFIG)
      endpoint #{base_endpoint}/test
      retryable_response_codes [503]
    CONFIG
    assert_not_match(/Status code 503 is going to be removed/, d.instance.log.out.logs.join)
  end

  data('user and password' => ['http://alice:secret@127.0.0.1/test', '', true],
       'user only' => ['http://alice@127.0.0.1/test', '', true],
       'user info and <auth>' => ['http://alice:secret@127.0.0.1/test', "<auth>\n  username user\n  password pass\n</auth>", true],
       'no user info' => ['http://127.0.0.1/test', '', false],
       'placeholder before @' => ['http://${key}@127.0.0.1/test', '', false],
       'placeholder in password' => ['http://alice:${chunk_id}@127.0.0.1/test', '', false],
       'placeholder in host' => ['http://alice:secret@${tag}/test', '', true])
  def test_configure_userinfo_warn(data)
    endpoint, auth_conf, warned = data
    d = create_driver("endpoint #{endpoint}\n#{auth_conf}")
    logs = d.instance.log.out.logs.join
    message = 'user info in endpoint is not used. Remove it from endpoint and use <auth> for authentication'
    assert_equal([warned, warned, false, false],
                 [logs.include?(message),
                  logs.include?("[warn]: #{message}"),
                  logs.include?('alice'),
                  logs.include?('secret')])
  end

  # Check if an exception is raised on not JSON format use
  data('not_json' => 'msgpack')
  def test_configure_with_json_array_err(format_type)
    assert_raise(Fluent::ConfigError) do
      create_driver(config + %[
        json_array true
        <format>
          @type #{format_type}
        </format>
      ])
    end
  end

  data('json' => ['json', 'application/x-ndjson'],
       'ltsv' => ['ltsv', 'text/tab-separated-values'],
       'msgpack' => ['msgpack', 'application/x-msgpack'],
       'single_value' => ['single_value', 'text/plain'])
  def test_configure_content_type(types)
    format_type, content_type = types
    d = create_driver(config + %[
      <format>
        @type #{format_type}
      </format>
    ])
    assert_equal content_type, d.instance.content_type
  end

  # Check that json_array setting sets content_type = application/json
  data('json' => 'application/json')
  def test_configure_content_type_json_array(content_type)
    d = create_driver(config + "json_array true")

    assert_equal content_type, d.instance.content_type
  end

  def test_configure_allowed_hosts
    d = create_driver(config + 'allowed_hosts ["example.com"]')

    assert_equal ["example.com"], d.instance.allowed_hosts
  end

  data('PUT' => 'put', 'POST' => 'post')
  def test_write_with_method(method)
    d = create_driver(config + "http_method #{method}")
    d.run(default_tag: 'test.http') do
      test_events.each { |event|
        d.feed(event)
      }
    end

    result = @@result
    assert_equal method.upcase, result.method
    assert_equal 'application/x-ndjson', result.content_type
    assert_equal test_events, result.data
    assert_not_empty result.headers
  end

  # Check that JSON at HTTP request body is valid
  def test_write_with_json_array_setting
    d = create_driver(config + "json_array true")
    d.run(default_tag: 'test.http') do
      test_events.each { |event|
        d.feed(event)
      }
    end

    result = @@result
    assert_equal 'application/json', result.content_type
    assert_equal test_events, result.data
    assert_not_empty result.headers
  end

  def test_write_with_single_value_format
    d = create_driver(config + %[
      <format>
        @type single_value
      </format>
    ])
    d.run(default_tag: 'test.http') do
      test_events.each { |event|
        d.feed(event)
      }
    end

    result = @@result
    assert_equal 'text/plain', result.content_type
    assert_equal (test_events.map { |e| e['message'] }), result.data
    assert_not_empty result.headers
  end

  def test_write_with_headers
    d = create_driver(config + 'headers {"test_header":"fluentd!"}')
    d.run(default_tag: 'test.http') do
      test_events.each { |event|
        d.feed(event)
      }
    end

    result = @@result
    assert_true result.headers.has_key?('test_header')
    assert_equal "fluentd!", result.headers['test_header']
  end

  def test_write_with_headers_from_placeholders
    d = create_driver(config + %[
      headers_from_placeholders {"x-test":"${$.foo.bar}-test","x-tag":"${tag}"}
      <buffer tag,$.foo.bar>
      </buffer>
    ])
    d.run(default_tag: 'test.http') do
      test_events.each { |event|
        ev = event.dup
        ev['foo'] = {'bar' => 'abcd'}
        d.feed(ev)
      }
    end

    result = @@result
    assert_equal "abcd-test", result.headers['x-test']
    assert_equal "test.http", result.headers['x-tag']
  end

  def test_write_with_retryable_response
    old_report_on_exception = Thread.report_on_exception
    Thread.report_on_exception = false # thread finished as invalid state since RetryableResponse raises.

    d = create_driver("endpoint #{base_endpoint}/503")
    assert_raise(Fluent::Plugin::HTTPOutput::RetryableResponse) do
      d.run(default_tag: 'test.http', shutdown: false) do
        test_events.each { |event|
          d.feed(event)
        }
      end
    end

    d.instance_shutdown(log: $log)
  ensure
    Thread.report_on_exception = old_report_on_exception
  end

  def test_write_with_disabled_unrecoverable
    d = create_driver(%[
      endpoint #{base_endpoint}/404
      error_response_as_unrecoverable false
    ])
    d.run(default_tag: 'test.http', shutdown: false) do
      test_events.each { |event|
        d.feed(event)
      }
    end
    assert_match(/got error response from.*404 Not Found Not Found/, d.instance.log.out.logs.join)
    d.instance_shutdown
  end

  sub_test_case 'password in URI' do
    def test_error_response_log_masks_password
      d = create_driver(%[
        @log_level debug
        endpoint http://user:secret@127.0.0.1:#{server_port}/404
        error_response_as_unrecoverable false
      ])
      d.run(default_tag: 'test.http', shutdown: false) do
        test_events.each { |event|
          d.feed(event)
        }
      end
      logs = d.instance.log.out.logs.join
      d.instance_shutdown
      assert_match(%r{got error response from 'Post http://user:xxxxxx@127\.0\.0\.1:#{server_port}/404'}, logs)
      assert_match(%r{Post data to http://user:xxxxxx@127\.0\.0\.1:#{server_port}/404 with chunk}, logs)
      assert_not_match(/secret/, logs)
    end

    def test_invalid_endpoint_error_masks_password
      error = assert_raise(Fluent::ConfigError) do
        create_driver(%[endpoint "http://user:secret@127.0.0.1/in valid"])
      end
      assert_equal(['Invalid endpoint URI: http://user:xxxxxx@127.0.0.1/in valid', nil], [error.message, error.cause])
    end

    def test_invalid_proxy_error_masks_password
      error = assert_raise(Fluent::ConfigError) do
        create_driver(%[
          endpoint #{base_endpoint}/test
          proxy "http://user:secret@127.0.0.1/in valid"
        ])
      end
      assert_equal(['Invalid proxy URI: "http://user:xxxxxx@127.0.0.1/in valid"', nil], [error.message, error.cause])
    end

    def test_invalid_endpoint_after_placeholders_error_masks_password
      plugin = create_driver(%[endpoint http://user:secret@127.0.0.1/${tag}]).instance
      stub(plugin).extract_placeholders { 'http://user:secret@127.0.0.1/in valid' }
      error = assert_raise(URI::InvalidURIError) do
        plugin.send(:parse_endpoint, Object.new)
      end
      assert_equal(['Invalid endpoint URI: "http://user:xxxxxx@127.0.0.1/in valid"', nil], [error.message, error.cause])
    end

    def test_invalid_endpoint_after_placeholders_error_escapes_binary
      plugin = create_driver(%[endpoint http://user:secret@127.0.0.1/${tag}]).instance
      stub(plugin).extract_placeholders { "http://user:secret@127.0.0.1/a\xFFb".b }
      error = assert_raise(URI::InvalidURIError) do
        plugin.send(:parse_endpoint, Object.new)
      end
      assert_equal('Invalid endpoint URI: "http://user:xxxxxx@127.0.0.1/a\\xFFb"', error.message)
    end

    data('password' => ['http://user:secret@example.com/path', 'http://user:xxxxxx@example.com/path'],
         'empty user name' => ['http://:secret@example.com/', 'http://:xxxxxx@example.com/'],
         'encoded password' => ['http://user:sec%2Fret@example.com/', 'http://user:xxxxxx@example.com/'],
         'no password' => ['http://user@example.com:8080/', 'http://user@example.com:8080/'],
         'no user info' => ['http://example.com:8080/path', 'http://example.com:8080/path'],
         '@ in path' => ['http://user:secret@example.com:8080/a:b@c', 'http://user:xxxxxx@example.com:8080/a:b@c'],
         '@ in query' => ['http://example.com/path?a=b:c@d', 'http://example.com/path?a=b:c@d'])
    def test_mask_uri_password(data)
      uri, expected = data
      plugin = create_driver(config).instance
      assert_equal(expected, plugin.send(:mask_uri_password, URI.parse(uri)))
    end

    data('space in password' => ['http://user:sec ret@example.com/', 'http://user:xxxxxx@example.com/'],
         '/ in password' => ['http://user:sec/ret@example.com/', 'http://user:xxxxxx@example.com/'],
         '? in password' => ['http://user:sec?ret@example.com/', 'http://user:xxxxxx@example.com/'],
         '# in password' => ['http://user:sec#ret@example.com/', 'http://user:xxxxxx@example.com/'],
         '@ in password' => ['http://user:sec@ret@example.com/', 'http://user:xxxxxx@example.com/'],
         '@ in user name' => ['http://me@example.com:secret@example.com/', 'http://me@example.com:xxxxxx@example.com/'],
         'no password' => ['http://user@example.com/in valid', 'http://user@example.com/in valid'],
         'newline in password' => ["http://user:sec\nret@example.com/", 'http://user:xxxxxx@example.com/'],
         'no user info' => ['http://example.com:8080/in valid', 'http://example.com:8080/in valid'],
         'no scheme' => ['//user:secret@example.com/in valid', '//user:xxxxxx@example.com/in valid'],
         'one slash' => ['http:/user:secret@example.com/in valid', 'http:/user:xxxxxx@example.com/in valid'],
         'no scheme and slashes' => ['user:secret@example.com/in valid', 'user:xxxxxx@example.com/in valid'],
         'no colon after scheme' => ['http//user:secret@example.com/in valid', 'http//user:xxxxxx@example.com/in valid'],
         'invalid byte' => ["http://user:sec\xFFret@example.com/in valid", 'http://user:xxxxxx@example.com/in valid'])
    def test_mask_invalid_uri_password(data)
      uri, expected = data
      plugin = create_driver(config).instance
      assert_equal(expected, plugin.send(:mask_invalid_uri_password, uri))
    end
  end

  sub_test_case 'basic auth' do
    setup do
      FileUtils.mkdir_p(TMP_DIR)
      htpd = WEBrick::HTTPAuth::Htpasswd.new(File.join(TMP_DIR, 'dot.htpasswd'))
      htpd.set_passwd(nil, 'test', 'hey')
      authenticator = WEBrick::HTTPAuth::BasicAuth.new(:UserDB => htpd, :Realm => 'test', :Logger => DEFAULT_LOGGER)
      @@auth_handler = Proc.new { |req, res| authenticator.authenticate(req, res) }
    end

    teardown do
      FileUtils.rm_rf(TMP_DIR)
    end

    def test_basic_auth
      d = create_driver(config + %[
        <auth>
          method basic
          username test
          password hey
        </auth>
      ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal 'POST', result.method
      assert_equal 'application/x-ndjson', result.content_type
      assert_equal test_events, result.data
      assert_not_empty result.headers
    end

    # This test includes `error_response_as_unrecoverable true` behaviour check
    def test_basic_auth_with_invalid_auth
      d = create_driver(config + %[
        <auth>
          method basic
          username ayaya
          password hello?
        </auth>
      ])
      d.instance.system_config_override(root_dir: TMP_DIR) # Backup files are generated in TMP_DIR.
      d.run(default_tag: 'test.http', shutdown: false) do
        test_events.each { |event|
          d.feed(event)
        }
      end
      assert_match(/got unrecoverable error/, d.instance.log.out.logs.join)

      d.instance_shutdown
    end
  end


  sub_test_case 'aws sigv4 auth' do
    setup do
      @@fake_aws_credentials = Aws::Credentials.new(
        'fakeaccess',
        'fakesecret',
        'fake session token'
      )
    end

    def test_aws_sigv4_sts_role_arn
      stub(Aws::AssumeRoleCredentials).new do |credentials_provider|
        stub(credentials_provider).credentials {
          @@fake_aws_credentials
        }
        credentials_provider
      end

      d = create_driver(config + %[
          <auth>
            method aws_sigv4
            aws_service someservice
            aws_region my-region-1
            aws_role_arn arn:aws:iam::123456789012:role/MyRole
          </auth>
        ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal 'POST', result.method
      assert_equal 'application/x-ndjson', result.content_type
      assert_equal test_events, result.data
      assert_not_empty result.headers
      assert_not_nil result.headers['authorization']
      assert_match(/AWS4-HMAC-SHA256 Credential=[a-zA-Z0-9]*\/\d+\/my-region-1\/someservice\/aws4_request/, result.headers['authorization'])
      assert_match(/SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token/, result.headers['authorization'])
      assert_equal @@fake_aws_credentials.session_token, result.headers['x-amz-security-token']
      assert_not_nil result.headers['x-amz-content-sha256']
      assert_not_empty result.headers['x-amz-content-sha256']
      assert_not_nil result.headers['x-amz-security-token']
      assert_not_empty result.headers['x-amz-security-token']
      assert_not_nil result.headers['x-amz-date']
      assert_not_empty result.headers['x-amz-date']
    end

    def test_aws_sigv4_no_role
      stub(Aws::CredentialProviderChain).new do |provider_chain|
        stub(provider_chain).resolve {
          @@fake_aws_credentials
        }
        provider_chain
      end
      d = create_driver(config + %[
          <auth>
            method aws_sigv4
            aws_service someservice
            aws_region my-region-1
          </auth>
        ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal 'POST', result.method
      assert_equal 'application/x-ndjson', result.content_type
      assert_equal test_events, result.data
      assert_not_empty result.headers
      assert_not_nil result.headers['authorization']
      assert_match(/AWS4-HMAC-SHA256 Credential=[a-zA-Z0-9]*\/\d+\/my-region-1\/someservice\/aws4_request/, result.headers['authorization'])
      assert_match(/SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token/, result.headers['authorization'])
      assert_equal @@fake_aws_credentials.session_token, result.headers['x-amz-security-token']
      assert_not_nil result.headers['x-amz-content-sha256']
      assert_not_empty result.headers['x-amz-content-sha256']
      assert_not_nil result.headers['x-amz-security-token']
      assert_not_empty result.headers['x-amz-security-token']
      assert_not_nil result.headers['x-amz-date']
      assert_not_empty result.headers['x-amz-date']
    end
  end

  sub_test_case 'bearer auth' do
    setup do
      FileUtils.mkdir_p(TMP_DIR)
      @token_path = File.join(TMP_DIR, 'token')
      File.write(@token_path, "file-token\n")
    end

    teardown do
      FileUtils.rm_rf(TMP_DIR)
    end

    def test_bearer_token
      d = create_driver(config + %[
        <auth>
          method bearer
          token my-token
        </auth>
      ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal test_events, result.data
      assert_equal 'Bearer my-token', result.headers['authorization']
    end

    def test_bearer_token_path
      d = create_driver(config + %[
        <auth>
          method bearer
          token_path #{@token_path}
        </auth>
      ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal test_events, result.data
      assert_equal 'Bearer file-token', result.headers['authorization']
    end

    def test_bearer_token_path_picks_up_rotated_token
      d = create_driver(config + %[
        <auth>
          method bearer
          token_path #{@token_path}
        </auth>
      ])
      uri = URI.parse("#{base_endpoint}/test")

      req = Net::HTTP::Post.new(uri.request_uri)
      d.instance.__send__(:set_auth, req, uri)
      assert_equal 'Bearer file-token', req['authorization']

      File.write(@token_path, "rotated-token\n")
      req = Net::HTTP::Post.new(uri.request_uri)
      d.instance.__send__(:set_auth, req, uri)
      assert_equal 'Bearer rotated-token', req['authorization']
    end

    def test_bearer_token_path_unreadable_at_request_time
      d = create_driver(config + %[
        <auth>
          method bearer
          token_path #{@token_path}
        </auth>
      ])
      uri = URI.parse("#{base_endpoint}/test")

      File.delete(@token_path)
      req = Net::HTTP::Post.new(uri.request_uri)
      assert_raise(Errno::ENOENT) do
        d.instance.__send__(:set_auth, req, uri)
      end
    end

    def test_bearer_token_with_trailing_newline
      d = create_driver(config + %[
        <auth>
          method bearer
          token "my-token\n"
        </auth>
      ])
      uri = URI.parse("#{base_endpoint}/test")
      req = Net::HTTP::Post.new(uri.request_uri)
      d.instance.__send__(:set_auth, req, uri)
      assert_equal 'Bearer my-token', req['authorization']
    end

    def test_bearer_token_path_changed_to_two_lines_is_retried
      d = create_driver(config + %[
        <auth>
          method bearer
          token_path #{@token_path}
        </auth>
      ])
      uri = URI.parse("#{base_endpoint}/test")

      File.write(@token_path, "a\nb\n")
      req = Net::HTTP::Post.new(uri.request_uri)
      assert_raise(Fluent::Plugin::HTTPOutput::BearerTokenError) do
        d.instance.__send__(:set_auth, req, uri)
      end

      File.write(@token_path, "fixed-token\n")
      req = Net::HTTP::Post.new(uri.request_uri)
      d.instance.__send__(:set_auth, req, uri)
      assert_equal 'Bearer fixed-token', req['authorization']
    end

    data('neither token nor token_path' => '',
         'both token and token_path' => "token my-token\ntoken_path %{path}",
         'empty token' => 'token " "',
         'missing token file' => 'token_path %{path}.missing',
         'empty token file' => 'token_path %{path}.empty',
         'token with a line break inside' => 'token "a\nb"',
         'token file with two lines' => 'token_path %{path}.two',
         'token with non ASCII' => 'token "töken"',
         'token file in UTF-16' => 'token_path %{path}.utf16')
    def test_bearer_config_error(auth_params)
      File.write("#{@token_path}.empty", "\n")
      File.write("#{@token_path}.two", "a\nb\n")
      File.binwrite("#{@token_path}.utf16", "\xFF\xFE".b + "token".encode('UTF-16LE').b)
      assert_raise(Fluent::ConfigError) do
        create_driver(config + %[
          <auth>
            method bearer
            #{auth_params % {path: @token_path}}
          </auth>
        ])
      end
    end
  end

  sub_test_case 'HTTPS' do
    def server_config
      config = super
      # WEBrick supports self-generated self-signed certificate
      config[:SSLEnable] = true
      config[:SSLCertName] = [["CN", WEBrick::Utils::getservername]]
      config[:SSLMaxVersion] = OpenSSL::SSL::TLS1_3_VERSION
      config
    end

    def http_client(&block)
      super(use_ssl: true, verify_mode: OpenSSL::SSL::VERIFY_NONE, &block)
    end

    def test_write_with_https
      d = create_driver(%[
        endpoint https://127.0.0.1:#{server_port}/test
        tls_verify_mode none
        tls_version TLSv1_3
        ssl_timeout 2s
      ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal 'POST', result.method
      assert_equal 'application/x-ndjson', result.content_type
      assert_equal test_events, result.data
      assert_not_empty result.headers
    end
  end

  sub_test_case 'GZIP' do
    data(:json_array, [false, true])
    data(:buffer_compress, ["text", "gzip"])
    def test_write_with_gzip
      d = create_driver(%[
        endpoint http://127.0.0.1:#{server_port}/test
        compress gzip
        json_array #{data[:json_array]}
        <buffer>
          @type memory
          compress #{data[:buffer_compress]}
        </buffer>
      ])
      d.run(default_tag: 'test.http') do
        test_events.each { |event|
          d.feed(event)
        }
      end

      result = @@result
      assert_equal 'POST', result.method
      assert_equal(
        data[:json_array] ? 'application/json' : 'application/x-ndjson',
        result.content_type
      )
      assert_equal 'gzip', result.headers['content-encoding']
      assert_equal test_events,  result.data
      assert_not_empty result.headers
    end
  end

  sub_test_case 'connection_reuse' do
    def test_connection_recreation
      d = create_driver(%[
        endpoint http://127.0.0.1:#{server_port}/test
        reuse_connections true
      ])

      d.run(default_tag: 'test.http', shutdown: false) do
        d.feed(test_events[0])
      end

      data = @@result.data

      # Restart server to simulate connection loss
      self.class.http_server_thread.kill
      self.class.http_server_thread.join
      self.class.http_server_thread = Thread.new do
        run_http_server
      end

      d.run(default_tag: 'test.http') do
        d.feed(test_events[1])
      end

      result = @@result
      assert_equal 'POST', result.method
      assert_equal 'application/x-ndjson', result.content_type
      assert_equal test_events, data.concat(result.data)
      assert_not_empty result.headers
    end
  end

  sub_test_case 'dynamic endpoint host validation in parse_endpoint' do
    setup do
      @chunk = Object.new
    end

    test 'allows request when host does not change (e.g., placeholder only in path)' do
      plugin = create_driver(%(
        endpoint http://api.example.com/logs/${tag}
      )).instance

      stub(plugin).extract_placeholders { 'http://api.example.com/logs/my.custom.tag' }

      uri = plugin.send(:parse_endpoint, @chunk)
      assert_equal 'api.example.com', uri.host
      assert_equal '/logs/my.custom.tag', uri.path
    end

    test 'allows request when host changes and new host is in allowed_hosts' do
      plugin = create_driver(%(
        endpoint http://${tag}:8080/api
        allowed_hosts ["known-host.example.com", "another-host.example.com"]
      )).instance

      stub(plugin).extract_placeholders { 'http://known-host.example.com:8080/api' }

      uri = plugin.send(:parse_endpoint, @chunk)
      assert_equal 'known-host.example.com', uri.host
    end

    test 'raises UnrecoverableError when host changes and allowed_hosts is empty' do
      plugin = create_driver(%(
        endpoint http://${tag}:8080/api
      )).instance

      stub(plugin).extract_placeholders { 'http://unknown-host.example.com:8080/api' }

      err = assert_raise(Fluent::UnrecoverableError) do
        plugin.send(:parse_endpoint, @chunk)
      end
      assert_match(/allowed_hosts is strictly required when using placeholders in the endpoint host/, err.message)
    end

    test 'raises UnrecoverableError when host changes and it is not in allowed_hosts' do
      plugin = create_driver(%(
        endpoint http://${tag}:8080/api
        allowed_hosts ["known-host.example.com"]
      )).instance

      stub(plugin).extract_placeholders { 'http://unknown-host.example.com:8080/api' }

      err = assert_raise(Fluent::UnrecoverableError) do
        plugin.send(:parse_endpoint, @chunk)
      end
      assert_match(/Not allowed host: unknown-host\.example\.com/, err.message)
    end
  end
end
