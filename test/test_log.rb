require_relative 'helper'
require 'fluent/test/driver/input'
require 'fluent/engine'
require 'fluent/log'
require 'fluent/file_wrapper'
require 'timecop'
require 'timeout'
require 'logger'
require 'securerandom'
require 'pathname'

class LogTest < Test::Unit::TestCase
  def tmp_dir
    File.join(File.dirname(__FILE__), "tmp", "log", "#{ENV['TEST_ENV_NUMBER']}", SecureRandom.hex(10))
  end

  def setup
    @tmp_dir = tmp_dir
    FileUtils.mkdir_p(@tmp_dir)
    @log_device = Fluent::Test::DummyLogDevice.new
    @timestamp = Time.parse("2016-04-21 02:58:41 +0000")
    @timestamp_str = @timestamp.strftime("%Y-%m-%d %H:%M:%S %z")
    Timecop.freeze(@timestamp)
  end

  def teardown
    @log_device.reset
    Timecop.return
    Thread.current[:last_repeated_stacktrace] = nil
    begin
      FileUtils.rm_rf(@tmp_dir)
    rescue Errno::EACCES
      # It may occur on Windows because of delete pending state due to delayed GC.
      # Ruby 3.2 or later doesn't ignore Errno::EACCES:
      # https://github.com/ruby/ruby/commit/983115cf3c8f75b1afbe3274f02c1529e1ce3a81
    end
  end

  def test_per_process_path
    path = Fluent::Log.per_process_path("C:/tmp/test.log", :supervisor, 0)
    assert_equal(path, "C:/tmp/test-supervisor-0.log")

    path = Fluent::Log.per_process_path("C:/tmp/test.log", :worker, 1)
    assert_equal(path, "C:/tmp/test-1.log")
  end

  sub_test_case "log level" do
    data(
      trace: [Fluent::Log::LEVEL_TRACE, 0],
      debug: [Fluent::Log::LEVEL_DEBUG, 1],
      info: [Fluent::Log::LEVEL_INFO, 2],
      warn: [Fluent::Log::LEVEL_WARN, 3],
      error: [Fluent::Log::LEVEL_ERROR, 4],
      fatal: [Fluent::Log::LEVEL_FATAL, 5],
    )
    def test_output(data)
      log_level, start = data
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev)
      log = Fluent::Log.new(logger)
      log.level = log_level
      log.trace "trace log"
      log.debug "debug log"
      log.info "info log"
      log.warn "warn log"
      log.error "error log"
      log.fatal "fatal log"
      expected = [
        "#{@timestamp_str} [trace]: trace log\n",
        "#{@timestamp_str} [debug]: debug log\n",
        "#{@timestamp_str} [info]: info log\n",
        "#{@timestamp_str} [warn]: warn log\n",
        "#{@timestamp_str} [error]: error log\n",
        "#{@timestamp_str} [fatal]: fatal log\n"
      ][start..-1]
      assert_equal(expected, log.out.logs)
    end

    data(
        trace: [ServerEngine::DaemonLogger::TRACE, 0],
        debug: [ServerEngine::DaemonLogger::DEBUG, 1],
        info: [ServerEngine::DaemonLogger::INFO, 2],
        warn: [ServerEngine::DaemonLogger::WARN, 3],
        error: [ServerEngine::DaemonLogger::ERROR, 4],
        fatal: [ServerEngine::DaemonLogger::FATAL, 5],
    )
    def test_output_with_serverengine_loglevel(data)
      log_level, start = data

      dl_opts = {}
      dl_opts[:log_level] = log_level
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      log = Fluent::Log.new(logger)
      log.trace "trace log"
      log.debug "debug log"
      log.info "info log"
      log.warn "warn log"
      log.error "error log"
      log.fatal "fatal log"
      expected = [
        "#{@timestamp_str} [trace]: trace log\n",
        "#{@timestamp_str} [debug]: debug log\n",
        "#{@timestamp_str} [info]: info log\n",
        "#{@timestamp_str} [warn]: warn log\n",
        "#{@timestamp_str} [error]: error log\n",
        "#{@timestamp_str} [fatal]: fatal log\n"
      ][start..-1]
      assert_equal(expected, log.out.logs)
    end

    data(
      trace: [Fluent::Log::LEVEL_TRACE, 0],
      debug: [Fluent::Log::LEVEL_DEBUG, 1],
      info: [Fluent::Log::LEVEL_INFO, 2],
      warn: [Fluent::Log::LEVEL_WARN, 3],
      error: [Fluent::Log::LEVEL_ERROR, 4],
      fatal: [Fluent::Log::LEVEL_FATAL, 5],
    )
    def test_output_with_block(data)
      log_level, start = data

      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev)
      log = Fluent::Log.new(logger)
      log.level = log_level
      log.trace { "trace log" }
      log.debug { "debug log" }
      log.info { "info log" }
      log.warn { "warn log" }
      log.error { "error log" }
      log.fatal { "fatal log" }
      expected = [
        "#{@timestamp_str} [trace]: trace log\n",
        "#{@timestamp_str} [debug]: debug log\n",
        "#{@timestamp_str} [info]: info log\n",
        "#{@timestamp_str} [warn]: warn log\n",
        "#{@timestamp_str} [error]: error log\n",
        "#{@timestamp_str} [fatal]: fatal log\n"
      ][start..-1]
      assert_equal(expected, log.out.logs)
    end

    data(
        trace: [ServerEngine::DaemonLogger::TRACE, 0],
        debug: [ServerEngine::DaemonLogger::DEBUG, 1],
        info: [ServerEngine::DaemonLogger::INFO, 2],
        warn: [ServerEngine::DaemonLogger::WARN, 3],
        error: [ServerEngine::DaemonLogger::ERROR, 4],
        fatal: [ServerEngine::DaemonLogger::FATAL, 5],
    )
    def test_output_with_block_with_serverengine_loglevel(data)
      log_level, start = data

      dl_opts = {}
      dl_opts[:log_level] = log_level
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      log = Fluent::Log.new(logger)
      log.trace { "trace log" }
      log.debug { "debug log" }
      log.info { "info log" }
      log.warn { "warn log" }
      log.error { "error log" }
      log.fatal { "fatal log" }
      expected = [
        "#{@timestamp_str} [trace]: trace log\n",
        "#{@timestamp_str} [debug]: debug log\n",
        "#{@timestamp_str} [info]: info log\n",
        "#{@timestamp_str} [warn]: warn log\n",
        "#{@timestamp_str} [error]: error log\n",
        "#{@timestamp_str} [fatal]: fatal log\n"
      ][start..-1]
      assert_equal(expected, log.out.logs)
    end

    data(
      trace: [Fluent::Log::LEVEL_TRACE, { trace: true, debug: true, info: true, warn: true, error: true, fatal: true }],
      debug: [Fluent::Log::LEVEL_DEBUG, { trace: false, debug: true, info: true, warn: true, error: true, fatal: true }],
      info: [Fluent::Log::LEVEL_INFO, { trace: false, debug: false, info: true, warn: true, error: true, fatal: true }],
      warn: [Fluent::Log::LEVEL_WARN, { trace: false, debug: false, info: false, warn: true, error: true, fatal: true }],
      error: [Fluent::Log::LEVEL_ERROR, { trace: false, debug: false, info: false, warn: false, error: true, fatal: true }],
      fatal: [Fluent::Log::LEVEL_FATAL, { trace: false, debug: false, info: false, warn: false, error: false, fatal: true }],
    )
    def test_execute_block(data)
      log_level, expected = data
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev)
      log = Fluent::Log.new(logger)
      log.level = log_level
      block_called = {
        trace: false,
        debug: false,
        info: false,
        warn: false,
        error: false,
        fatal: false,
      }
      log.trace { block_called[:trace] = true }
      log.debug { block_called[:debug] = true }
      log.info { block_called[:info] = true }
      log.warn { block_called[:warn] = true }
      log.error { block_called[:error] = true }
      log.fatal { block_called[:fatal] = true }
      assert_equal(expected, block_called)
    end

    data(
      trace: [ServerEngine::DaemonLogger::TRACE, { trace: true, debug: true, info: true, warn: true, error: true, fatal: true }],
      debug: [ServerEngine::DaemonLogger::DEBUG, { trace: false, debug: true, info: true, warn: true, error: true, fatal: true }],
      info: [ServerEngine::DaemonLogger::INFO, { trace: false, debug: false, info: true, warn: true, error: true, fatal: true }],
      warn: [ServerEngine::DaemonLogger::WARN, { trace: false, debug: false, info: false, warn: true, error: true, fatal: true }],
      error: [ServerEngine::DaemonLogger::ERROR, { trace: false, debug: false, info: false, warn: false, error: true, fatal: true }],
      fatal: [ServerEngine::DaemonLogger::FATAL, { trace: false, debug: false, info: false, warn: false, error: false, fatal: true }],
    )
    def test_execute_block_with_serverengine_loglevel(data)
      log_level, expected = data
      dl_opts = {}
      dl_opts[:log_level] = log_level
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      log = Fluent::Log.new(logger)
      block_called = {
        trace: false,
        debug: false,
        info: false,
        warn: false,
        error: false,
        fatal: false,
      }
      log.trace { block_called[:trace] = true }
      log.debug { block_called[:debug] = true }
      log.info { block_called[:info] = true }
      log.warn { block_called[:warn] = true }
      log.error { block_called[:error] = true }
      log.fatal { block_called[:fatal] = true }
      assert_equal(expected, block_called)
    end

    data(
      trace: [Fluent::Log::LEVEL_TRACE, 0],
      debug: [Fluent::Log::LEVEL_DEBUG, 3],
      info: [Fluent::Log::LEVEL_INFO, 6],
      warn: [Fluent::Log::LEVEL_WARN, 9],
      error: [Fluent::Log::LEVEL_ERROR, 12],
      fatal: [Fluent::Log::LEVEL_FATAL, 15],
    )
    def test_backtrace(data)
      log_level, start = data
      backtrace = ["line 1", "line 2", "line 3"]
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev)
      log = Fluent::Log.new(logger)
      log.level = log_level
      log.trace_backtrace(backtrace)
      log.debug_backtrace(backtrace)
      log.info_backtrace(backtrace)
      log.warn_backtrace(backtrace)
      log.error_backtrace(backtrace)
      log.fatal_backtrace(backtrace)
      expected = [
        "  #{@timestamp_str} [trace]: line 1\n",
        "  #{@timestamp_str} [trace]: line 2\n",
        "  #{@timestamp_str} [trace]: line 3\n",
        "  #{@timestamp_str} [debug]: line 1\n",
        "  #{@timestamp_str} [debug]: line 2\n",
        "  #{@timestamp_str} [debug]: line 3\n",
        "  #{@timestamp_str} [info]: line 1\n",
        "  #{@timestamp_str} [info]: line 2\n",
        "  #{@timestamp_str} [info]: line 3\n",
        "  #{@timestamp_str} [warn]: line 1\n",
        "  #{@timestamp_str} [warn]: line 2\n",
        "  #{@timestamp_str} [warn]: line 3\n",
        "  #{@timestamp_str} [error]: line 1\n",
        "  #{@timestamp_str} [error]: line 2\n",
        "  #{@timestamp_str} [error]: line 3\n",
        "  #{@timestamp_str} [fatal]: line 1\n",
        "  #{@timestamp_str} [fatal]: line 2\n",
        "  #{@timestamp_str} [fatal]: line 3\n"
      ][start..-1]
      assert_equal(expected, log.out.logs)
    end

    data(
      trace: [ServerEngine::DaemonLogger::TRACE, 0],
      debug: [ServerEngine::DaemonLogger::DEBUG, 3],
      info: [ServerEngine::DaemonLogger::INFO, 6],
      warn: [ServerEngine::DaemonLogger::WARN, 9],
      error: [ServerEngine::DaemonLogger::ERROR, 12],
      fatal: [ServerEngine::DaemonLogger::FATAL, 15],
    )
    def test_backtrace_with_serverengine_loglevel(data)
      log_level, start = data
      backtrace = ["line 1", "line 2", "line 3"]
      dl_opts = {}
      dl_opts[:log_level] = log_level
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      log = Fluent::Log.new(logger)
      log.trace_backtrace(backtrace)
      log.debug_backtrace(backtrace)
      log.info_backtrace(backtrace)
      log.warn_backtrace(backtrace)
      log.error_backtrace(backtrace)
      log.fatal_backtrace(backtrace)
      expected = [
        "  #{@timestamp_str} [trace]: line 1\n",
        "  #{@timestamp_str} [trace]: line 2\n",
        "  #{@timestamp_str} [trace]: line 3\n",
        "  #{@timestamp_str} [debug]: line 1\n",
        "  #{@timestamp_str} [debug]: line 2\n",
        "  #{@timestamp_str} [debug]: line 3\n",
        "  #{@timestamp_str} [info]: line 1\n",
        "  #{@timestamp_str} [info]: line 2\n",
        "  #{@timestamp_str} [info]: line 3\n",
        "  #{@timestamp_str} [warn]: line 1\n",
        "  #{@timestamp_str} [warn]: line 2\n",
        "  #{@timestamp_str} [warn]: line 3\n",
        "  #{@timestamp_str} [error]: line 1\n",
        "  #{@timestamp_str} [error]: line 2\n",
        "  #{@timestamp_str} [error]: line 3\n",
        "  #{@timestamp_str} [fatal]: line 1\n",
        "  #{@timestamp_str} [fatal]: line 2\n",
        "  #{@timestamp_str} [fatal]: line 3\n"
      ][start..-1]
      assert_equal(expected, log.out.logs)
    end
  end

  sub_test_case "caller location" do
    data({"Log" => false, "PluginLogger" => true}, keep: true)

    def build_log(plugin_logger, debug: true)
      logger = ServerEngine::DaemonLogger.new(@log_device, log_level: ServerEngine::DaemonLogger::TRACE)
      log = Fluent::Log.new(logger)
      log = Fluent::PluginLogger.new(log) if plugin_logger
      log.enable_debug(debug)
      log
    end

    def test_level_caller_location(plugin_logger)
      log = build_log(plugin_logger)
      label = caller_locations(0, 1).first.label
      line = __LINE__
      log.trace "message"
      log.debug "message"
      log.info "message"
      log.warn "message"
      log.error "message"
      log.fatal "message"

      expected = %w[trace debug info warn error fatal].map.with_index(1) do |level, offset|
        "#{@timestamp_str} [#{level}]: test/test_log.rb:#{line + offset}:#{label}: message\n"
      end
      assert_equal(expected, @log_device.logs)
    end

    def test_alias_caller_location_with_block(plugin_logger)
      log = build_log(plugin_logger)
      label = caller_locations(0, 1).first.label
      line = __LINE__
      log.TRACE { "message" }
      log.DEBUG { "message" }
      log.INFO { "message" }
      log.WARN { "message" }
      log.ERROR { "message" }
      log.FATAL { "message" }

      expected = %w[trace debug info warn error fatal].map.with_index(1) do |level, offset|
        "#{@timestamp_str} [#{level}]: test/test_log.rb:#{line + offset}:#{label}: message\n"
      end
      assert_equal(expected, @log_device.logs)
    end

    def test_backtrace_caller_location(plugin_logger)
      log = build_log(plugin_logger)
      backtrace = ["frame"]
      label = caller_locations(0, 1).first.label
      line = __LINE__
      log.trace_backtrace(backtrace)
      log.debug_backtrace(backtrace)
      log.info_backtrace(backtrace)
      log.warn_backtrace(backtrace)
      log.error_backtrace(backtrace)
      log.fatal_backtrace(backtrace)

      expected = %w[trace debug info warn error fatal].map.with_index(1) do |level, offset|
        "  #{@timestamp_str} [#{level}]: test/test_log.rb:#{line + offset}:#{label}: frame\n"
      end
      assert_equal(expected, @log_device.logs)
    end

    def test_caller_location_without_directory(plugin_logger)
      log = build_log(plugin_logger)
      log.instance_eval('info "message"', 'script.rb', 1)
      log.instance_eval('warn_backtrace(["frame"])', 'script.rb', 2)

      assert_equal(2, @log_device.logs.size)
      assert_match(/\A#{Regexp.escape(@timestamp_str)} \[info\]: script\.rb:1:.+: message\n\z/, @log_device.logs[0])
      assert_match(/\A  #{Regexp.escape(@timestamp_str)} \[warn\]: script\.rb:2:.+: frame\n\z/, @log_device.logs[1])
    end

    def test_backtrace_without_caller_location(plugin_logger)
      log = build_log(plugin_logger)
      Thread.new(["frame"], &log.method(:warn_backtrace)).value

      assert_equal(["  #{@timestamp_str} [warn]: frame\n"], @log_device.logs)
    end

    def test_caller_location_with_debug_disabled(plugin_logger)
      log = build_log(plugin_logger, debug: false)
      log.info "message"
      log.warn_backtrace(["frame"])

      assert_equal(["#{@timestamp_str} [info]: message\n", "  #{@timestamp_str} [warn]: frame\n"], @log_device.logs)
    end

    def test_non_ascii_caller_location(plugin_logger)
      message = "\u3042"
      paths = ["/\u65E5\u672C/in_x.rb", "/\u65E5\u672C/in_x.rb".b, "/\xFF/\u65E5\u672C/in_x.rb"]
      location = '\xE6\x97\xA5\xE6\x9C\xAC/in_x.rb:1:\xE8\xA8\x98\xE9\x8C\xB2'
      expected = ["#{@timestamp_str} [info]: #{location}: #{message}\n", "  #{@timestamp_str} [warn]: #{location}: #{message}\n"]
      paths.product([message, message.b]) do |path, msg|
        @log_device.reset
        log = build_log(plugin_logger)
        log.instance_eval("def \u8A18\u9332(m) = [info(m), warn_backtrace([m])]", path, 1)
        log.public_send(:"\u8A18\u9332", msg)

        assert_equal(expected.map(&:b), @log_device.logs.map(&:b))
      end
    end
  end

  sub_test_case "suppress repeated backtrace" do
    def test_same_log_level
      backtrace = ["line 1", "line 2", "line 3"]
      dl_opts = {}
      dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      opts = {}
      opts[:suppress_repeated_stacktrace] = true
      log = Fluent::Log.new(logger, opts)
      log.trace_backtrace(backtrace)
      log.trace_backtrace(backtrace)
      log.trace_backtrace(backtrace + ["line 4"])
      log.trace_backtrace(backtrace)
      log.trace_backtrace(backtrace)
      expected = [
        "  #{@timestamp_str} [trace]: line 1\n",
        "  #{@timestamp_str} [trace]: line 2\n",
        "  #{@timestamp_str} [trace]: line 3\n",
        "  #{@timestamp_str} [trace]: suppressed same stacktrace\n",
        "  #{@timestamp_str} [trace]: line 1\n",
        "  #{@timestamp_str} [trace]: line 2\n",
        "  #{@timestamp_str} [trace]: line 3\n",
        "  #{@timestamp_str} [trace]: line 4\n",
        "  #{@timestamp_str} [trace]: line 1\n",
        "  #{@timestamp_str} [trace]: line 2\n",
        "  #{@timestamp_str} [trace]: line 3\n",
        "  #{@timestamp_str} [trace]: suppressed same stacktrace\n",
      ]
      assert_equal(expected, log.out.logs)
    end

    def test_different_log_level
      backtrace = ["line 1", "line 2", "line 3"]
      dl_opts = {}
      dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      opts = {}
      opts[:suppress_repeated_stacktrace] = true
      log = Fluent::Log.new(logger, opts)
      log.trace_backtrace(backtrace)
      log.debug_backtrace(backtrace)
      log.info_backtrace(backtrace)
      log.warn_backtrace(backtrace)
      log.error_backtrace(backtrace)
      log.fatal_backtrace(backtrace)
      expected = [
        "  #{@timestamp_str} [trace]: line 1\n",
        "  #{@timestamp_str} [trace]: line 2\n",
        "  #{@timestamp_str} [trace]: line 3\n",
        "  #{@timestamp_str} [debug]: suppressed same stacktrace\n",
        "  #{@timestamp_str} [info]: suppressed same stacktrace\n",
        "  #{@timestamp_str} [warn]: suppressed same stacktrace\n",
        "  #{@timestamp_str} [error]: suppressed same stacktrace\n",
        "  #{@timestamp_str} [fatal]: suppressed same stacktrace\n",
      ]
      assert_equal(expected, log.out.logs)
    end
  end

  sub_test_case "force_stacktrace_level" do
    data(
      none: [ nil, ["trace", "debug", "info", "warn", "error", "fatal"] ],
      trace: [ Fluent::Log::LEVEL_TRACE, ["trace", "trace", "trace", "trace", "trace", "trace"] ],
      debug: [ Fluent::Log::LEVEL_DEBUG, ["debug", "debug", "debug", "debug", "debug", "debug"] ],
      info: [ Fluent::Log::LEVEL_INFO, ["info", "info", "info", "info", "info", "info"] ],
      warn: [ Fluent::Log::LEVEL_WARN, ["warn", "warn", "warn", "warn", "warn", "warn"] ],
      error: [ Fluent::Log::LEVEL_ERROR, ["error", "error", "error", "error", "error", "error"] ],
      fatal: [ Fluent::Log::LEVEL_FATAL, ["fatal", "fatal", "fatal", "fatal", "fatal", "fatal"] ],
    )
    test "level should be forced" do |(level, expected)|
      backtrace = ["backtrace"]
      logger = Fluent::Log.new(
        ServerEngine::DaemonLogger.new(
          @log_device,
          log_level: ServerEngine::DaemonLogger::TRACE,
        )
      )
      logger.force_stacktrace_level(level) unless level.nil?

      logger.trace_backtrace(backtrace)
      logger.debug_backtrace(backtrace)
      logger.info_backtrace(backtrace)
      logger.warn_backtrace(backtrace)
      logger.error_backtrace(backtrace)
      logger.fatal_backtrace(backtrace)

      assert do
        expected == logger.out.logs.map { |log| log.match(/ \[([a-z]+)\]: backtrace$/)[1] }
      end
    end

    test "stacktraces that do not meet log_level initially should be discarded" do
      logger = Fluent::Log.new(
        ServerEngine::DaemonLogger.new(
          @log_device,
          log_level: ServerEngine::DaemonLogger::INFO,
        )
      )
      logger.force_stacktrace_level(Fluent::Log::LEVEL_INFO)

      logger.trace_backtrace(["trace"])
      logger.debug_backtrace(["debug"])
      logger.info_backtrace(["info"])
      logger.warn_backtrace(["warn"])
      logger.error_backtrace(["error"])
      logger.fatal_backtrace(["fatal"])

      assert_equal(
        [
          "  #{@timestamp_str} [info]: info\n",
          "  #{@timestamp_str} [info]: warn\n",
          "  #{@timestamp_str} [info]: error\n",
          "  #{@timestamp_str} [info]: fatal\n",
        ],
        logger.out.logs,
      )
    end

    test "stacktraces that do not meet log_level finally should be discarded" do
      logger = Fluent::Log.new(
        ServerEngine::DaemonLogger.new(
          @log_device,
          log_level: ServerEngine::DaemonLogger::INFO,
        )
      )
      logger.force_stacktrace_level(Fluent::Log::LEVEL_DEBUG)

      logger.trace_backtrace(["trace"])
      logger.debug_backtrace(["debug"])
      logger.info_backtrace(["info"])
      logger.warn_backtrace(["warn"])
      logger.error_backtrace(["error"])
      logger.fatal_backtrace(["fatal"])

      assert_equal([], logger.out.logs)
    end
  end

  sub_test_case "ignore_repeated_log_interval" do
    def test_same_message
      message = "This is test"
      logger = ServerEngine::DaemonLogger.new(@log_device, {log_level: ServerEngine::DaemonLogger::INFO})
      log = Fluent::Log.new(logger, {ignore_repeated_log_interval: 5})

      log.error message
      10.times { |i|
        Timecop.freeze(@timestamp + i)
        log.error message
      }

      expected = [
        "2016-04-21 02:58:41 +0000 [error]: This is test\n",
        "2016-04-21 02:58:47 +0000 [error]: This is test\n"
      ]
      assert_equal(expected, log.out.logs)
    end

    def test_different_message
      message = "This is test"
      logger = ServerEngine::DaemonLogger.new(@log_device, {log_level: ServerEngine::DaemonLogger::INFO})
      log = Fluent::Log.new(logger, {ignore_repeated_log_interval: 10})

      log.error message
      3.times { |i|
        Timecop.freeze(@timestamp + i)
        log.error message
        log.error message
        log.info "Hello! " + message
      }

      expected = [
        "2016-04-21 02:58:41 +0000 [error]: This is test\n",
        "2016-04-21 02:58:41 +0000 [info]: Hello! This is test\n",
        "2016-04-21 02:58:42 +0000 [error]: This is test\n",
        "2016-04-21 02:58:42 +0000 [info]: Hello! This is test\n",
        "2016-04-21 02:58:43 +0000 [error]: This is test\n",
        "2016-04-21 02:58:43 +0000 [info]: Hello! This is test\n",
      ]
      assert_equal(expected, log.out.logs)
    end
  end

  sub_test_case "ignore_same_log_interval" do
    teardown do
      Thread.current[:last_same_log] = nil
    end

    def test_same_message
      message = "This is test"
      logger = ServerEngine::DaemonLogger.new(@log_device, {log_level: ServerEngine::DaemonLogger::INFO})
      log = Fluent::Log.new(logger, {ignore_same_log_interval: 5})

      log.error message
      10.times { |i|
        Timecop.freeze(@timestamp + i + 1)
        log.error message
      }

      expected = [
        "2016-04-21 02:58:41 +0000 [error]: This is test\n",
        "2016-04-21 02:58:47 +0000 [error]: This is test\n"
      ]
      assert_equal(expected, log.out.logs)
    end

    def test_different_message
      message = "This is test"
      logger = ServerEngine::DaemonLogger.new(@log_device, {log_level: ServerEngine::DaemonLogger::INFO})
      log = Fluent::Log.new(logger, {ignore_same_log_interval: 10})

      log.error message
      3.times { |i|
        Timecop.freeze(@timestamp + i)
        log.error message
        log.error message
        log.info "Hello! " + message
      }

      expected = [
        "2016-04-21 02:58:41 +0000 [error]: This is test\n",
        "2016-04-21 02:58:41 +0000 [info]: Hello! This is test\n",
      ]
      assert_equal(expected, log.out.logs)
    end

    def test_reject_on_max_size
      ignore_same_log_interval = 10

      logger = Fluent::Log.new(
        ServerEngine::DaemonLogger.new(@log_device, log_level: ServerEngine::DaemonLogger::INFO),
        ignore_same_log_interval: ignore_same_log_interval,
      )

      # Output unique log every second.
      Fluent::Log::IGNORE_SAME_LOG_MAX_CACHE_SIZE.times do |i|
        logger.info "Test #{i}"
        Timecop.freeze(@timestamp + i)
      end
      logger.info "Over max size!"

      # The newest cache and the latest caches in `ignore_same_log_interval` should exist.
      assert { Thread.current[:last_same_log].size == ignore_same_log_interval + 1 }
    end

    def test_clear_on_max_size
      ignore_same_log_interval = 10

      logger = Fluent::Log.new(
        ServerEngine::DaemonLogger.new(@log_device, log_level: ServerEngine::DaemonLogger::INFO),
        ignore_same_log_interval: ignore_same_log_interval,
      )

      # Output unique log at the same time.
      Fluent::Log::IGNORE_SAME_LOG_MAX_CACHE_SIZE.times do |i|
        logger.info "Test #{i}"
      end
      logger.info "Over max size!"

      # Can't reject old logs, so all cache should be cleared and only the newest should exist.
      assert { Thread.current[:last_same_log].size == 1 }
    end
  end

  def test_dup
    dl_opts = {}
    dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
    logdev = @log_device
    logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
    log1 = Fluent::Log.new(logger)
    log2 = log1.dup
    log1.level = Fluent::Log::LEVEL_DEBUG
    assert_equal(Fluent::Log::LEVEL_DEBUG, log1.level)
    assert_equal(Fluent::Log::LEVEL_TRACE, log2.level)
  end

  data(tty_color_off: [true, false], tty_color_on: [true, true], non_tty_color_on: [false, true])
  def test_dup_color(data)
    tty, color = data
    stub(@log_device).tty? { tty }
    log = Fluent::Log.new(ServerEngine::DaemonLogger.new(@log_device))
    log.enable_color(color)

    assert_equal(color, log.dup.enable_color?)
  end

  data(enabled: true, disabled: false)
  def test_dup_debug(debug)
    log = Fluent::Log.new(ServerEngine::DaemonLogger.new(@log_device))
    log.enable_debug(debug)
    logger = Fluent::PluginLogger.new(log.dup)

    label = caller_locations(0, 1).first.label
    line = __LINE__
    logger.info "message"
    logger.warn_backtrace(["frame"])

    info_location = debug ? "test/test_log.rb:#{line + 1}:#{label}: " : ""
    warn_location = debug ? "test/test_log.rb:#{line + 2}:#{label}: " : ""
    assert_equal(["#{@timestamp_str} [info]: #{info_location}message\n",
                  "  #{@timestamp_str} [warn]: #{warn_location}frame\n"], @log_device.logs)
  end

  def test_format_json
    logdev = @log_device
    logger = ServerEngine::DaemonLogger.new(logdev)
    log = Fluent::Log.new(logger)
    log.format = :json
    log.level = Fluent::Log::LEVEL_TRACE
    log.trace "trace log"
    log.debug "debug log"
    log.info "info log"
    log.warn "warn log"
    log.error "error log"
    log.fatal "fatal log"
    expected = [
      "#{@timestamp_str} [trace]: trace log\n",
      "#{@timestamp_str} [debug]: debug log\n",
      "#{@timestamp_str} [info]: info log\n",
      "#{@timestamp_str} [warn]: warn log\n",
      "#{@timestamp_str} [error]: error log\n",
      "#{@timestamp_str} [fatal]: fatal log\n"
    ]
    assert_equal(expected, log.out.logs.map { |l|
                   r = JSON.parse(l)
                   "#{r['time']} [#{r['level']}]: #{r['message']}\n"
                 })
  end

  def test_time_format
    logdev = @log_device
    logger = ServerEngine::DaemonLogger.new(logdev)
    log = Fluent::Log.new(logger)
    log.time_format = "%Y"
    log.level = Fluent::Log::LEVEL_TRACE
    log.trace "trace log"
    log.debug "debug log"
    log.info "info log"
    log.warn "warn log"
    log.error "error log"
    log.fatal "fatal log"
    timestamp_str = @timestamp.strftime("%Y")
    expected = [
      "#{timestamp_str} [trace]: trace log\n",
      "#{timestamp_str} [debug]: debug log\n",
      "#{timestamp_str} [info]: info log\n",
      "#{timestamp_str} [warn]: warn log\n",
      "#{timestamp_str} [error]: error log\n",
      "#{timestamp_str} [fatal]: fatal log\n"
    ]
    assert_equal(expected, log.out.logs)
  end

  def test_disable_events
    dl_opts = {}
    dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
    logdev = @log_device
    logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
    log = Fluent::Log.new(logger)
    log.enable_event(true)
    engine = log.instance_variable_get(:@engine)
    mock(engine).push_log_event(anything, anything, anything).once
    log.trace "trace log"
    log.disable_events(Thread.current)
    log.trace "trace log"
  end

  data(
    'binary string with UTF-8 bytes' => [['msg', { k: "caf\xC3\xA9".b }], { 'k' => 'café' }],
    'invalid UTF-8' => [['msg', { k: "a\xFFb" }], { 'k' => "a\uFFFDb" }],
    'nested values and keys' => [['msg', { k: [{ "k\xFF".b => "\xFF".b }] }], { 'k' => [{ "k\uFFFD" => "\uFFFD" }] }],
    'exception' => [['msg', { error: RuntimeError.new("a\xFFb".b) }], { 'error' => "#<RuntimeError: a\uFFFDb>" }],
    'message' => [["a\xFFb".b], { 'message' => "a\uFFFDb" }],
  )
  def test_event_has_only_valid_utf8_strings((args, expected))
    log = Fluent::Log.new(ServerEngine::DaemonLogger.new(@log_device))
    log.enable_event(true)
    records = []
    stub(log.instance_variable_get(:@engine)).push_log_event { |_tag, _time, record| records << record }

    log.warn(*args)

    assert_equal(1, records.size)
    assert_equal(expected, records.first.slice(*expected.keys))
    assert_nothing_raised { JSON.generate(records.first) }
  end

  data(
    'too deep nesting' => [150.times.inject("\xFF") { |value, _| [value] }],
    'encoding without a converter' => "+AOk-\xFF".dup.force_encoding(Encoding::UTF_7),
  )
  def test_log_is_written_when_event_conversion_fails(value)
    log = Fluent::Log.new(ServerEngine::DaemonLogger.new(@log_device))
    log.enable_event(true)
    records = []
    stub(log.instance_variable_get(:@engine)).push_log_event { |_tag, _time, record| records << record }

    log.warn 'msg', k: value

    assert_equal(1, log.out.logs.size)
    assert_equal([value], records.map { |record| record['k'] })
  end

  data(
    'binary string with UTF-8 bytes' => ["caf\xC3\xA9".b, 'café'],
    'invalid UTF-8' => ["a\xFFb", "a\uFFFDb"],
  )
  def test_json_format_writes_message_that_json_rejects((message, expected))
    log = Fluent::Log.new(ServerEngine::DaemonLogger.new(@log_device))
    log.format = :json

    log.warn(message)
    log.warn_backtrace([message])

    assert_equal([expected, expected], log.out.logs.map { |line| JSON.parse(line)['message'] })
  end

  def test_disable_events_forgets_only_finished_threads
    log = Fluent::Log.new(ServerEngine::DaemonLogger.new(@log_device))
    running = Thread.new { sleep }
    log.disable_events(running)
    log.disable_events(Thread.new {}.join)
    log.disable_events(Thread.current)

    assert_equal([running, Thread.current], log.instance_variable_get(:@threads_exclude_events))
  ensure
    running.kill
    running.join
  end

  def test_level_reload
    dl_opts = {}
    dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
    logdev = @log_device
    logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
    log = Fluent::Log.new(logger)
    assert_equal(ServerEngine::DaemonLogger::TRACE, logger.level)
    assert_equal(Fluent::Log::LEVEL_TRACE, log.level)
    # change daemon logger side level
    logger.level = ServerEngine::DaemonLogger::DEBUG
    assert_equal(ServerEngine::DaemonLogger::DEBUG, logger.level)
    # check fluentd log side level is also changed
    assert_equal(Fluent::Log::LEVEL_DEBUG, log.level)
  end

  DAY_SEC = 60 * 60 * 24
  data(
    rotate_daily_age: ['daily', 100000, DAY_SEC + 1],
    rotate_weekly_age: ['weekly', 100000, DAY_SEC * 7 + 1],
    rotate_monthly_age: ['monthly', 100000, DAY_SEC * 31 + 1],
    rotate_size: [1, 100, 0, '0'],
  )
  def test_log_with_logdevio(expected)
    with_timezone('utc') do
      @timestamp = Time.parse("2016-04-21 00:00:00 +0000")
      @timestamp_str = @timestamp.strftime("%Y-%m-%d %H:%M:%S %z")
      Timecop.freeze(@timestamp)

      rotate_age, rotate_size, travel_term = expected
      path = "#{@tmp_dir}/log-dev-io-#{rotate_size}-#{rotate_age}"

      logdev = Fluent::LogDeviceIO.new(path, shift_age: rotate_age, shift_size: rotate_size)
      logger = ServerEngine::DaemonLogger.new(logdev)
      log = Fluent::Log.new(logger)

      msg = 'a' * 101
      log.info msg
      assert_match msg, File.read(path)

      Timecop.freeze(@timestamp + travel_term)

      msg2 = 'b' * 101
      log.info msg2
      c = File.read(path)

      assert_match msg2, c
      assert_not_equal msg, c
    end
  end

  def test_log_rotates_specified_size_with_logdevio
    with_timezone('utc') do
      begin
        rotate_age = 2
        rotate_size = 100
        path = "#{@tmp_dir}/log-dev-io-#{rotate_size}-#{rotate_age}"
        path0 = path + '.0'
        path1 = path + '.1'

        logdev = Fluent::LogDeviceIO.new(path, shift_age: rotate_age, shift_size: rotate_size)
        logger = ServerEngine::DaemonLogger.new(logdev)
        log = Fluent::Log.new(logger)

        msg = 'a' * 101
        log.info msg
        assert_match msg, File.read(path)
        assert_true File.exist?(path)
        assert_true !File.exist?(path0)
        assert_true !File.exist?(path1)

        # create log.0
        msg2 = 'b' * 101
        log.info msg2
        c = File.read(path)
        c0 = File.read(path0)
        assert_match msg2, c
        assert_match msg, c0
        assert_true File.exist?(path)
        assert_true File.exist?(path0)
        assert_true !File.exist?(path1)

        # rotate
        msg3 = 'c' * 101
        log.info msg3
        c = File.read(path)
        c0 = File.read(path0)
        assert_match msg3, c
        assert_match msg2, c0
        assert_true File.exist?(path)
        assert_true File.exist?(path0)
        assert_true !File.exist?(path1)
      ensure
        logdev&.close
      end
    end
  end

  def test_log_can_be_read_by_another_handle_during_rotation
    path = "#{@tmp_dir}/log-dev-io-read-during-rotation"
    logdev = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)
    reader = Fluent::FileWrapper.open(path)

    logdev.write("a" * 101 + "\n")

    read_during_rotation = nil
    logdev.singleton_class.prepend(Module.new do
      define_method(:shift_log_age) do
        read_during_rotation = begin
                                 reader.read
                               rescue => e
                                 e
                               end
        super()
      end
    end)
    logdev.write("b\n")

    assert_true File.exist?(path + ".0")
    assert_kind_of String, read_during_rotation
    assert_true read_during_rotation.include?("a" * 101)
  ensure
    reader&.close
    logdev&.close
  end

  def test_log_rotation_holds_the_inter_process_lock
    if Fluent.windows? && Gem::Version.new(Logger::VERSION) < Gem::Version.new("1.6.3")
      omit "logger < 1.6.3 doesn't lock the log for rotation on Windows"
    end
    path = "#{@tmp_dir}/log-dev-io-lock-during-rotation"
    logdev = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)

    logdev.write("a" * 101 + "\n")

    locked_during_rotation = nil
    logdev.singleton_class.prepend(Module.new do
      define_method(:shift_log_age) do
        File.open(path, File::WRONLY | File::APPEND | File::SHARE_DELETE | File::BINARY) do |other|
          locked_during_rotation = !other.flock(File::LOCK_EX | File::LOCK_NB)
        end
        super()
      end
    end)
    logdev.write("b\n")

    assert_true File.exist?(path + ".0")
    assert_true locked_during_rotation
  ensure
    logdev&.close
  end

  def test_log_rotation_waits_for_the_inter_process_lock
    omit "LogDeviceIO polls LockFileEx only on Windows" unless Fluent.windows?
    if Gem::Version.new(Logger::VERSION) < Gem::Version.new("1.6.3")
      omit "logger < 1.6.3 doesn't lock the log for rotation on Windows"
    end
    path = "#{@tmp_dir}/log-dev-io-wait-for-lock"
    logdev = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)
    logdev.write("a" * 101 + "\n")

    File.open(path, File::WRONLY | File::APPEND | File::SHARE_DELETE | File::BINARY) do |other|
      other.flock(File::LOCK_EX)
      polls = 0
      # Release the lock when the rotation polls for it, instead of sleeping.
      logdev.define_singleton_method(:sleep) do |seconds|
        return super(seconds) unless caller_locations(1, 1).first.base_label == "lock_beyond_eof"
        polls += 1
        other.flock(File::LOCK_UN)
      end
      writer = Thread.new { logdev.write("b\n") }
      # A wait that doesn't poll blocks until the lock is released.
      unless writer.join(10)
        other.flock(File::LOCK_UN)
        writer.join
      end
      assert_equal 1, polls
    end

    assert_true File.exist?(path + ".0")
    assert_equal ["b\n"], File.readlines(path).reject { |line| line.start_with?("#") }
  ensure
    logdev&.close
  end

  def test_log_rotation_wait_can_be_interrupted
    omit "LogDeviceIO polls LockFileEx only on Windows" unless Fluent.windows?
    if Gem::Version.new(Logger::VERSION) < Gem::Version.new("1.6.3")
      omit "logger < 1.6.3 doesn't lock the log for rotation on Windows"
    end
    path = "#{@tmp_dir}/log-dev-io-interrupt-wait"
    logdev = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)
    logdev.write("a" * 101 + "\n")

    File.open(path, File::WRONLY | File::APPEND | File::SHARE_DELETE | File::BINARY) do |other|
      other.flock(File::LOCK_EX)
      polls = 0
      logdev.define_singleton_method(:sleep) do |seconds|
        polls += 1 if caller_locations(1, 1).first.base_label == "lock_beyond_eof"
        super(seconds)
      end
      # Release the lock after a while anyway, so that a wait that can't be interrupted fails instead of hanging.
      unlocker = Thread.new { sleep 3; other.flock(File::LOCK_UN) }
      begin
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        assert_raise(Timeout::Error) { Timeout.timeout(0.5) { logdev.write("b\n") } }
        assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 2
        assert_operator polls, :>, 0
      ensure
        unlocker.kill
        unlocker.join
      end
    end
  ensure
    logdev&.close
  end

  def test_log_rotated_by_another_logdevio_is_reopened
    if Fluent.windows? && Gem::Version.new(Logger::VERSION) < Gem::Version.new("1.6.3")
      omit "logger < 1.6.3 opens the log without File::SHARE_DELETE on Windows, so another device can't rename it"
    end
    path = "#{@tmp_dir}/log-dev-io-rotated-by-another"
    logdev1 = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)
    logdev2 = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)

    logdev1.write("a" * 101 + "\n")
    logdev1.write("b\n")
    # logdev2 still writes to the rotated file, which is over shift_size.
    logdev2.write("c\n")

    assert_false File.exist?(path + ".1")
    assert_true File.read(path + ".0").include?("a" * 101)
    assert_equal ["b\n", "c\n"], File.readlines(path).reject { |line| line.start_with?("#") }
  ensure
    logdev1&.close
    logdev2&.close
  end

  def test_log_moved_away_is_reopened_after_retry
    if Fluent.windows? && Gem::Version.new(Logger::VERSION) < Gem::Version.new("1.6.3")
      omit "logger < 1.6.3 opens the log without File::SHARE_DELETE on Windows, so it can't be moved"
    end
    path = "#{@tmp_dir}/log-dev-io-moved-away"
    logdev = Fluent::LogDeviceIO.new(path, shift_age: 5, shift_size: 100)
    logdev.write("a" * 101 + "\n")
    File.rename(path, path + ".moved")
    # Create the log file again while the rotation waits for it, instead of sleeping.
    logdev.define_singleton_method(:sleep) do |_seconds|
      File.write(path, "") unless File.exist?(path)
    end
    logdev.write("b\n")
    logdev.write("c\n")

    assert_false logdev.dev.closed?
    assert_equal ["b\n", "c\n"], File.readlines(path)
  ensure
    logdev&.close
  end

  def test_reopen
    path = Pathname(@tmp_dir) + "fluent.log"

    logdev = Fluent::LogDeviceIO.new(path.to_s)
    logger = ServerEngine::DaemonLogger.new(logdev)
    log = Fluent::Log.new(logger, path: path)

    message = "This is test message."

    log.info message
    log.reopen!
    log.info message

    assert { path.read.lines.count{ |line| line.include?(message) } == 2 }
    # Assert reopening the same file.
    # Especially, on Windows, the filepath is fixed for each process with rotate,
    # so we need to care about this.
    assert { path.parent.entries.size == 3 } # [".", "..", "fluent.log"]
  ensure
    logdev&.close
  end
end

class PluginLoggerTest < Test::Unit::TestCase
  def setup
    @log_device = Fluent::Test::DummyLogDevice.new
    @timestamp = Time.parse("2016-04-21 02:58:41 +0000")
    @timestamp_str = @timestamp.strftime("%Y-%m-%d %H:%M:%S %z")
    Timecop.freeze(@timestamp)
    dl_opts = {}
    dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
    logdev = @log_device
    logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
    @logger = Fluent::Log.new(logger)
  end

  def teardown
    @log_device.reset
    Timecop.return
    Thread.current[:last_repeated_stacktrace] = nil
  end

  def test_initialize
    log = Fluent::PluginLogger.new(@logger)
    logger = log.instance_variable_get(:@logger)
    assert_equal(logger, @logger)
  end

  def test_enable_color
    log = Fluent::PluginLogger.new(@logger)
    log.enable_color(true)
    assert_equal(true, log.enable_color?)
    assert_equal(true, @logger.enable_color?)
    log.enable_color(false)
    assert_equal(false, log.enable_color?)
    assert_equal(false, @logger.enable_color?)
    log.enable_color
    assert_equal(true, log.enable_color?)
    assert_equal(true, @logger.enable_color?)
  end

  sub_test_case "duplicate terminal logger with JSON format" do
    setup do
      stub(@log_device).tty? { true }
      @logger.format = :json
      @logger.enable_color(false)
      @log = Fluent::PluginLogger.new(@logger.dup)
    end

    def test_dup_color_disabled
      assert_equal(false, @log.enable_color?)
    end

    def test_dup_json_with_plugin_log_level
      @log.level = "warn"
      @log.info "filtered"
      @log.warn "message"

      assert_equal([["warn", "message"]], @log_device.logs.map { |line| JSON.parse(line).values_at("level", "message") })
      assert_equal(Fluent::Log::LEVEL_TRACE, @logger.level)
    end
  end

  def test_log_type_in_default
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_TRACE).once
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_DEBUG).once
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_INFO).once
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_WARN).once
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_ERROR).once
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_FATAL).once

    @logger.trace "trace log 1"
    @logger.debug "debug log 2"
    @logger.info  "info log 3"
    @logger.warn  "warn log 4"
    @logger.error "error log 5"
    @logger.fatal "fatal log 6"
  end

  def test_log_types
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_TRACE).once
    mock(@logger).caller_line(:supervisor, Time.now, 1, Fluent::Log::LEVEL_DEBUG).once
    mock(@logger).caller_line(:worker0, Time.now, 1, Fluent::Log::LEVEL_INFO).once
    mock(@logger).caller_line(:default, Time.now, 1, Fluent::Log::LEVEL_WARN).once
    mock(@logger).caller_line(:supervisor, Time.now, 1, Fluent::Log::LEVEL_ERROR).once
    mock(@logger).caller_line(:worker0, Time.now, 1, Fluent::Log::LEVEL_FATAL).once

    @logger.trace :default, "trace log 1"
    @logger.debug :supervisor, "debug log 2"
    @logger.info  :worker0, "info log 3"
    @logger.warn  :default, "warn log 4"
    @logger.error :supervisor, "error log 5"
    @logger.fatal :worker0, "fatal log 6"
  end

  sub_test_case "take over the parent logger" do
    def test_level
      log = Fluent::PluginLogger.new(@logger)
      assert_equal(log.level, @logger.level)
      log.level = "fatal"
      assert_equal(Fluent::Log::LEVEL_FATAL, log.level)
      assert_equal(Fluent::Log::LEVEL_TRACE, @logger.level)
    end

    def test_options
      parent_log = Fluent::Log.new(
        ServerEngine::DaemonLogger.new(
          @log_device,
          log_level: ServerEngine::DaemonLogger::INFO,
        ),
        suppress_repeated_stacktrace: true,
        ignore_repeated_log_interval: 10,
        ignore_same_log_interval: 10,
      )
      parent_log.force_stacktrace_level(Fluent::Log::LEVEL_INFO)

      log = Fluent::PluginLogger.new(parent_log)
      assert_equal(
        [
          true,
          Fluent::Log::LEVEL_INFO,
          10,
          10,
        ],
        [
          log.instance_variable_get(:@suppress_repeated_stacktrace),
          log.instance_variable_get(:@forced_stacktrace_level),
          log.instance_variable_get(:@ignore_repeated_log_interval),
          log.instance_variable_get(:@ignore_same_log_interval),
        ]
      )
    end
  end

  sub_test_case "supervisor process type" do
    setup do
      dl_opts = {}
      dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      @logger = Fluent::Log.new(logger, process_type: :supervisor)
    end

    test 'default type logs are shown    w/o worker id' do
      @logger.info "yaaay"
      @logger.info :default, "booo"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: booo\n") }
    end

    test 'supervisor type logs are shown w/o worker id' do
      @logger.info :supervisor, "yaaay"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end

    test 'worker0 type logs are not shown' do
      @logger.info :worker0, "yaaay"
      assert{ !@log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end
  end

  sub_test_case "worker0 process type" do
    setup do
      dl_opts = {}
      dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      @logger = Fluent::Log.new(logger, process_type: :worker0, worker_id: 10)
    end

    test 'default type logs are shown w/ worker id' do
      @logger.info "yaaay"
      @logger.info :default, "booo"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: #10 yaaay\n") }
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: #10 booo\n") }
    end

    test 'supervisor type logs are not shown' do
      @logger.info :supervisor, "yaaay"
      assert{ !@log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end

    test 'worker0 type logs are shown w/o worker id' do
      @logger.info :worker0, "yaaay"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end

    test 'plugin logger events include the worker id' do
      log = Fluent::PluginLogger.new(@logger)
      log.enable_event
      mock(Fluent::Engine).push_log_event('fluent.info', anything, {'worker_id' => 10, 'message' => 'yaaay'})
      log.info "yaaay"
    end

    test 'event defaults to the default log type' do
      @logger.enable_event
      mock(Fluent::Engine).push_log_event('fluent.info', anything, {'worker_id' => 10, 'message' => 'yaaay'})
      @logger.event(:info, ['yaaay'])
    end

    test 'log events preserve the supplied worker id attribute' do
      @logger.enable_event
      mock(Fluent::Engine).push_log_event('fluent.info', anything, {'worker_id' => nil, 'message' => 'yaaay worker_id=nil'})
      @logger.info "yaaay", worker_id: nil
    end

    test 'log events preserve the worker id in optional_attrs' do
      @logger.enable_event
      @logger.optional_attrs = { worker_id: 99 }
      mock(Fluent::Engine).push_log_event('fluent.info', anything, {worker_id: 99, 'message' => 'yaaay worker_id=99'})
      @logger.info "yaaay"
    end
  end

  sub_test_case "workers process type" do
    setup do
      dl_opts = {}
      dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      @logger = Fluent::Log.new(logger, process_type: :workers, worker_id: 7)
    end

    test 'default type logs are shown w/ worker id' do
      @logger.info "yaaay"
      @logger.info :default, "booo"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: #7 yaaay\n") }
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: #7 booo\n") }
    end

    test 'supervisor type logs are not shown' do
      @logger.info :supervisor, "yaaay"
      assert{ !@log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end

    test 'worker0 type logs are not shown' do
      @logger.info :worker0, "yaaay"
      assert{ !@log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end
  end

  sub_test_case "standalone process type" do
    setup do
      dl_opts = {}
      dl_opts[:log_level] = ServerEngine::DaemonLogger::TRACE
      logdev = @log_device
      logger = ServerEngine::DaemonLogger.new(logdev, dl_opts)
      @logger = Fluent::Log.new(logger, process_type: :standalone, worker_id: 0)
    end

    test 'default type logs are shown w/o worker id' do
      @logger.info "yaaay"
      @logger.info :default, "booo"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: booo\n") }
    end

    test 'supervisor type logs are shown w/o worker id' do
      @logger.info :supervisor, "yaaay"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end

    test 'worker0 type logs are shown w/o worker id' do
      @logger.info :worker0, "yaaay"
      assert{ @log_device.logs.include?("#{@timestamp_str} [info]: yaaay\n") }
    end
  end

  sub_test_case "worker id in log events" do
    data(
      'worker0 default' => [:worker0, :default, {'worker_id' => 0, 'message' => 'yaaay'}],
      'worker0 worker0' => [:worker0, :worker0, {'message' => 'yaaay'}],
      'workers default' => [:workers, :default, {'worker_id' => 7, 'message' => 'yaaay'}],
      'standalone default' => [:standalone, :default, {'message' => 'yaaay'}],
      'standalone worker0' => [:standalone, :worker0, {'message' => 'yaaay'}],
      'standalone supervisor' => [:standalone, :supervisor, {'message' => 'yaaay'}],
    )
    test 'emits log event records according to the process and log type' do |(process_type, type, record)|
      logger = ServerEngine::DaemonLogger.new(@log_device, log_level: ServerEngine::DaemonLogger::TRACE)
      log = Fluent::Log.new(logger, process_type: process_type, worker_id: process_type == :workers ? 7 : 0)
      log.enable_event

      [:trace, :debug, :info, :warn, :error, :fatal].each do |level|
        mock(Fluent::Engine).push_log_event("fluent.#{level}", anything, record)
        log.public_send(level, type, 'yaaay')
      end
    end
  end

  sub_test_case "delegators" do
    def setup
      super
      @log = Fluent::PluginLogger.new(@logger)
    end

    def test_enable_debug
      mock(@logger).enable_debug
      @log.enable_debug
    end

    def test_enable_event
      mock(@logger).enable_event
      @log.enable_event
    end

    def test_disable_events
      mock(@logger).disable_events(Thread.current)
      @log.disable_events(Thread.current)
    end

    def test_event
      mock(@logger).event(Fluent::Log::LEVEL_TRACE, { key: "value" })
      @log.event(Fluent::Log::LEVEL_TRACE, { key: "value" })
    end

    def test_caller_line
      mock(@logger).caller_line(Time.now, 1, Fluent::Log::LEVEL_TRACE)
      @log.caller_line(Time.now, 1, Fluent::Log::LEVEL_TRACE)
    end

    def test_puts
      mock(@logger).puts("log")
      @log.puts("log")
    end

    def test_write
      mock(@logger).write("log")
      @log.write("log")
    end

    def test_write_alias
      assert(@log.respond_to?(:<<))
      mock(@log.out).write("log")
      @log << "log"
    end

    def test_out
      assert_equal(@log.out, @logger.out)
      @log.out = Object.new
      assert_equal(@log.out, @logger.out)
    end

    def test_optional_header
      assert_equal(@log.optional_header, @logger.optional_header)
      @log.optional_header = "optional_header"
      assert_equal(@log.optional_header, @logger.optional_header)
    end

    def test_optional_attrs
      assert_equal(@log.optional_attrs, @logger.optional_attrs)
      @log.optional_attrs = "optional_attrs"
      assert_equal(@log.optional_attrs, @logger.optional_attrs)
    end
  end

  sub_test_case "partially delegated" do
    def setup
      super
      @log = Fluent::PluginLogger.new(@logger)
    end

    data(
      text: [:text, "2016-04-21 02:58:41 +0000 [info]: yaaay\n"],
      json: [:json, %Q({"time":"2016-04-21 02:58:41 +0000","level":"info","message":"yaaay"}\n)],
    )
    def test_format(data)
      fmt, expected_log_line = data
      with_timezone('utc') {
        @log.format = fmt
        @log.info "yaaay"
      }
      assert{ @log_device.logs.include? expected_log_line }
    end

    data(
      text: [:text, "2016 [info]: yaaay\n"],
      json: [:json, %Q({"time":"2016","level":"info","message":"yaaay"}\n)],
    )
    def test_time_format(data)
      fmt, expected_log_line = data
      @log.format = fmt
      @log.time_format = "%Y"
      @log.info "yaaay"
      assert{ @log_device.logs.include? expected_log_line }
    end
  end
end

class PluginLoggerMixinTest < Test::Unit::TestCase
  class DummyPlugin < Fluent::Plugin::Input
  end

  def create_driver(conf)
    Fluent::Test::Driver::Input.new(DummyPlugin).configure(conf)
  end

  def setup
    Fluent::Test.setup
  end

  def test_default_log
    plugin = DummyPlugin.new
    log = plugin.log
    assert_equal($log, log)
  end

  def test_log_level
    d = create_driver(%[log_level fatal])
    log = d.instance.log
    assert_not_equal($log.level, log.level)
    assert_equal(Fluent::Log::LEVEL_FATAL, log.level)
  end

  def test_optional_header
    d = create_driver(%[@id myplugin])
    log = d.instance.log
    assert_equal("[myplugin] ", log.optional_header)
    assert_equal({}, log.optional_attrs)
  end

  def test_start
    plugin = DummyPlugin.new
    mock(plugin.log).should_receive(:reset).never
    plugin.start
  end

  def test_terminate
    plugin = DummyPlugin.new
    mock(plugin.log).reset
    plugin.terminate
  end

  sub_test_case "take over the parent logger" do
    def setup
      super

      begin
        saved_global_logger = $log
        $log = Fluent::Log.new(
          ServerEngine::DaemonLogger.new(
            Fluent::Test::DummyLogDevice.new,
            log_level: ServerEngine::DaemonLogger::INFO,
          ),
          suppress_repeated_stacktrace: true,
          ignore_repeated_log_interval: 10,
          ignore_same_log_interval: 10,
        )
        $log.force_stacktrace_level(Fluent::Log::LEVEL_INFO)
        yield
      ensure
        $log = saved_global_logger
      end
    end

    def test_options
      plugin = DummyPlugin.new
      plugin.configure(Fluent::Config::Element.new("input", "", {"@id" => "foo"}, []))

      assert_equal(
        [
          true,
          Fluent::Log::LEVEL_INFO,
          10,
          10,
        ],
        [
          plugin.log.instance_variable_get(:@suppress_repeated_stacktrace),
          plugin.log.instance_variable_get(:@forced_stacktrace_level),
          plugin.log.instance_variable_get(:@ignore_repeated_log_interval),
          plugin.log.instance_variable_get(:@ignore_same_log_interval),
        ]
      )
    end
  end
end

class LogDeviceIOTest < Test::Unit::TestCase
  test 'flush' do
    io = StringIO.new
    logdev = Fluent::LogDeviceIO.new(io)
    assert_equal io, logdev.flush

    io.instance_eval { undef :flush }
    logdev = Fluent::LogDeviceIO.new(io)
    assert_raise NoMethodError do
      logdev.flush
    end
  end

  test 'tty?' do
    io = StringIO.new
    logdev = Fluent::LogDeviceIO.new(io)
    assert_equal io.tty?, logdev.tty?

    io.instance_eval { undef :tty? }
    logdev = Fluent::LogDeviceIO.new(io)
    assert_raise NoMethodError do
      logdev.tty?
    end
  end

  test 'sync=' do
    io = StringIO.new
    logdev = Fluent::LogDeviceIO.new(io)
    assert_true logdev.sync = true

    io.instance_eval { undef :sync= }
    logdev = Fluent::LogDeviceIO.new(io)
    assert_raise NoMethodError do
      logdev.sync = true
    end
  end
end
