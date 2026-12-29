require_relative '../helper'

# require 'fluent/command/fluentd'
# don't require it... it runs immediately

require 'fileutils'
require 'timeout'
require 'securerandom'
require 'fluent/file_wrapper'

class TestFluentdCommand < ::Test::Unit::TestCase
  SUPERVISOR_PID_PATTERN = /starting fluentd-[.0-9]+ pid=(\d+)/
  WORKER_PID_PATTERN = /starting fluentd worker pid=(\d+) /

  def tmp_dir
    File.join(File.dirname(__FILE__), "..", "tmp", "command" "fluentd#{ENV['TEST_ENV_NUMBER']}", SecureRandom.hex(10))
  end

  setup do
    @tmp_dir = tmp_dir
    FileUtils.mkdir_p(@tmp_dir)
    @supervisor_pid = nil
    @worker_pids = []
    ENV["TEST_RUBY_PATH"] = nil
  end

  teardown do
    begin
      FileUtils.rm_rf(@tmp_dir)
    rescue Errno::EACCES
      # It may occur on Windows because of delete pending state due to delayed GC.
      # Ruby 3.2 or later doesn't ignore Errno::EACCES:
      # https://github.com/ruby/ruby/commit/983115cf3c8f75b1afbe3274f02c1529e1ce3a81
    end
  end

  def process_exist?(pid)
    begin
      r = Process.waitpid(pid, Process::WNOHANG)
      return true if r.nil?
      false
    rescue SystemCallError
      false
    end
  end

  def create_conf_file(name, content, ext_enc = 'utf-8')
    conf_path = File.join(@tmp_dir, name)
    Fluent::FileWrapper.open(conf_path, "w:#{ext_enc}:utf-8") do |file|
      file.write content
    end
    conf_path
  end

  def create_plugin_file(name, content)
    file_path = File.join(@tmp_dir, 'plugin', name)
    FileUtils.mkdir_p(File.dirname(file_path))
    Fluent::FileWrapper.open(file_path, 'w') do |file|
      file.write content
    end
    file_path
  end

  def create_cmdline(conf_path, *fluentd_options)
    if Fluent.windows?
      cmd_path = File.expand_path(File.dirname(__FILE__) + "../../../bin/fluentd")
      ["bundle", "exec", ServerEngine.ruby_bin_path, cmd_path, "-c", conf_path, *fluentd_options]
    else
      cmd_path = File.expand_path(File.dirname(__FILE__) + "../../../bin/fluentd")
      ["bundle", "exec", cmd_path, "-c", conf_path, *fluentd_options]
    end
  end

  def process_kill(pid)
    if Fluent.windows?
      Process.kill(:KILL, pid) rescue nil
      return
    end

    begin
      Process.kill(:TERM, pid) rescue nil
      Timeout.timeout(10){ sleep 0.1 while process_exist?(pid) }
    rescue Timeout::Error
      Process.kill(:KILL, pid) rescue nil
    end
  end

  def execute_command(cmdline, chdir=@tmp_dir, env = {})
    null_stream = Fluent::FileWrapper.open(File::NULL, 'w')
    gemfile_path = File.expand_path(File.dirname(__FILE__) + "../../../Gemfile")

    env = { "BUNDLE_GEMFILE" => gemfile_path }.merge(env)
    cmdname = cmdline.shift
    arg0 = "testing-fluentd"
    # p(here: "executing process", env: env, cmdname: cmdname, arg0: arg0, args: cmdline)
    IO.popen(env, [[cmdname, arg0], *cmdline], chdir: chdir, err: [:child, :out]) do |io|
      pid = io.pid
      begin
        yield pid, io
        # p(here: "execute command", pid: pid, worker_pids: @worker_pids)
      ensure
        process_kill(pid)
        if @supervisor_pid
          process_kill(@supervisor_pid)
        end
        @worker_pids.each do |cpid|
          process_kill(cpid)
        end
        # p(here: "execute command", pid: pid, exist: process_exist?(pid), worker_pids: @worker_pids, exists: @worker_pids.map{|i| process_exist?(i) })
        Timeout.timeout(10){ sleep 0.1 while process_exist?(pid) }
      end
    end
  ensure
    null_stream.close rescue nil
  end

  def eager_read(io)
    buf = +''

    loop do
      b = io.read_nonblock(1024, nil, exception: false)
      if b == :wait_readable || b.nil?
        return buf
      end
      buf << b
    end
  end

  # ATTENTION: This stops taking logs when all `pattern_list` match or timeout,
  # so `patterns_not_match` can test only logs up to that point.
  # You can pass a block to assert something after log matching.
  def assert_log_matches(cmdline, *pattern_list, patterns_not_match: [], timeout: 20, env: {})
    matched = false
    matched_wrongly = false
    error_msg_match = ""
    stdio_buf = ""
    succeeded_block = true
    error_msg_block = ""
    begin
      execute_command(cmdline, @tmp_dir, env) do |pid, stdout|
        begin
          waiting(timeout) do
            loop do
              readables, _, _ = IO.select([stdout], nil, nil, 1)
              next unless readables
              break if readables.first.eof?

              buf = eager_read(readables.first)
              # puts buf
              stdio_buf << buf
              lines = stdio_buf.split("\n")
              if pattern_list.all?{|ptn| lines.any?{|line| ptn.is_a?(Regexp) ? ptn.match(line) : line.include?(ptn) } }
                matched = true
              end

              if Fluent.windows?
                # https://github.com/fluent/fluentd/issues/4095
                # On Windows, the initial process is different from the supervisor process,
                # so we need to wait until `SUPERVISOR_PID_PATTERN` appears in the logs to get the pid.
                # (Worker processes will be killed by the supervisor process, so we don't need it-)
                break if matched && SUPERVISOR_PID_PATTERN =~ stdio_buf
              else
                # On Non-Windows, the initial process is the supervisor process,
                # so we don't need to wait `SUPERVISOR_PID_PATTERN`.
                break if matched
              end
            end
          end

          begin
            yield if block_given?
          rescue => e
            succeeded_block = false
            error_msg_block = "failed block execution after matching: #{e}"
          end
        ensure
          if SUPERVISOR_PID_PATTERN =~ stdio_buf
            @supervisor_pid = $1.to_i
          end
          stdio_buf.scan(WORKER_PID_PATTERN) do |worker_pid|
            @worker_pids << worker_pid.first.to_i
          end
        end
      end
    rescue Timeout::Error
      error_msg_match = "execution timeout"
      # https://github.com/fluent/fluentd/issues/4095
      # On Windows, timeout without `@supervisor_pid` means that the test is invalid,
      # since the supervisor process will survive without being killed correctly.
      flunk("Invalid test: The pid of supervisor could not be taken, which is necessary on Windows.") if Fluent.windows? && @supervisor_pid.nil?
    rescue => e
      error_msg_match = "unexpected error in launching fluentd: #{e.inspect}"
    else
      error_msg_match = "log doesn't match" unless matched
    end

    if patterns_not_match.empty?
      error_msg_match = build_message(error_msg_match,
                                       "<?>\nwas expected to include:\n<?>",
                                       stdio_buf, pattern_list)
    else
      lines = stdio_buf.split("\n")
      patterns_not_match.each do |ptn|
        matched_wrongly = if ptn.is_a? Regexp
                            lines.any?{|line| ptn.match(line) }
                          else
                            lines.any?{|line| line.include?(ptn) }
                          end
        if matched_wrongly
          error_msg_match << "\n" unless error_msg_match.empty?
          error_msg_match << "pattern exists in logs wrongly: #{ptn}"
        end
      end
      error_msg_match = build_message(error_msg_match,
                                       "<?>\nwas expected to include:\n<?>\nand not include:\n<?>",
                                       stdio_buf, pattern_list, patterns_not_match)
    end

    assert matched && !matched_wrongly, error_msg_match
    assert succeeded_block, error_msg_block if block_given?
  end

  def assert_fluentd_fails_to_start(cmdline, *pattern_list, timeout: 20)
    # empty_list.all?{ ... } is always true
    matched = false
    running = false
    assert_error_msg = "failed to start correctly"
    stdio_buf = ""
    begin
      execute_command(cmdline) do |pid, stdout|
        begin
          waiting(timeout) do
            until running
              readables, _, _ = IO.select([stdout], nil, nil, 1)
              next unless readables
              break if readables.first.eof?

              stdio_buf << eager_read(readables.first)
              lines = stdio_buf.split("\n")
              if lines.any?{|line| line.include?("fluentd worker is now running") }
                running = true
              end
              if pattern_list.all?{|ptn| lines.any?{|line| ptn.is_a?(Regexp) ? ptn.match(line) : line.include?(ptn) } }
                matched = true
              end
            end
          end
        ensure
          if SUPERVISOR_PID_PATTERN =~ stdio_buf
            @supervisor_pid = $1.to_i
          end
          stdio_buf.scan(WORKER_PID_PATTERN) do |worker_pid|
            @worker_pids << worker_pid.first.to_i
          end
        end
      end
    rescue Timeout::Error
      assert_error_msg = "execution timeout with command out:\n" + stdio_buf
      # https://github.com/fluent/fluentd/issues/4095
      # On Windows, timeout without `@supervisor_pid` means that the test is invalid,
      # since the supervisor process will survive without being killed correctly.
      flunk("Invalid test: The pid of supervisor could not be taken, which is necessary on Windows.") if Fluent.windows? && @supervisor_pid.nil?
    rescue => e
      assert_error_msg = "unexpected error in launching fluentd: #{e.inspect}\n" + stdio_buf
      assert false, assert_error_msg
    end
    assert !running, "fluentd started to run incorrectly:\n" + stdio_buf
    unless matched
      assert_error_msg = "fluentd failed to start, without specified regular expressions:\n" + stdio_buf
    end
    assert matched, assert_error_msg
  end

  sub_test_case 'with valid configuration' do
    test 'runs successfully' do
      conf = <<CONF
<source>
  @type dummy
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('valid.conf', conf)
      assert File.exist?(conf_path)

      assert_log_matches(create_cmdline(conf_path), "fluentd worker is now running", 'worker=0')
    end
  end

  sub_test_case 'with invalid --log-rotate-age' do
    test 'shows the valid values' do
      conf_path = create_conf_file('empty.conf', "")
      assert File.exist?(conf_path)

      assert_fluentd_fails_to_start(
        create_cmdline(conf_path, '--log-rotate-age', 'foo'),
        'error: log-rotate-age should be daily, weekly, monthly or a number',
      )
    end
  end

  data("short" => ["-d", "worker.pid"],
       "attached" => ["-dworker.pid"],
       "long" => ["--daemon", "worker.pid"],
       "equals" => ["--daemon=worker.pid"],
       "abbreviated" => ["--daem", "worker.pid"],
       "grouped" => ["-vdworker.pid"])
  test "daemon option forms without a supervisor" do |options|
    conf_path = create_conf_file("daemon.conf", "")
    # Capture the spawn fallback arguments without starting a daemon.
    probe = create_plugin_file("daemon_probe.rb", <<~'RUBY')
      require 'fluent/daemonizer'
      class Fluent::Daemonizer
        def self.daemonize(pid_path, args)
          puts "daemon: #{pid_path}, worker: #{args.inspect}"
        end
      end
    RUBY
    common = ["--no-supervisor", "-r", probe]
    expected = ["-c", conf_path, *common]
    expected << "-v" if options.first == "-vdworker.pid"
    expected << "--suppress-config-dump"
    cmdline = create_cmdline(conf_path, *common, *options, "--suppress-config-dump")
    assert_log_matches(cmdline, "daemon: worker.pid, worker: #{expected.inspect}")
  end

  sub_test_case 'with --conf-encoding' do
    test 'runs successfully' do
      conf = <<CONF
# テスト
<source>
  @type dummy
  tag dummy
  dummy {"message": "yay!"}
</source>
<match dummy>
  @type null
</match>
CONF
      conf_path = create_conf_file('shift_jis.conf', conf, 'shift_jis')
      assert_log_matches(create_cmdline(conf_path, '--conf-encoding', 'shift_jis'), "fluentd worker is now running", 'worker=0')
    end

    test 'failed to run by invalid encoding' do
      conf = <<CONF
# テスト
<source>
  @type dummy
  tag dummy
  dummy {"message": "yay!"}
</source>
<match dummy>
  @type null
</match>
CONF
      conf_path = create_conf_file('shift_jis.conf', conf, 'shift_jis')
      assert_fluentd_fails_to_start(create_cmdline(conf_path), "invalid byte sequence in UTF-8")
    end
  end

  sub_test_case 'with system configuration about root directory' do
    setup do
      @root_path = File.join(@tmp_dir, "rootpath")
      FileUtils.rm_rf(@root_path)
      @conf = <<CONF
<system>
  root_dir #{@root_path}
</system>
<source>
  @type dummy
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
    end

    test 'use the specified existing directory as root' do
      FileUtils.mkdir_p(@root_path)
      conf_path = create_conf_file('existing_root_dir.conf', @conf)
      assert Dir.exist?(@root_path)

      assert_log_matches(create_cmdline(conf_path), "fluentd worker is now running", 'worker=0')
    end

    test 'creates the specified root directory if missing' do
      conf_path = create_conf_file('missing_root_dir.conf', @conf)
      assert_false Dir.exist?(@root_path)

      assert_log_matches(create_cmdline(conf_path), "fluentd worker is now running", 'worker=0')
      assert Dir.exist?(@root_path)
    end

    test 'fails to launch fluentd if specified root path is invalid path for directory' do
      Fluent::FileWrapper.open(@root_path, 'w') do |_|
        # create file and close it
      end
      conf_path = create_conf_file('existing_root_dir.conf', @conf)

      assert_fluentd_fails_to_start(
        create_cmdline(conf_path),
        "non directory entry exists:#{@root_path}",
      )
    end
  end

  sub_test_case 'configured to route log events to plugins' do
    setup do
      @basic_conf = <<CONF
<source>
  @type dummy
  @id dummy
  tag dummy
  dummy {"message": "yay!"}
</source>
<match dummy>
  @type null
  @id   blackhole
</match>
CONF
    end

    test 'by top level <match fluent.*> section' do
      conf = @basic_conf + <<CONF
<match fluent.**>
  @type stdout
</match>
CONF
      conf_path = create_conf_file('logevent_1.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path),
        "fluentd worker is now running",
        'fluent.info: {"worker":0,"worker_id":0,"message":"fluentd worker is now running worker=0"}',
        "define <match fluent.**> to capture fluentd logs in top level is deprecated. Use <label @FLUENT_LOG> instead",
        patterns_not_match: ['[warn]: some tags for log events are not defined in top level (to be ignored) tags=["fluent.trace", "fluent.debug"]'],
      )
    end

    test 'by top level <match> section with warning for missing log levels (and warnings for each log event records)' do
      conf = @basic_conf + <<CONF
<match fluent.warn fluent.error fluent.fatal>
  @type stdout
</match>
CONF
      conf_path = create_conf_file('logevent_2.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path),
        "fluentd worker is now running",
        '[warn]: #0 match for some tags of log events are not defined in top level (to be ignored) tags=["fluent.trace", "fluent.debug", "fluent.info"]',
        "define <match fluent.warn>, <match fluent.error>, <match fluent.fatal> to capture fluentd logs in top level is deprecated. Use <label @FLUENT_LOG> instead",
        '[warn]: #0 no patterns matched tag="fluent.info"',
      )
    end

    test 'by <label @FLUENT_LOG> section' do
      conf = @basic_conf + <<CONF
<label @FLUENT_LOG>
  <match **>
    @type stdout
  </match>
</label>
CONF
      conf_path = create_conf_file('logevent_3.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path),
        "fluentd worker is now running",
        'fluent.info: {"worker":0,"worker_id":0,"message":"fluentd worker is now running worker=0"}',
        patterns_not_match: ['[warn]: some tags for log events are not defined in @FLUENT_LOG label (to be ignored)'],
      )
    end

    test 'by <label> section with warning for missing log levels' do
      conf = @basic_conf + <<CONF
<label @FLUENT_LOG>
  <match fluent.{trace,debug}>
    @type null
  </match>
  <match fluent.warn fluent.error>
    @type stdout
  </match>
</label>
CONF
      conf_path = create_conf_file('logevent_4.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path),
        "fluentd worker is now running",
        '[warn]: #0 match for some tags of log events are not defined in @FLUENT_LOG label (to be ignored) tags=["fluent.info", "fluent.fatal"]',
        patterns_not_match: ['[warn]: no patterns matched tag="fluent.info"'],
      )
    end
  end

  sub_test_case 'configured to suppress configuration dump' do
    setup do
      @basic_conf = <<CONF
<source>
  @type dummy
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
    end

    test 'configured by system config' do
      conf = <<SYSTEM + @basic_conf
<system>
  suppress_config_dump
</system>
SYSTEM
      conf_path = create_conf_file('suppress_conf_dump_1.conf', conf)
      assert_log_matches(create_cmdline(conf_path), "fluentd worker is now running", patterns_not_match: ["tag dummy"])
    end

    test 'configured by command line option' do
      conf_path = create_conf_file('suppress_conf_dump_2.conf', @basic_conf)
      assert_log_matches(create_cmdline(conf_path, '--suppress-config-dump'), "fluentd worker is now running", patterns_not_match: ["tag dummy"])
    end

    test 'configured as false by system config, but overridden as true by command line option' do
      conf = <<SYSTEM + @basic_conf
<system>
  suppress_config_dump false
</system>
SYSTEM
      conf_path = create_conf_file('suppress_conf_dump_3.conf', conf)
      assert_log_matches(create_cmdline(conf_path, '--suppress-config-dump'), "fluentd worker is now running", patterns_not_match: ["tag dummy"])
    end
  end

  sub_test_case 'configuration with wrong plugin type' do
    test 'failed to start' do
      conf = <<CONF
<source>
  @type
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('type_missing.conf', conf)
      assert File.exist?(conf_path)

      assert_fluentd_fails_to_start(
        create_cmdline(conf_path),
        "config error",
        "error=\"Unknown input plugin ''. Run 'gem search -rd fluent-plugin' to find plugins",
      )
    end
  end

  sub_test_case 'configuration to load plugin file with syntax error' do
    test 'failed to start' do
      script =  "require 'fluent/plugin/input'\n"
      script << "module Fluent::Plugin\n"
      script << "  class BuggyInput < Input\n"
      script << "    Fluent::Plugin.register_input('buggy', self)\n"
      script << "  end\n"
      plugin_path = create_plugin_file('in_buggy.rb', script)

      conf = <<CONF
<source>
  @type buggy
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('buggy_plugin.conf', conf)
      assert File.exist?(conf_path)

      assert_fluentd_fails_to_start(
        create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
        /\[error\]: .+in_buggy.rb:\d+: syntax error/
      )
    end
  end

  sub_test_case 'configuration to load plugin which raises unrecoverable error in #start' do
    test 'failed to start' do
      script =  "require 'fluent/plugin/input'\n"
      script << "require 'fluent/error'\n"
      script << "module Fluent::Plugin\n"
      script << "  class CrashingInput < Input\n"
      script << "    Fluent::Plugin.register_input('crashing', self)\n"
      script << "    def start\n"
      script << "      raise Fluent::UnrecoverableError"
      script << "    end\n"
      script << "  end\n"
      script << "end\n"
      plugin_path = create_plugin_file('in_crashing.rb', script)

      conf = <<CONF
<source>
  @type crashing
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('crashing_plugin.conf', conf)
      assert File.exist?(conf_path)

      assert_fluentd_fails_to_start(
        create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
        'unexpected error error_class=Fluent::UnrecoverableError error="an unrecoverable error occurs in Fluentd process"',
      )
    end
  end

  sub_test_case 'configured to run 2 workers' do
    setup do
      @root_path = File.join(@tmp_dir, "rootpath")
      FileUtils.rm_rf(@root_path)
      FileUtils.mkdir_p(@root_path)
    end

    test 'success to start the number of workers specified in configuration' do
      conf = <<'CONF'
<system>
  workers 2
  root_dir #{@root_path}
</system>
<source>
  @type dummy
  @id "dummy#{worker_id}" # check worker_id works or not with actual command
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('workers1.conf', conf)
      assert Dir.exist?(@root_path)

      assert_log_matches(
        create_cmdline(conf_path),
        "#0 fluentd worker is now running worker=0",
        "#1 fluentd worker is now running worker=1"
      )
    end

    sub_test_case "YAML config format" do
      test 'success to start the number of workers specified in configuration' do
        conf = <<'CONF'
        system:
          workers: 2
          root_dir: "#{@root_path}"
        config:
          - source:
              $type: dummy
              $id: !fluent/s "dummy.#{worker_id}" # check worker_id works or not with actual command
              $label: '@dummydata'
              tag: dummy
              dummy: !fluent/json {"message": !fluent/s "yay from #{hostname}!"}

          - label:
              $name: '@dummydata'
              config:
               - match:
                  $tag: dummy
                  $type: "null"
                  $id: blackhole
CONF
        conf_path = create_conf_file('workers1.yaml', conf)
        assert Dir.exist?(@root_path)

        assert_log_matches(
          create_cmdline(conf_path),
          "#0 fluentd worker is now running worker=0",
          "#1 fluentd worker is now running worker=1"
        )
      end
    end

    test 'success to start the number of workers specified by command line option' do
      conf = <<CONF
<system>
  root_dir #{@root_path}
</system>
<source>
  @type dummy
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('workers2.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path, '--workers', '2'),
        "#0 fluentd worker is now running worker=0",
        "#1 fluentd worker is now running worker=1"
      )
    end

    test 'failed to start workers when configured plugins do not support multi worker configuration' do
      script =  "require 'fluent/plugin/input'\n"
      script << "module Fluent::Plugin\n"
      script << "  class SingleInput < Input\n"
      script << "    Fluent::Plugin.register_input('single', self)\n"
      script << "    def multi_workers_ready?\n"
      script << "      false\n"
      script << "    end\n"
      script << "  end\n"
      script << "end\n"
      plugin_path = create_plugin_file('in_single.rb', script)

      conf = <<CONF
<system>
  workers 2
</system>
<source>
  @type single
  @id single
  @label @dummydata
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('workers_invalid1.conf', conf)
      assert_fluentd_fails_to_start(
        create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
        "Plugin 'single' does not support multi workers configuration (Fluent::Plugin::SingleInput)",
      )
    end

    test 'failed to start workers when file buffer is configured in non-workers way' do
      conf = <<CONF
<system>
  workers 2
</system>
<source>
  @type dummy
  tag dummy
  @id single
  @label @dummydata
</source>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
    <buffer>
      @type file
      path #{File.join(@root_path, "buf", "file.*.log")}
    </buffer>
  </match>
</label>
CONF
      conf_path = create_conf_file('workers_invalid2.conf', conf)
      assert_fluentd_fails_to_start(
        create_cmdline(conf_path),
        "[blackhole] file buffer with multi workers should be configured to use directory 'path', or system root_dir and plugin id",
        "config error file=\"#{conf_path}\" error_class=Fluent::ConfigError error=\"Plugin 'file' does not support multi workers configuration (Fluent::Plugin::FileBuffer)\"",
      )
    end

    test 'failed to start workers when configured plugins as children of MultiOutput do not support multi worker configuration' do
      script = <<-EOC
require 'fluent/plugin/output'
module Fluent::Plugin
  class SingleOutput < Output
    Fluent::Plugin.register_output('single', self)
    def multi_workers_ready?
      false
    end
    def write(chunk)
    end
  end
end
EOC
      plugin_path = create_plugin_file('out_single.rb', script)

      conf = <<CONF
<system>
  workers 2
</system>
<source>
  @type dummy
  tag dummy
  @id single
  @label @dummydata
</source>
<label @dummydata>
  <match dummy>
    @type copy
    <store>
      @type single
    </store>
    <store>
      @type single
    </store>
  </match>
</label>
CONF
      conf_path = create_conf_file('workers_invalid3.conf', conf)
      assert_fluentd_fails_to_start(
        create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
        "Plugin 'single' does not support multi workers configuration (Fluent::Plugin::SingleOutput)",
      )
    end

    test 'success to start a worker2 with worker specific configuration' do
      conf = <<CONF
<system>
  root_dir #{@root_path}
  dir_permission 0744
</system>
CONF
      conf_path = create_conf_file('worker_section0.conf', conf)

      FileUtils.rm_rf(@root_path) rescue nil

      assert_path_not_exist(@root_path)
      assert_log_matches(create_cmdline(conf_path), 'spawn command to main') # any message is ok
      assert_path_exist(@root_path)
      if Fluent.windows?
        # In Windows, dir permission is always 755.
        assert_equal '755', File.stat(@root_path).mode.to_s(8)[-3, 3]
      else
        assert_equal '744', File.stat(@root_path).mode.to_s(8)[-3, 3]
      end
    end

    test 'success to start a worker with worker specific configuration' do
      conf = <<CONF
<system>
  workers 2
  root_dir #{@root_path}
</system>
<source>
  @type dummy
  @id dummy
  @label @dummydata
  tag dummy
  dummy {"message": "yay!"}
</source>
<worker 1>
  <source>
    @type dummy
    @id dummy_in_worker
    @label @dummydata
    tag dummy
    dummy {"message": "yay!"}
  </source>
</worker>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('worker_section0.conf', conf)
      assert Dir.exist?(@root_path)

      assert_log_matches(
        create_cmdline(conf_path),
        "#0 fluentd worker is now running worker=0",
        "#1 fluentd worker is now running worker=1",
        /(?!#\d) adding source type="dummy"/,
        '#1 adding source type="dummy"'
      )
    end

    test 'success to start workers when configured plugins only for specific worker do not support multi worker configuration' do
      script =  <<-EOC
require 'fluent/plugin/input'
module Fluent::Plugin
  class SingleInput < Input
    Fluent::Plugin.register_input('single', self)
    def multi_workers_ready?
      false
    end
  end
end
EOC
      plugin_path = create_plugin_file('in_single.rb', script)

      conf = <<CONF
<system>
  workers 2
</system>
<worker 1>
  <source>
    @type single
    @id single
    @label @dummydata
  </source>
</worker>
<label @dummydata>
  <match dummy>
    @type null
    @id   blackhole
  </match>
</label>
CONF
      conf_path = create_conf_file('worker_section1.conf', conf)
      assert Dir.exist?(@root_path)

      assert_log_matches(
        create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
        "#0 fluentd worker is now running worker=0",
        "#1 fluentd worker is now running worker=1",
        '#1 adding source type="single"'
      )
    end

    test "multiple values are set to RUBYOPT" do
      conf = <<CONF
<source>
  @type dummy
  tag dummy
</source>
<match>
  @type null
</match>
CONF
      conf_path = create_conf_file('rubyopt_test.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path),
        '#0 fluentd worker is now running worker=0',
        patterns_not_match: ['(LoadError)'],
        env: { 'RUBYOPT' => '-rtest-unit -rbundler/setup' },
      )
    end

    data(
      '-E' => '-Eutf-8',
      '-encoding' => '--encoding=utf-8',
      '-external-encoding' => '--external-encoding=utf-8',
      '-internal-encoding' => '--internal-encoding=utf-8',
    )
    test "-E option is set to RUBYOPT" do |base_opt|
      conf = <<CONF
<source>
  @type dummy
  tag dummy
</source>
<match>
  @type null
</match>
CONF
      conf_path = create_conf_file('rubyopt_test.conf', conf)
      opt = base_opt.dup
      opt << " #{ENV['RUBYOPT']}" if ENV['RUBYOPT']
      assert_log_matches(
        create_cmdline(conf_path),
        *opt.split(' '),
        patterns_not_match: ['-Eascii-8bit:ascii-8bit'],
        env: { 'RUBYOPT' => opt },
      )
    end

    test "without RUBYOPT" do
      saved_ruby_opt = ENV["RUBYOPT"]
      ENV["RUBYOPT"] = nil
      conf = <<CONF
<source>
  @type dummy
  tag dummy
</source>
<match>
  @type null
</match>
CONF
      conf_path = create_conf_file('rubyopt_test.conf', conf)
      assert_log_matches(create_cmdline(conf_path), '-Eascii-8bit:ascii-8bit')
    ensure
      ENV["RUBYOPT"] = saved_ruby_opt
    end

    test 'invalid values are set to RUBYOPT' do
      omit "hard to run correctly because RUBYOPT=-r/path/to/bundler/setup is required on Windows while this test set invalid RUBYOPT" if Fluent.windows?
      conf = <<CONF
<source>
  @type dummy
  tag dummy
</source>
<match>
  @type null
</match>
CONF
      conf_path = create_conf_file('rubyopt_invalid_test.conf', conf)
      if Gem::Version.create(RUBY_VERSION) >= Gem::Version.create('3.3.0')
        expected_phrase = 'ruby: invalid switch in RUBYOPT'
      else
        expected_phrase = 'Invalid option is passed to RUBYOPT'
      end
      assert_log_matches(
        create_cmdline(conf_path),
        expected_phrase,
        env: { 'RUBYOPT' => 'a' },
      )
    end

    # https://github.com/fluent/fluentd/issues/2915
    test "ruby path contains spaces" do
      saved_ruby_opt = ENV["RUBYOPT"]
      ENV["RUBYOPT"] = nil
      conf = <<CONF
<source>
  @type dummy
  tag dummy
</source>
<match>
  @type null
</match>
CONF
      ruby_path = ServerEngine.ruby_bin_path
      tmp_ruby_path = File.join(@tmp_dir, "ruby with spaces")
      if Fluent.windows?
        tmp_ruby_path << ".bat"
        Fluent::FileWrapper.open(tmp_ruby_path, "w") do |file|
          file.write "#{ruby_path} %*"
        end
      else
        FileUtils.ln_sf(ruby_path, tmp_ruby_path)
      end
      ENV["TEST_RUBY_PATH"] = tmp_ruby_path
      cmd_path = File.expand_path(File.dirname(__FILE__) + "../../../bin/fluentd")
      conf_path = create_conf_file('space_mixed_ruby_path_test.conf', conf)
      args = ["bundle", "exec", tmp_ruby_path, cmd_path, "-c", conf_path]
      assert_log_matches(
        args,
        'spawn command to main:',
        '-Eascii-8bit:ascii-8bit'
      )
    ensure
      ENV["RUBYOPT"] = saved_ruby_opt
    end

    test 'success to start workers when file buffer is configured in non-workers way only for specific worker' do
      conf = <<CONF
<system>
  workers 2
</system>
<source>
  @type dummy
  @id dummy
  tag dummy
  dummy {"message": "yay!"}
</source>
<worker 1>
  <match dummy>
    @type null
    @id   blackhole
    <buffer>
      @type file
      path #{File.join(@root_path, "buf")}
    </buffer>
  </match>
</worker>
CONF
      conf_path = create_conf_file('worker_section2.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path),
        "#0 fluentd worker is now running worker=0",
        "#1 fluentd worker is now running worker=1",
        '#1 adding match pattern="dummy" type="null"'
      )
    end

    test 'success to start workers when configured plugins as a children of MultiOutput only for specific worker do not support multi worker configuration' do
      script = <<-EOC
require 'fluent/plugin/output'
module Fluent::Plugin
  class SingleOutput < Output
    Fluent::Plugin.register_output('single', self)
    def multi_workers_ready?
      false
    end
    def write(chunk)
    end
  end
end
EOC
      plugin_path = create_plugin_file('out_single.rb', script)

      conf = <<CONF
<system>
  workers 2
</system>
<source>
  @type dummy
  @id dummy
  tag dummy
  dummy {"message": "yay!"}
</source>
<worker 1>
  <match dummy>
    @type copy
    <store>
      @type single
    </store>
    <store>
      @type single
    </store>
  </match>
</worker>
CONF
      conf_path = create_conf_file('worker_section3.conf', conf)
      assert_log_matches(
        create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
        "#0 fluentd worker is now running worker=0",
        "#1 fluentd worker is now running worker=1",
        '#1 adding match pattern="dummy" type="copy"'
      )
    end
  end

  sub_test_case 'config dump' do
    test 'all secret parameters in worker section is sealed' do
      script =  <<-EOC
require 'fluent/plugin/input'
module Fluent::Plugin
  class FakeInput < Input
    Fluent::Plugin.register_input('fake', self)
    config_param :secret, :string, secret: true
    def multi_workers_ready?; true; end
  end
end
EOC
      plugin_path = create_plugin_file('in_fake.rb', script)

      conf = <<CONF
<system>
  workers 2
</system>
<worker 0>
  <source>
    @type fake
    secret secret0
  </source>
  <match>
    @type null
  </match>
</worker>
<worker 1>
  <source>
    @type fake
    secret secret1
  </source>
  <match>
    @type null
  </match>
</worker>
CONF
      conf_path = create_conf_file('secret_in_worker.conf', conf)
      assert File.exist?(conf_path)

      assert_log_matches(create_cmdline(conf_path, "-p", File.dirname(plugin_path)),
                         "secret xxxxxx", patterns_not_match: ["secret secret0", "secret secret1"])
    end
  end

  sub_test_case 'shared socket options' do
    test 'enable shared socket by default' do
      conf = ""
      conf_path = create_conf_file('empty.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path),
                         patterns_not_match: ["shared socket for multiple workers is disabled"])
    end

    test 'disable shared socket by command line option' do
      conf = ""
      conf_path = create_conf_file('empty.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, "--disable-shared-socket"),
                         "shared socket for multiple workers is disabled",)
    end

    test 'disable shared socket by system config' do
      conf = <<CONF
<system>
  disable_shared_socket
</system>
CONF
      conf_path = create_conf_file('empty.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, "--disable-shared-socket"),
                         "shared socket for multiple workers is disabled",)
    end
  end

  # TODO: `patterns_not_match` can test only logs up to `pattern_list`,
  # so we need to fix some meaningless `patterns_not_match` conditions.
  sub_test_case 'log_level by command line option' do
    test 'info' do
      conf = ""
      conf_path = create_conf_file('empty.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path),
                         "[info]",
                         patterns_not_match: ["[debug]"])
    end

    test 'debug' do
      conf = ""
      conf_path = create_conf_file('empty.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, "-v"),
                         "[debug]",
                         patterns_not_match: ["[trace]"])
    end

    data("Trace" => "-vv")
    data("Invalid low level should be treated as Trace level": "-vvv")
    test 'trace' do |option|
      conf = <<CONF
<source>
  @type sample
  tag test
</source>
CONF
      conf_path = create_conf_file('sample.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, option),
                         "[trace]",)
    end

    test 'warn' do
      omit "Can't run on Windows since there is no way to take pid of the supervisor." if Fluent.windows?
      conf = <<CONF
<source>
  @type sample
  tag test
</source>
CONF
      conf_path = create_conf_file('sample.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, "-q"),
                         "[warn]",
                         patterns_not_match: ["[info]"])
    end

    data("Error" => "-qq")
    data("Fatal should be treated as Error level" => "-qqq")
    data("Invalid high level should be treated as Error level": "-qqqq")
    test 'error' do |option|
      # This test can run on Windows correctly,
      # since the process will stop automatically with an error.
      conf = <<CONF
<source>
  @type plugin_not_found
  tag test
</source>
CONF
      conf_path = create_conf_file('plugin_not_found.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, option),
                         "[error]",
                         patterns_not_match: ["[warn]"])
    end

    test 'system config one should not be overwritten when cmd line one is not specified' do
      conf = <<CONF
<system>
  log_level debug
</system>
CONF
      conf_path = create_conf_file('debug.conf', conf)
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path),
                         "[debug]")
    end
  end

  sub_test_case "inline_config" do
    test "can change log_level by --inline-config" do
      # Since we can't define multiple `<system>` directives, this use-case is not recommended.
      # This is just for this test.
      inline_conf = '<system>\nlog_level debug\n</system>'
      conf_path = create_conf_file('test.conf', "")
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, "--inline-config", inline_conf),
                         "[debug]")
    end
  end

  sub_test_case "plugin option" do
    test "should be the default value when not specifying" do
      conf_path = create_conf_file('test.conf', <<~CONF)
        <source>
          @type monitor_agent
        </source>
      CONF
      assert File.exist?(conf_path)
      cmdline = create_cmdline(conf_path)

      assert_log_matches(cmdline, "fluentd worker is now running") do
        response = Net::HTTP.get(URI.parse("http://localhost:24220/api/config.json"))
        actual_conf = JSON.parse(response)
        assert_equal Fluent::Supervisor.default_options[:plugin_dirs], actual_conf["plugin_dirs"]
      end
    end

    data(short: "-p")
    data(long: "--plugin")
    test "can be added by specifying the option" do |option_name|
      conf_path = create_conf_file('test.conf', <<~CONF)
        <source>
          @type monitor_agent
        </source>
      CONF
      assert File.exist?(conf_path)
      cmdline = create_cmdline(conf_path, option_name, @tmp_dir, option_name, @tmp_dir)

      assert_log_matches(cmdline, "fluentd worker is now running") do
        response = Net::HTTP.get(URI.parse("http://localhost:24220/api/config.json"))
        actual_conf = JSON.parse(response)
        assert_equal Fluent::Supervisor.default_options[:plugin_dirs] + [@tmp_dir, @tmp_dir], actual_conf["plugin_dirs"]
      end
    end
  end

  test "--umask should be recognized as command line" do
    conf_path = create_conf_file("empty.conf", "")
    assert File.exist?(conf_path)
    assert_log_matches(create_cmdline(conf_path, "--umask", "222"),
                       "spawn command to main:", '"--umask", "222"',
                       patterns_not_match: ["[error]"])
  end

  test "<system> umask is applied to the permission of generated buffer files" do
    omit "Windows doesn't support UNIX like permissions" if Fluent.windows?

    buf_dir = File.join(@tmp_dir, "buffer")
    # 0644 (DEFAULT_FILE_PERMISSION) masked by umask 0077 => 0600.
    # `--no-supervisor` runs the worker in this process, where `<system> umask`
    # is applied via File.umask, just like the `--umask` command line option.
    conf = <<CONF
<system>
  umask 0077
</system>
<source>
  @type sample
  tag test.umask
  rate 100
</source>
<match test.umask>
  @type null
  <buffer>
    @type file
    path #{buf_dir}
    flush_mode interval
    flush_interval 3600s
    chunk_limit_size 10m
  </buffer>
</match>
CONF
    conf_path = create_conf_file("system_umask.conf", conf)

    buffer_file = nil
    buffer_perm = nil
    assert_log_matches(create_cmdline(conf_path, "--no-supervisor"), "fluentd worker is now running") do
      # Wait for the worker to stage a buffer chunk on disk, then read its
      # permission while the process is still alive (the chunk may be flushed
      # away on shutdown).
      waiting(10) do
        until buffer_file
          buffer_file = Dir.glob(File.join(buf_dir, "buffer.*.log")).first
          sleep 0.1
        end
      end
      buffer_perm = File.stat(buffer_file).mode.to_s(8)[-3, 3]
    end

    assert_not_nil buffer_file, "a staged buffer file should be generated"
    assert_equal "600", buffer_perm
  end

  sub_test_case "--dry-run with --no-supervisor" do
    # Unlike `assert_log_matches`, these tests need the exit status and the whole output.
    def run_until_exit(cmdline)
      output = ""
      status = nil
      execute_command(cmdline) do |pid, stdout|
        waiting(20) do
          output = stdout.read
          _, status = Process.wait2(pid)
        end
      end
      return output, status
    end

    setup do
      @conf_path = create_conf_file("dry_run.conf", <<~CONF)
        <source>
          @type sample
          tag test
        </source>
        <match test>
          @type stdout
        </match>
      CONF
    end

    test "checks the configuration and exits without starting the worker" do
      output, status = run_until_exit(create_cmdline(@conf_path, "--dry-run", "--no-supervisor"))

      assert_equal(0, status.exitstatus, output)
      assert_include(output, "as dry run mode")
      assert_include(output, "finished dry run mode")
      assert_not_include(output, "starting fluentd worker")
    end

    test "fails for an invalid configuration" do
      conf_path = create_conf_file("dry_run_invalid.conf", <<~CONF)
        <match test>
          @type no_such_plugin
        </match>
      CONF
      output, status = run_until_exit(create_cmdline(conf_path, "--dry-run", "--no-supervisor"))

      assert_equal(2, status.exitstatus, output)
      assert_include(output, "config error")
      assert_not_include(output, "finished dry run mode")
    end

    test "does not start a daemon" do
      # Daemonizing fails for a PID file in a missing directory, so this test never leaves a daemon behind.
      pid_path = File.join(@tmp_dir, "no_such_dir", "dry_run.pid")
      output, status = run_until_exit(
        create_cmdline(@conf_path, "--dry-run", "--no-supervisor", "--daemon", pid_path)
      )

      assert_equal(0, status.exitstatus, output)
      assert_include(output, "finished dry run mode")
    end

    test "sets supervisor_mode while configuring plugins, like a dry run with the supervisor" do
      create_plugin_file("out_dry_run_check.rb", <<~RUBY)
        require "fluent/plugin/output"
        class Fluent::Plugin::DryRunCheckOutput < Fluent::Plugin::Output
          Fluent::Plugin.register_output("dry_run_check", self)
          def configure(conf)
            super
            log.info "dry_run_check", supervisor_mode: Fluent::Engine.supervisor_mode
          end
          def write(chunk)
          end
        end
      RUBY
      conf_path = create_conf_file("dry_run_plugin.conf", <<~CONF)
        <match test>
          @type dry_run_check
        </match>
      CONF
      output, status = run_until_exit(
        create_cmdline(conf_path, "--dry-run", "--no-supervisor", "-p", File.join(@tmp_dir, "plugin"))
      )

      assert_equal(0, status.exitstatus, output)
      assert_include(output, "dry_run_check supervisor_mode=true")
      assert_include(output, "finished dry run mode")
    end
  end

  sub_test_case "--with-source-only" do
    setup do
      omit "Not supported on Windows" if Fluent.windows?
    end

    test "should work without error" do
      conf_path = create_conf_file("empty.conf", "")
      assert File.exist?(conf_path)
      assert_log_matches(create_cmdline(conf_path, "--with-source-only"),
                         "with-source-only: the emitted data will be stored in the buffer files under",
                         "fluentd worker is now running",
                         patterns_not_match: ["[error]"])
    end
  end

  sub_test_case "zero_downtime_restart" do
    setup do
      omit "Not supported on Windows" if Fluent.windows?
    end

    def conf(udp_port, tcp_port, syslog_port)
      <<~CONF
        <system>
          rpc_endpoint localhost:24444
        </system>
        <source>
          @type monitor_agent
        </source>
        <source>
          @type udp
          tag test.udp
          port #{udp_port}
          <parse>
            @type none
          </parse>
        </source>
        <source>
          @type tcp
          tag test.tcp
          port #{tcp_port}
          <parse>
            @type none
          </parse>
        </source>
        <source>
          @type syslog
          tag test.syslog
          port #{syslog_port}
        </source>
        <filter test.**>
          @type record_transformer
          <record>
            foo foo
          </record>
        </filter>
        <match test.**>
          @type stdout
        </match>
      CONF
    end

    def run_fluentd(config)
      conf_path = create_conf_file("test.conf", config)
      assert File.exist?(conf_path)
      cmdline = create_cmdline(conf_path)

      stdio_buf = ""
      execute_command(cmdline) do |pid, stdout|
        begin
          # Keep an incomplete trailing line across reads. A single read can end
          # in the middle of a line (e.g. when the buffered records are flushed
          # in a burst and the reader catches the pipe mid-write), so splitting
          # each read chunk independently would drop the straddling record from
          # the caller's counting. Carry the partial line over and only yield
          # complete lines, exactly once each.
          line_buf = +""
          waiting(60) do
            while true
              readables, _, _ = IO.select([stdout], nil, nil, 1)
              next unless readables
              break if readables.first.eof?

              buf = eager_read(readables.first)
              stdio_buf << buf
              line_buf << buf
              # Complete lines to `logs`, trailing remainder to `line_buf`.
              # The `-1` is required: without it split drops the trailing empty
              # field, so a buffer ending in "\n" (the usual case) would carry
              # over the last complete line and merge it with the next read.
              *logs, line_buf = line_buf.split("\n", -1)

              yield logs

              break if logs.any? { |log| log.include?("finish test") }
            end
          end
        ensure
          supervisor_pids = stdio_buf.scan(SUPERVISOR_PID_PATTERN)
          @supervisor_pid = supervisor_pids.last.first.to_i if supervisor_pids.size >= 2
          stdio_buf.scan(WORKER_PID_PATTERN) do |worker_pid|
            @worker_pids << worker_pid.first.to_i
          end
        end
      end
    end

    def send_udp(port, count:, interval_sec:)
      count.times do |i|
        s = UDPSocket.new
        s.send("udp-#{i}", 0, "localhost", port)
        s.close
        sleep interval_sec
      end
    end

    def send_tcp(port, count:, interval_sec:)
      count.times do |i|
        s = TCPSocket.new("localhost", port)
        s.write("tcp-#{i}\n")
        s.close
        sleep interval_sec
      end
    end

    def send_syslog(port, count:, interval_sec:)
      count.times do |i|
        s = UDPSocket.new
        s.send("<6>Sep 10 00:00:00 localhost test: syslog-#{i}", 0, "localhost", port)
        s.close
        sleep interval_sec
      end
    end

    def send_end(port)
      s = TCPSocket.new("localhost", port)
      s.write("finish test\n")
      s.close
    end

    test "should restart with zero downtime (no data loss)" do
      udp_port, syslog_port = unused_port(2, protocol: :udp)
      tcp_port = unused_port(protocol: :tcp)

      client_threads = []
      end_thread = nil
      records_by_type = {
        "udp" => [],
        "tcp" => [],
        "syslog" => [],
      }

      phase = "startup"
      run_fluentd(conf(udp_port, tcp_port, syslog_port)) do |logs|
        logs.each do |log|
          next unless /"message":"(udp|tcp|syslog)-(\d+)","foo":"foo"}/ =~ log
          type = $1
          num = $2.to_i
          assert_true records_by_type.key?(type)
          records_by_type[type].append(num)
        end

        if phase == "startup" and logs.any? { |log| log.include?("fluentd worker is now running worker") }
          phase = "zero-downtime-restart"

          client_threads << Thread.new do
            send_udp(udp_port, count: 500, interval_sec: 0.01)
          end
          client_threads << Thread.new do
            send_tcp(tcp_port, count: 500, interval_sec: 0.01)
          end
          client_threads << Thread.new do
            send_syslog(syslog_port, count: 500, interval_sec: 0.01)
          end

          sleep 1
          response = Net::HTTP.get(URI.parse("http://localhost:24444/api/processes.zeroDowntimeRestart"))
          assert_equal '{"ok":true}', response
        elsif phase == "zero-downtime-restart" and logs.any? { |log| log.include?("zero-downtime-restart: done all sequences") }
          phase = "flush"
          response = Net::HTTP.get(URI.parse("http://localhost:24444/api/plugins.flushBuffers"))
          assert_equal '{"ok":true}', response
        elsif phase == "flush"
          phase = "done"
          end_thread = Thread.new do
            client_threads.each(&:join)
            sleep 5 # make sure to flush each chunk (1s flush interval for 1chunk)
            send_end(tcp_port)
          end
        end
      end

      assert_equal(
        [(0..499).to_a, (0..499).to_a, (0..499).to_a],
        [
          records_by_type["udp"].sort,
          records_by_type["tcp"].sort,
          records_by_type["syslog"].sort,
        ]
      )
    ensure
      client_threads.each(&:kill)
      end_thread&.kill
    end
  end

  def create_config_include_dir_configuration(config_path, config_dir, yaml_format = false)
    if yaml_format
      conf = <<CONF
      system:
        config_include_dir: "#{config_dir}"
CONF
    else
      conf = <<CONF
      <system>
        config_include_dir #{config_dir}
      </system>
CONF
    end
    create_conf_file(config_path, conf)
  end

  sub_test_case "test additional configuration directory" do
    setup do
      FileUtils.mkdir_p(File.join(@tmp_dir, "conf.d"))
    end

    test "disable additional configuration directory" do
      conf_path = create_config_include_dir_configuration("disabled_config_include_dir.conf", "")
      assert_log_matches(create_cmdline(conf_path),
                         "[info]: configuration include directory is disabled")
    end

    test "inaccessible include directory error" do
      conf_path = create_config_include_dir_configuration("inaccessible_include.conf", "/nonexistent")
      assert_log_matches(create_cmdline(conf_path),
                         "[info]: inaccessible include directory was specified")
    end

    data("include additional configuration with relative conf.d" => {"relative_path" => true},
         "include additional configuration with full-path conf.d" => {"relative_path" => false})
    test "additional configuration file (conf.d/child.conf) was loaded" do |option|
      conf_dir = option["relative_path"] ? "conf.d" : "#{@tmp_dir}/conf.d"
      conf_path = create_config_include_dir_configuration("parent.conf", conf_dir)
      create_conf_file('conf.d/child.conf', "")
      assert_log_matches(create_cmdline(conf_path),
                         "[info]: loading additional configuration file path=\"#{conf_dir}/child.conf\"")
    end
  end

  sub_test_case "test additional configuration directory (YAML)" do
    setup do
      FileUtils.mkdir_p(File.join(@tmp_dir, "conf.d"))
    end

    test "disable additional configuration directory" do
      conf_path = create_config_include_dir_configuration("disabled_config_include_dir.yml", "", true)
      assert_log_matches(create_cmdline(conf_path),
                         "[info]: configuration include directory is disabled")
    end

    test "inaccessible include directory error" do
      conf_path = create_config_include_dir_configuration("inaccessible_include.yml", "/nonexistent", true)
      assert_log_matches(create_cmdline(conf_path),
                         "[info]: inaccessible include directory was specified")
    end

    data("include additional YAML configuration with relative conf.d" => {"relative_path" => true},
         "include additional YAML configuration with full path conf.d" => {"relative_path" => false})
    test "additional relative configuration file (conf.d/child.yml) was loaded" do |option|
      conf_dir = option["relative_path"] ? "conf.d" : "#{@tmp_dir}/conf.d"
      conf_path = create_config_include_dir_configuration("parent.yml", conf_dir, true)
      create_conf_file('conf.d/child.yml', "")
      assert_log_matches(create_cmdline(conf_path),
                         "[info]: loading additional configuration file path=\"#{conf_dir}/child.yml\"")
    end
  end

  test "allow --disable-input-metrics option" do
    conf_path = create_conf_file('empty.conf', '')
    assert_log_matches(
      create_cmdline(conf_path, '--disable-input-metrics'),
      "#0 fluentd worker is now running worker=0"
    )
  end

  sub_test_case "test suspicious harmful backed-up configuration" do
    data('suspicious .bak.conf' => 'dummy.bak.conf',
         'suspicious .old.conf' => 'dummy.old.conf',
         'suspicious .backup.conf' => 'dummy.backup.conf',
         'suspicious .orig.conf' => 'dummy.orig.conf',
         'suspicious .prev.conf' => 'dummy.prev.conf',
         'suspicious .conf.conf' => 'dummy.conf.conf',
         'suspicious .tmp.conf' => 'dummy.tmp.conf',
         'suspicious .temp.conf' => 'dummy.temp.conf',
         'suspicious .debug.conf' => 'dummy.debug.conf',
         'suspicious .wip.conf' => 'dummy.wip.conf'
        )
    test "warn suspicious backed-up file will be loaded" do |suspicious_conf|
      create_conf_file("dummy.conf", <<~EOF)
        <source>
          @type forward
        </source>
      EOF
      create_conf_file(suspicious_conf, <<~EOF)
        <source>
          @type forward
        </source>
      EOF
      working_dir = File.join(@tmp_dir, 'working')
      FileUtils.mkdir_p(working_dir)
      conf_path = create_conf_file("working/fluent.conf", <<~EOF)
        <system>
          config_include_dir ""
        </system>
        @include #{@tmp_dir}/*.conf
      EOF
      expected_warning_message = "[warn]: There is a possibility that '@include #{@tmp_dir}/*.conf' includes duplicated backed-up config file such as <#{suspicious_conf}>"
      assert_log_matches(create_cmdline(conf_path, '--dry-run'),
                         expected_warning_message)
    end

    data('non suspicious bar.conf' => 'bar.conf')
    test "no warn message" do |non_suspicious_conf|
      create_conf_file("foo.conf", <<~EOF)
        <source>
          @type forward
        </source>
      EOF
      create_conf_file(non_suspicious_conf, <<~EOF)
        <source>
          @type forward
        </source>
      EOF
      working_dir = File.join(@tmp_dir, 'working')
      FileUtils.mkdir_p(working_dir)
      conf_path = create_conf_file("working/fluent.conf", <<~EOF)
        <system>
          config_include_dir ""
        </system>
        @include #{@tmp_dir}/*.conf
      EOF
      expected_warning_message = "[warn]: There is a possibility that '@include #{@tmp_dir}/*.conf' includes duplicated backed-up config file such as <#{non_suspicious_conf}>"
      assert_log_matches(create_cmdline(conf_path, '--dry-run'),
                         "as dry run mode", patterns_not_match: [expected_warning_message])
    end
  end

  sub_test_case "test suspicious harmful antivirus exclusion path" do
    test "warn pos_file path" do
      omit "skip recommendation warnings about exclusion path for antivirus" unless Fluent.windows?
      conf_path = create_conf_file("foo.conf", <<~EOF)
        <source>
          @type tail
          tag t1
          path #{@tmp_dir}/test.log
          pos_file #{@tmp_dir}/test.pos
        </source>
      EOF
      expected_warning_message = "[warn]: Recommend adding #{@tmp_dir} to the exclusion path of your antivirus software on Windows"
      assert_log_matches(create_cmdline(conf_path, '--dry-run'),
                         expected_warning_message)
    end

    test "warn storage path" do
      omit "skip recommendation warnings about exclusion path for antivirus" unless Fluent.windows?
      conf_path = create_conf_file("foo.conf", <<~EOF)
        <source>
          @type sample
          tag t1
          <storage>
            @type local
            path #{@tmp_dir}/test.pos
          </storage>
        </source>
      EOF
      expected_warning_message = "[warn]: Recommend adding #{@tmp_dir} to the exclusion path of your antivirus software on Windows"
      assert_log_matches(create_cmdline(conf_path, '--dry-run'),
                         expected_warning_message)
    end
  end

  sub_test_case "test suspicious timekey interval (1d) in out_file configuration" do
    data('without buffer' => {buffer: nil, buffer_arg: nil, message: :missing_buffer},
         'buffer' => {buffer: true, buffer_arg: '', message: :warning},
         'buffer time' => {buffer: true, buffer_arg: 'time', message: :warning},
         'buffer []' => {buffer: true, buffer_arg: '[]', message: nil})
    test 'warn the default value of timekey (1d) is used as-is' do |data|
      prefix = "default timekey interval (1d) will be used"
      advice = "To change the output frequency, please modify the timekey value"
      missing_warning = "#{prefix} because of missing <buffer> section. #{advice}"
      warning = "#{prefix}. #{advice}"

      conf_path = if data[:buffer]
                    create_conf_file("warning.conf", <<~EOF)
                      <system>
                        config_include_dir ""
                      </system>
                      <match>
                        @type file
                        tag test
                        path #{@tmp_dir}/test.log
                        <buffer #{data[:buffer_arg]}>
                          @type file
                        </buffer>
                      </match>
                    EOF
                  else
                    create_conf_file("warning.conf", <<~EOF)
                      <system>
                        config_include_dir ""
                      </system>
                      <match>
                        @type file
                        tag test
                        path #{@tmp_dir}/test.log
                      </match>
                    EOF
      end
      case data[:message]
      when :missing_buffer
        assert_log_matches(create_cmdline(conf_path, '--dry-run'), missing_warning, patterns_not_match: [warning])
      when :warning
        assert_log_matches(create_cmdline(conf_path, '--dry-run'), "warning", patterns_not_match: [missing_warning])
      else
        assert_log_matches(create_cmdline(conf_path, '--dry-run'), patterns_not_match: [warning, missing_warning])
      end
    end
  end

  sub_test_case "test suspicious shorter service timeout on windows" do
    test 'warn when WaitToKillServiceTimeout is 5000 or less' do
      omit "skip service timeout on windows test case" unless Fluent.windows?
      conf_path = create_conf_file("warning.conf", <<~EOF)
                    <system>
                      config_include_dir ""
                    </system>
                    <match>
                      @type file
                      path #{@tmp_dir}/test.log
                      flush_at_shutdown
                    </match>
                  EOF
      message="your WaitToKillServiceTimeout=5000 registry configuration seems too short. Recommend to extend the value of 'HKLM\\SYSTEM\\CurrentControlSet\\Control\\WaitToKillServiceTimeout' to prevent buffer corruption from a forced shutdown"
      assert_log_matches(create_cmdline(conf_path, '--dry-run'), message)
    end
  end
end
