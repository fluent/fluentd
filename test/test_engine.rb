require_relative 'helper'
require 'timeout'
require 'fluent/engine'
require 'fluent/config'
require 'fluent/input'
require 'fluent/system_config'

class EngineTest < ::Test::Unit::TestCase
  class DummyEngineTestOutput < Fluent::Plugin::Output
    Fluent::Plugin.register_output('dummy_engine_test', self)
    def write(chunk); end
  end

  class DummyEngineTest2Output < Fluent::Plugin::Output
    Fluent::Plugin.register_output('dummy_engine_test2', self)
    def write(chunk); end
  end

  class DummyEngineTestInput < Fluent::Plugin::Input
    Fluent::Plugin.register_input('dummy_engine_test', self)
    def multi_workers_ready?; true; end
  end

  class DummyEngineTest2Input < Fluent::Plugin::Input
    Fluent::Plugin.register_input('dummy_engine_test2', self)
    def multi_workers_ready?; true; end
  end

  class DummyEngineClassVarTestInput < Fluent::Plugin::Input
    Fluent::Plugin.register_input('dummy_engine_class_var_test', self)
    @@test = nil
    def multi_workers_ready?; true; end
  end

  class DummyEngineTestRuntimeLabelOutput < Fluent::Plugin::Output
    Fluent::Plugin.register_output('dummy_engine_test_runtime_label', self)
    helpers :event_emitter
    def process(tag, es)
      event_emitter_router('@L').emit_stream(tag, es)
    end
  end

  class DummyEngineTestRecordOutput < Fluent::Plugin::Output
    Fluent::Plugin.register_output('dummy_engine_test_record', self)
    def self.messages; @messages ||= []; end
    def process(tag, es)
      es.each { |_time, record| self.class.messages << record['message'] }
    end
  end

  class DummyEngineTestSlowLogOutput < Fluent::Plugin::Output
    Fluent::Plugin.register_output('dummy_engine_test_slow_log', self)

    attr_accessor :replenish
    attr_reader :events

    def initialize
      super
      @events = Queue.new
    end

    def process(tag, es)
      es.each do |_time, record|
        event = record['test_log_event']
        next unless event

        @replenish&.call
        @events << event
      end
    end
  end

  sub_test_case 'draining plugin log events' do
    setup do
      @previous_log = $log
      $log = Fluent::Test.dummy_logger
      conf = log_config('old-input')
      @engine = Fluent::EngineClass.new
      # Log instances look up the singleton engine. Forward events to this test's engine.
      stub(Fluent::Engine).push_log_event { |tag, time, record| @engine.push_log_event(tag, time, record) }
      @engine.init(Fluent::SystemConfig.create(conf))
      @engine.configure(conf)
      @old_agent = @engine.root_agent
      @old_agent.start
      @old_router = log_router
      @old_output = log_output

      requests = Queue.new
      @logged = Queue.new
      @old_output.replenish = -> do
        # Refill the queue before the output returns, so that it does not become empty by itself.
        requests << true
        @logged.pop
      end

      ready = Queue.new
      logger = @old_agent.inputs.first.log
      @producer = Thread.new do
        logger.info 'queued log event', test_log_event: 'first'
        logger.info 'queued log event', test_log_event: 'second'
        ready << true
        loop do
          requests.pop
          2.times { logger.info 'continuing to log', test_log_event: 'background' }
          @logged << true
        end
      end
      Timeout.timeout(5) { ready.pop }
      @old_router.start
    end

    teardown do
      @old_output.replenish = nil if @old_output
      @producer&.kill
      @producer&.join(5)
      @logged&.close
      Timeout.timeout(5) do
        [@old_router, log_router].compact.uniq.each(&:stop)
        [@old_agent, @engine&.root_agent].compact.uniq.each(&:shutdown)
      end
    ensure
      $log = @previous_log
    end

    def log_config(id)
      Fluent::Config.parse(<<~CONF, '(test)', '(test_dir)', syntax: :v1)
        <source>
          @type dummy_engine_test
          @id #{id}
        </source>
        <label @FLUENT_LOG>
          <match fluent.**>
            @type dummy_engine_test_slow_log
          </match>
        </label>
      CONF
    end

    def log_router
      @engine&.instance_variable_get(:@fluent_log_event_router)
    end

    def log_output
      @engine.root_agent.find_label('@FLUENT_LOG').outputs.first
    end

    def assert_queued_logs_drained
      assert_equal %w[first second], [@old_output.events.pop(true), @old_output.events.pop(true)]
    end

    test 'stop_phase drains queued plugin log events while the plugin keeps logging' do
      assert_nothing_raised(Timeout::Error) do
        Timeout.timeout(5) { @engine.send(:stop_phase, @old_agent) }
      end

      assert_queued_logs_drained
    end

    test 'reload_config drains queued plugin log events while the old plugin keeps logging' do
      assert_nothing_raised(Timeout::Error) do
        Timeout.timeout(5) { @engine.reload_config(log_config('new-input')) }
      end

      assert_queued_logs_drained
      assert_true @engine.root_agent.inputs.first.log.log_event_enabled
    end

    test 'routes log events from the new plugin after reload' do
      Timeout.timeout(5) { @engine.reload_config(log_config('new-input')) }

      @engine.root_agent.inputs.first.log.info 'new plugin log', test_log_event: 'after reload'
      assert_equal 'after reload', log_output.events.pop(timeout: 5)
    end

    test 'routes log events from the new plugin after a second reload' do
      Timeout.timeout(5) do
        @engine.reload_config(log_config('new-input'))
        @engine.reload_config(log_config('next-input'))
      end

      @engine.root_agent.inputs.first.log.info 'new plugin log', test_log_event: 'after second reload'
      assert_equal 'after second reload', log_output.events.pop(timeout: 5)
    end

    test 'stop_phase drains log events queued after reload' do
      release = Queue.new
      Timeout.timeout(5) { @engine.reload_config(log_config('new-input')) }
      output = log_output
      # Hold the first event in the output so the second stays queued until shutdown begins.
      output.replenish = -> { release.pop }
      graceful_stop = log_router.method(:graceful_stop)
      stub(log_router).graceful_stop do
        release.close
        graceful_stop.call
      end

      logger = @engine.root_agent.inputs.first.log
      logger.info 'queued log event', test_log_event: 'first'
      logger.info 'queued log event', test_log_event: 'second'
      Timeout.timeout(5) { @engine.send(:stop_phase, @engine.root_agent) }

      assert_equal 2, output.events.size
      assert_equal %w[first second], [output.events.pop(true), output.events.pop(true)]
    ensure
      release.close
    end
  end

  sub_test_case '#reload_config' do
    test 'reload new configuration' do
      conf_data = <<-CONF
        <source>
          @type dummy_engine_test
        </source>
        <match>
          @type dummy_engine_test
        </match>
      CONF

      conf = Fluent::Config.parse(conf_data, '(test)', '(test_dir)', true)
      system_config = Fluent::SystemConfig.create(conf)

      engine = Fluent::EngineClass.new
      engine.init(system_config)
      engine.configure(conf)

      assert_kind_of DummyEngineTestInput, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTestOutput, engine.root_agent.outputs[0]

      new_conf_data = <<-CONF
        <source>
          @type dummy_engine_test2
        </source>
        <match>
          @type dummy_engine_test2
        </match>
      CONF

      new_conf = Fluent::Config.parse(new_conf_data, '(test)', '(test_dir)', true)

      agent = Fluent::RootAgent.new(log: $log, system_config: system_config)
      stub(Fluent::RootAgent).new do
        stub(agent).start.once
        agent
      end

      engine.reload_config(new_conf)

      assert_kind_of DummyEngineTest2Input, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTest2Output, engine.root_agent.outputs[0]
    end

    test "doesn't start RootAgent when supervisor is true" do
      conf_data = <<-CONF
        <source>
          @type dummy_engine_test
        </source>
        <match>
          @type dummy_engine_test
        </match>
      CONF

      conf = Fluent::Config.parse(conf_data, '(test)', '(test_dir)', true)
      system_config = Fluent::SystemConfig.create(conf)

      engine = Fluent::EngineClass.new
      engine.init(system_config)
      engine.configure(conf)

      assert_kind_of DummyEngineTestInput, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTestOutput, engine.root_agent.outputs[0]

      new_conf_data = <<-CONF
        <source>
          @type dummy_engine_test2
        </source>
        <match>
          @type dummy_engine_test2
        </match>
      CONF

      new_conf = Fluent::Config.parse(new_conf_data, '(test)', '(test_dir)', true)

      agent = Fluent::RootAgent.new(log: $log, system_config: system_config)
      stub(Fluent::RootAgent).new do
        stub(agent).start.never
        agent
      end

      engine.reload_config(new_conf, supervisor: true)

      assert_kind_of DummyEngineTest2Input, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTest2Output, engine.root_agent.outputs[0]
    end

    test 'raise an error when conf is invalid' do
      conf_data = <<-CONF
        <source>
          @type dummy_engine_test
        </source>
        <match>
          @type dummy_engine_test
        </match>
      CONF

      conf = Fluent::Config.parse(conf_data, '(test)', '(test_dir)', true)
      system_config = Fluent::SystemConfig.create(conf)

      engine = Fluent::EngineClass.new
      engine.init(system_config)
      engine.configure(conf)

      assert_kind_of DummyEngineTestInput, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTestOutput, engine.root_agent.outputs[0]

      new_conf_data = <<-CONF
        <source>
          @type
        </source>
      CONF

      new_conf = Fluent::Config.parse(new_conf_data, '(test)', '(test_dir)', true)

      agent = Fluent::RootAgent.new(log: $log, system_config: system_config)
      stub(Fluent::RootAgent).new do
        stub(agent).start.never
        agent
      end

      assert_raise(Fluent::ConfigError.new("Missing '@type' parameter on <source> directive")) do
        engine.reload_config(new_conf)
      end

      assert_kind_of DummyEngineTestInput, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTestOutput, engine.root_agent.outputs[0]
    end

    test 'raise an error when unreloadable exists' do
      conf_data = <<-CONF
        <source>
          @type dummy_engine_test
        </source>
        <match>
          @type dummy_engine_test
        </match>
      CONF

      conf = Fluent::Config.parse(conf_data, '(test)', '(test_dir)', true)
      system_config = Fluent::SystemConfig.create(conf)

      engine = Fluent::EngineClass.new
      engine.init(system_config)
      engine.configure(conf)

      assert_kind_of DummyEngineTestInput, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTestOutput, engine.root_agent.outputs[0]

      conf_data = <<-CONF
        <source>
          @type dummy_engine_class_var_test
        </source>
        <match>
          @type dummy_engine_test
        </match>
      CONF

      new_conf = Fluent::Config.parse(conf_data, '(test)', '(test_dir)', true)

      e = assert_raise(Fluent::ConfigError) do
        engine.reload_config(new_conf)
      end
      assert e.message.match?('Unreloadable plugin: dummy_engine_class_var_test')

      assert_kind_of DummyEngineTestInput, engine.root_agent.inputs[0]
      assert_kind_of DummyEngineTestOutput, engine.root_agent.outputs[0]
    end

    sub_test_case 'with a plugin that looks up a label at runtime' do
      setup do
        @previous_log = $log
        $log = Fluent::Test.dummy_logger
        @conf = Fluent::Config.parse(<<~CONF, '(test)', '(test_dir)', syntax: :v1)
          <source>
            @type dummy_engine_test
          </source>
          <match test>
            @type dummy_engine_test_runtime_label
          </match>
          <label @L>
            <match>
              @type relabel
              @label @C
            </match>
          </label>
          <label @C>
            <match>
              @type dummy_engine_test_record
            </match>
          </label>
        CONF
        DummyEngineTestRecordOutput.messages.clear

        @engine = engine = Fluent::EngineClass.new
        stub(Fluent::Engine).root_agent { engine.root_agent }
        stub(Fluent::Engine).system_config { engine.system_config }
        engine.init(Fluent::SystemConfig.create(@conf))
        engine.configure(@conf)
        engine.root_agent.start
        @old_agent = engine.root_agent
      end

      teardown do
        @engine&.root_agent&.shutdown
      ensure
        DummyEngineTestRecordOutput.messages.clear
        $log = @previous_log
      end

      def emit_from_old_configuration
        @old_agent.event_router.emit('test', Fluent::EventTime.now, { 'message' => 'old' })
      end

      test 'keeps an event emitted before the new label has a match' do
        test_case = self
        stub.proxy(Fluent::Label).new do |label|
          label.define_singleton_method(:configure) do |conf|
            test_case.emit_from_old_configuration if context == '@L'
            super(conf)
          end
          label
        end

        @engine.reload_config(@conf)

        assert_equal ['old'], DummyEngineTestRecordOutput.messages
      end

      test 'keeps an event emitted during input close after relabel has run after_shutdown' do
        test_case = self
        @old_agent.inputs.first.define_singleton_method(:close) do
          test_case.emit_from_old_configuration
        ensure
          super()
        end

        @engine.reload_config(@conf)

        assert_equal ['old'], DummyEngineTestRecordOutput.messages
      end
    end
  end
end
