require_relative 'helper'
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
