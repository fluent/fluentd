require_relative '../helper'
require 'fluent/plugin_helper/event_emitter'
require 'fluent/plugin/base'
require 'fluent/event_router'
require 'flexmock/test_unit'

class EventEmitterTest < Test::Unit::TestCase
  setup do
    Fluent::Test.setup
  end

  class Dummy0 < Fluent::Plugin::TestBase
  end

  class Dummy < Fluent::Plugin::TestBase
    helpers :event_emitter
  end

  class DummyInput < Dummy
    def metric_callback(es); end
  end

  def create_event_router
    collector = Object.new
    def collector.emit_events(_tag, _es); end
    Fluent::EventRouter.new(collector, Object.new)
  end

  def create_input(event_router, plugin_id)
    input = DummyInput.new
    input.context_router = event_router
    input.configure(config_element('ROOT', '', {'@id' => plugin_id}))
    input
  end

  test 'can be instantiated to be able to emit with router' do
    d0 = Dummy0.new
    assert d0.respond_to?(:has_router?)
    assert !d0.has_router?
    assert !d0.respond_to?(:router)

    d1 = Dummy.new
    assert d1.respond_to?(:has_router?)
    assert d1.has_router?
    assert d1.respond_to?(:router)
    d1.stop; d1.shutdown; d1.close; d1.terminate
  end

  test 'can be configured with valid router' do
    d1 = Dummy.new
    assert d1.has_router?
    assert_nil d1.router

    assert_nothing_raised do
      d1.configure(config_element())
    end

    assert d1.router

    d1.shutdown

    assert d1.router

    d1.close

    assert_nil d1.router

    d1.terminate
  end

  test 'should not have event_emitter_router' do
    d0 = Dummy0.new
    assert !d0.respond_to?(:event_emitter_router)
  end

  test 'should have event_emitter_router' do
    d = Dummy.new
    assert d.respond_to?(:event_emitter_router)
  end

  test 'get router' do
    router_mock = flexmock('mytest')
    label_mock = flexmock('mylabel')
    label_mock.should_receive(:event_router).twice.and_return(router_mock)
    Fluent::Engine.root_agent.labels['@mytest'] = label_mock

    d = Dummy.new
    d.configure(config_element('ROOT', '', {'@label' => '@mytest'}))
    router = d.event_emitter_router("@mytest")
    assert_equal router_mock, router
  end

  test 'get root router' do
    d = Dummy.new
    router = d.event_emitter_router("@ROOT")
    assert_equal Fluent::Engine.root_agent.event_router, router
  end

  test 'get label router of own configuration while Engine.root_agent is not configured' do
    # While a graceful reload configures the new root agent, its labels can
    # still have no <match>, so a plugin that looks up a label at runtime
    # must get the label of its own configuration. Once the new root agent
    # is configured, the lookup uses Engine.root_agent as before.
    own_root_agent = Fluent::RootAgent.new(log: $log)
    own_root_agent.add_label('@own_config_label')
    own_root_agent.add_label('@own_config_other')
    Fluent::Engine.root_agent.add_label('@own_config_label')
    Fluent::Engine.root_agent.add_label('@own_config_other')

    d = Dummy.new
    d.context_router = own_root_agent.event_router
    assert_equal own_root_agent.find_label('@own_config_label').event_router,
                 d.event_emitter_router('@own_config_label')
    assert_equal own_root_agent.event_router, d.event_emitter_router('@ROOT')

    # A plugin inside a <label> resolves labels through that label's root agent
    d.context_router = own_root_agent.find_label('@own_config_label').event_router
    assert_equal own_root_agent.find_label('@own_config_other').event_router,
                 d.event_emitter_router('@own_config_other')
    assert_equal own_root_agent.event_router, d.event_emitter_router('@ROOT')
  end

  test '#router should return the root router by default' do
    stub(Fluent::Engine.root_agent).event_router { "root_event_router" }
    stub(Fluent::Engine.root_agent).source_only_router { "source_only_router" }

    d = Dummy.new
    d.configure(Fluent::Config::Element.new('source', '', {}, []))
    assert_equal "root_event_router", d.router
  end

  test '#router should return source_only_router during source-only' do
    stub(Fluent::Engine.root_agent).event_router { "root_event_router" }
    stub(Fluent::Engine.root_agent).source_only_router { "source_only_router" }

    d = Dummy.new
    d.configure(Fluent::Config::Element.new('source', '', {}, []))
    d.event_emitter_apply_source_only

    router_when_source_only = d.router

    d.event_emitter_cancel_source_only

    router_after_canceled = d.router

    assert_equal(
      ["source_only_router", "root_event_router"],
      [router_when_source_only, router_after_canceled]
    )
  end

  test 'attributes concurrent emits to each caller' do
    event_router = create_event_router
    input_a = create_input(event_router, 'input_a')
    input_b = create_input(event_router, 'input_b')

    input_a_sizes = []
    input_b_sizes = []
    event_router.add_metric_callbacks(input_a.plugin_id, ->(es) { input_a_sizes << es.size })
    event_router.add_metric_callbacks(input_b.plugin_id, ->(es) { input_b_sizes << es.size })

    input_a_router_called = Queue.new
    input_b_router_called = Queue.new
    router_instrumentation = Module.new do
      define_method(:router) do
        router = super()
        case Thread.current[:event_emitter_test_input]
        when :input_a
          input_a_router_called << true
          input_b_router_called.pop
        when :input_b
          input_b_router_called << true
        end
        router
      end
    end
    input_a.singleton_class.prepend(router_instrumentation)
    input_b.singleton_class.prepend(router_instrumentation)

    Timeout.timeout(5) do
      thread_a = Thread.new do
        Thread.current[:event_emitter_test_input] = :input_a
        input_a.router.emit_stream('test', Fluent::OneEventStream.new(Fluent::Engine.now, {'message' => 'a'}))
      end
      input_a_router_called.pop

      thread_b = Thread.new do
        Thread.current[:event_emitter_test_input] = :input_b
        input_b.router.emit_stream('test', Fluent::OneEventStream.new(Fluent::Engine.now, {'message' => 'b'}))
      end

      thread_a.join
      thread_b.join
    end

    assert_equal [1], input_a_sizes
    assert_equal [1], input_b_sizes
  end

  test 'does not wrap the router when input metrics are disabled' do
    event_router = create_event_router
    input = DummyInput.new
    input.system_config_override(enable_input_metrics: false)
    input.context_router = event_router
    input.configure(config_element('ROOT', '', {'@id' => 'input'}))

    assert_same event_router, input.router
  end

  test 'scopes a router given by router=' do
    event_router = create_event_router
    input = create_input(create_event_router, 'input')
    sizes = []
    event_router.add_metric_callbacks('input', ->(es) { sizes << es.size })

    input.router = event_router
    input.router.emit('test', Fluent::Engine.now, {'message' => 'a'})
    event_router.emit('test', Fluent::Engine.now, {'message' => 'unscoped'})

    assert_equal [1], sizes
  end

  test 'does not wrap the router of plugins other than input' do
    event_router = create_event_router
    plugin = Dummy.new
    plugin.context_router = event_router
    plugin.configure(config_element())

    assert_same event_router, plugin.router
  end

  test 'attributes emits through retained routers to each caller' do
    event_router = create_event_router
    input_a = create_input(event_router, 'input_a')
    input_b = create_input(event_router, 'input_b')

    input_a_sizes = []
    input_b_sizes = []
    event_router.add_metric_callbacks(input_a.plugin_id, ->(es) { input_a_sizes << es.size })
    event_router.add_metric_callbacks(input_b.plugin_id, ->(es) { input_b_sizes << es.size })

    router_a = input_a.router
    router_b = input_b.router

    router_b.emit('test', Fluent::Engine.now, {'message' => 'b'})
    router_a.emit('test', Fluent::Engine.now, {'message' => 'a'})

    assert_equal [1], input_a_sizes
    assert_equal [1], input_b_sizes
  end
end
