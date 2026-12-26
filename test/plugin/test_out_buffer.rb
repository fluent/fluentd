require_relative '../helper'
require 'fluent/test/driver/output'
require 'fluent/plugin/out_buffer'

class BufferOutputTest < Test::Unit::TestCase
  def setup
    Fluent::Test.setup
  end

  def create_driver(conf = "")
    Fluent::Test::Driver::Output.new(Fluent::Plugin::BufferOutput).configure(conf)
  end

  test "default setting" do
    d = create_driver(
      config_element(
        "ROOT", "", {},
        [config_element("buffer", "", {"path" => "test"})]
      )
    )

    assert_equal(
      [
        "file",
        ["tag"],
        :interval,
        10,
      ],
      [
        d.instance.buffer_config["@type"],
        d.instance.buffer_config.chunk_keys,
        d.instance.buffer_config.flush_mode,
        d.instance.buffer_config.flush_interval,
      ]
    )
  end

  test "#write" do
    d = create_driver(
      config_element(
        "ROOT", "", {},
        [config_element("buffer", "", {"@type" => "memory", "flush_mode" => "immediate"})]
      )
    )

    time = event_time
    record = {"message" => "test"}
    d.run(default_tag: 'test', expect_emits: 1) do
      d.feed(time, record)
    end

    assert_equal [["test", time, record]], d.events
  end

  test "#write keeps the tag when the chunk keys do not have it" do
    d = create_driver(
      config_element(
        "ROOT", "", {},
        [config_element("buffer", "time", {"@type" => "memory", "timekey" => "1h", "flush_mode" => "immediate"})]
      )
    )

    time = event_time
    d.run(expect_emits: 2) do
      d.feed("test.a", time, {"message" => "a"})
      d.feed("test.b", time, {"message" => "b"})
    end

    assert_equal [["test.a", time, {"message" => "a"}], ["test.b", time, {"message" => "b"}]], d.events
  end
end
