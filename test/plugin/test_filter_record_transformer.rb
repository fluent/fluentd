require_relative '../helper'
require 'timecop'
require 'fluent/test/driver/filter'
require 'fluent/plugin/filter_record_transformer'
require 'flexmock/test_unit'

class RecordTransformerFilterTest < Test::Unit::TestCase
  include Fluent
  include FlexMock::TestCase

  setup do
    Test.setup
    @hostname = Socket.gethostname.chomp
    @tag = 'test.tag'
    @tag_parts = @tag.split('.')
    @time = event_time('2010-05-04 03:02:01 UTC')
    Timecop.freeze(@time.to_time)
  end

  teardown do
    Timecop.return
  end

  def create_driver(conf = '')
    Fluent::Test::Driver::Filter.new(Fluent::Plugin::RecordTransformerFilter).configure(conf)
  end

  sub_test_case 'configure' do
    test 'check default' do
      assert_nothing_raised do
        create_driver
      end
    end

    test "keep_keys must be specified together with renew_record true" do
      assert_raise(Fluent::ConfigError) do
        create_driver(%[keep_keys a])
      end
    end
  end

  sub_test_case "test options" do
    def filter(config, msgs = [''])
      d = create_driver(config)
      d.run {
        msgs.each { |msg|
          d.feed(@tag, @time, {'foo' => 'bar', 'message' => msg, 'nest' => {'k1' => 'v1', 'k2' => 'v2'}})
        }
      }
      d.filtered
    end

    CONFIG = %[
      <record>
        hostname ${hostname}
        tag ${tag}
        time ${time}
        message ${hostname} ${tag_parts[-1]} ${record["message"]}
      </record>
    ]

    test 'typical usage' do
      msgs = ['1', '2']
      filtered = filter(CONFIG, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal('bar', r['foo'])
        assert_equal(@hostname, r['hostname'])
        assert_equal(@tag, r['tag'])
        assert_equal(Time.at(@time).localtime.to_s, r['time'])
        assert_equal("#{@hostname} #{@tag_parts[-1]} #{msgs[i]}", r['message'])
        assert_equal({'k1' => 'v1', 'k2' => 'v2'}, r['nest'])
      end
    end

    test 'remove_keys' do
      config = CONFIG + %[remove_keys foo,message]
      filtered = filter(config)
      filtered.each_with_index do |(_t, r), i|
        assert_not_include(r, 'foo')
        assert_equal(@hostname, r['hostname'])
        assert_equal(@tag, r['tag'])
        assert_equal(Time.at(@time).localtime.to_s, r['time'])
        assert_not_include(r, 'message')
      end
    end

    test 'remove_keys with nested key' do
      config = CONFIG + %[remove_keys $.nest.k1]
      filtered = filter(config)
      filtered.each_with_index do |(_t, r), i|
        assert_not_include(r['nest'], 'k1')
      end
    end

    test 'renew_record' do
      config = CONFIG + %[renew_record true]
      msgs = ['1', '2']
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_not_include(r, 'foo')
        assert_equal(@hostname, r['hostname'])
        assert_equal(@tag, r['tag'])
        assert_equal(Time.at(@time).localtime.to_s, r['time'])
        assert_equal("#{@hostname} #{@tag_parts[-1]} #{msgs[i]}", r['message'])
      end
    end

    test 'renew_time_key' do
      config = %[renew_time_key message]
      times = [ Time.local(2,2,3,4,5,2010,nil,nil,nil,nil), Time.local(3,2,3,4,5,2010,nil,nil,nil,nil) ]
      msgs = times.map{|t| t.to_f.to_s }
      filtered = filter(config, msgs)
      filtered.each_with_index do |(time, _record), i|
        assert_equal(times[i].to_i, time)
        assert(time.is_a?(Fluent::EventTime))
        assert_true(_record.has_key?('message'))
      end
    end

    test 'renew_time_key and remove_keys' do
      config = %[
                 renew_time_key event_time_key
                 remove_keys event_time_key
                 auto_typecast true
                 <record>
                   event_time_key ${record["message"]}
                 </record>
               ]
      times = [Time.local(2, 2, 3, 4, 5, 2010, nil, nil, nil, nil), Time.local(3, 2, 3, 4, 5, 2010, nil, nil, nil, nil)]
      msgs = times.map { |t| t.to_f.to_s }
      filtered = filter(config, msgs)
      filtered.each_with_index do |(time, _record), i|
        assert_equal(times[i].to_i, time)
        assert(time.is_a?(Fluent::EventTime))
        assert_false(_record.has_key?('event_time_key'))
      end
    end

    data('float' => [1700000000.123, 123_000_000],
         'float 0.1' => [1700000000.1, 100_000_000],
         'numeric string' => ['1700000000.123', 123_000_000],
         'numeric string with a sign and spaces' => [' +1700000000.123 ', 123_000_000],
         'string with nanoseconds' => ['1700000000.123456789', 123_456_789],
         'integer' => [1700000000, 0])
    test 'renew_time_key keeps the fractional part as written' do |(value, expected_nsec)|
      filtered = filter(%[renew_time_key message], [value])
      time, _record = filtered.first
      assert_equal([1700000000, expected_nsec], [time.sec, time.nsec])
    end

    # `Time#==` of an EventTime compares only the seconds, so check sec and nsec.
    data('exponent after a trailing dot' => ['1.e9', ['1.e9'.to_f.to_i, 0]], # String#to_f reads "1.e9" as 1.0 before Ruby 3.4
         'fraction' => ['1700000000/2', [1_700_000_000, 0]],
         'fraction with a zero denominator' => ['1/0', [1, 0]],
         'negative exponent' => ['1e-100000000', [0, 0]],
         'zero mantissa with a large exponent' => ['0e500000000', [0, 0]],
         'invalid byte after a number' => ["1700000000.5\xff", [1_700_000_000, 500_000_000]],
         'not a number' => ['abc', [0, 0]],
         'nil' => [nil, [0, 0]])
    test 'renew_time_key converts a value that is not a plain decimal with to_f' do |(value, expected)|
      filtered = filter(%[renew_time_key message], [value])
      time, _record = filtered.first
      assert_equal(expected, [time.sec, time.nsec])
    end

    test 'renew_time_key converts a value that has to_f but not to_r with to_f' do
      value = Object.new
      def value.to_f
        1700000000.5
      end
      filtered = filter(%[renew_time_key message], [value])
      time, _record = filtered.first
      assert_equal([1_700_000_000, 500_000_000], [time.sec, time.nsec])
    end

    data('overflow with an exponent' => '1e309',
         'huge exponent' => '1e1000000000',
         'overflow without an exponent' => '1' + '0' * 309,
         'infinity' => Float::INFINITY)
    test 'renew_time_key sends a value that is not a finite time to the error stream' do |value|
      d = create_driver(%[renew_time_key message])
      d.run do
        d.feed(@tag, @time, {'message' => value})
      end
      assert_equal(0, d.filtered.size)
      assert_equal(1, d.error_events.size)
      _tag, time, _record, error = d.error_events.first
      assert_equal(FloatDomainError, error.class)
      assert_equal([@time.sec, @time.nsec], [time.sec, time.nsec])
    end

    test 'renew_time_key keeps the other records of the stream when one value is not a finite time' do
      d = create_driver(%[renew_time_key message])
      d.run do
        d.feed(@tag, [[@time, {'message' => 1700000000.1}],
                      [@time, {'message' => '1e309'}],
                      [@time, {'message' => 1700000000.3}]])
      end
      assert_equal([[1_700_000_000, 100_000_000], [1_700_000_000, 300_000_000]],
                   d.filtered.map { |time, _record| [time.sec, time.nsec] })
      assert_equal(1, d.error_events.size)
    end

    test 'keep_keys' do
      config = %[renew_record true\nkeep_keys foo,message]
      msgs = ['1', '2']
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal('bar', r['foo'])
        assert_equal(msgs[i], r['message'])
      end
    end

    test 'keep_keys that are not present in the original record should not be included in the result record' do
      config = %[renew_record true\nkeep_keys foo, bar, baz, message]
      msgs = ['1', '2', nil]
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal('bar', r['foo'])
        assert_equal(msgs[i], r['message'])
        assert_equal(false, r.has_key?('bar'))
        assert_equal(false, r.has_key?('baz'))
      end
    end

    test 'enable_ruby' do
      config = %[
        enable_ruby yes
        <record>
          message ${hostname} ${tag_parts.last} ${"'" + record["message"] + "'"}
        </record>
      ]
      msgs = ['1', '2']
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal("#{@hostname} #{@tag_parts[-1]} '#{msgs[i]}'", r['message'])
      end
    end

    test 'hash_value' do
      config = %[
        <record>
          hash_field {"k1":100, "k2":"foobar"}
        </record>
      %]
      msgs = ['1', '2']
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal({"k1"=>100, "k2"=>"foobar"}, r['hash_field'])
      end
    end

    test 'array_value' do
      config = %[
        <record>
          array_field [1, 2, 3]
        </record>
      %]
      msgs = ['1', '2']
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal([1,2,3], r['array_field'])
      end
    end

    test 'array_hash_mixed' do
      config = %[
        <record>
          mixed_field {"hello":[1,2,3], "world":{"foo":"bar"}}
        </record>
      %]
      msgs = ['1', '2']
      filtered = filter(config, msgs)
      filtered.each_with_index do |(_t, r), i|
        assert_equal({"hello"=>[1,2,3], "world"=>{"foo"=>"bar"}}, r['mixed_field'])
      end
    end
  end

  sub_test_case 'test placeholders' do
    def filter(config, msgs = [''])
      d = create_driver(config)
      yield d if block_given?
      d.run {
        records = msgs.map do |msg|
          next msg if msg.is_a?(Hash)
          { 'eventType0' => 'bar', 'message' => msg }
        end
        records.each do |record|
          d.feed(@tag, @time, record)
        end
      }
      d.filtered
    end

    %w[yes no].each do |enable_ruby|
      test "hostname with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            message ${hostname}
          </record>
        ]
        filtered = filter(config)
        filtered.each do |t, r|
          assert_equal(@hostname, r['message'])
        end
      end

      test "tag with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            message ${tag}
          </record>
        ]
        filtered = filter(config)
        filtered.each do |t, r|
          assert_equal(@tag, r['message'])
        end
      end

      test "tag_parts with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            message ${tag_parts[0]} ${tag_parts[-1]}
          </record>
        ]
        expected = "#{@tag.split('.').first} #{@tag.split('.').last}"
        filtered = filter(config)
        filtered.each do |t, r|
          assert_equal(expected, r['message'])
        end
      end

      test "${tag_prefix[N]} and ${tag_suffix[N]} with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            message ${tag_prefix[1]} ${tag_prefix[-2]} ${tag_suffix[2]} ${tag_suffix[-3]}
          </record>
        ]
        @tag = 'prefix.test.tag.suffix'
        expected = "prefix.test prefix.test.tag tag.suffix test.tag.suffix"
        filtered = filter(config)
        filtered.each do |t, r|
          assert_equal(expected, r['message'])
        end
      end

      test "time with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            message ${time}
          </record>
        ]
        filtered = filter(config)
        filtered.each do |t, r|
          if enable_ruby == "yes"
            assert_equal(Time.at(@time).localtime, r['message'])
          else
            assert_equal(Time.at(@time).localtime.to_s, r['message'])
          end
        end
      end

      test "record keys with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          remove_keys eventType0
          <record>
            message bar ${record["message"]}
            eventtype ${record["eventType0"]}
          </record>
        ]
        msgs = ['1', '2']
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          assert_not_include(r, 'eventType0')
          assert_equal("bar", r['eventtype'])
          assert_equal("bar #{msgs[i]}", r['message'])
        end
      end

      test "Prevent overwriting reserved keys such as tag with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            new_tag ${tag}
            new_record_tag ${record["tag"]}
          </record>
        ]
        records = [{'tag' => 'tag', 'time' => 'time'}]
        filtered = filter(config, records)
        filtered.each_with_index do |(_t, r), i|
          assert_not_equal('tag', r['new_tag'])
          assert_equal(@tag, r['new_tag'])
          assert_equal('tag', r['new_record_tag'])
        end
      end

      test "hash values with placeholders with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            hash_field {
              "hostname":"${hostname}",
              "tag":"${tag}",
              "${tag}":100
            }
          </record>
        ]
        msgs = ['1', '2']
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          assert_equal({"hostname" => @hostname, "tag" => @tag, "#{@tag}" => 100}, r['hash_field'])
        end
      end

      test "array values with placeholders with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            array_field ["${hostname}", "${tag}"]
          </record>
        ]
        msgs = ['1', '2']
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          assert_equal([@hostname, @tag], r['array_field'])
        end
      end

      test "array and hash values with placeholders with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          <record>
            mixed_field [{"tag":"${tag}"}]
          </record>
        ]
        msgs = ['1', '2']
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          assert_equal([{"tag" => @tag}], r['mixed_field'])
        end
      end

      test "keys with placeholders with enable_ruby #{enable_ruby}" do
        config = %[
          enable_ruby #{enable_ruby}
          renew_record true
          <record>
            ${hostname} hostname
            foo.${tag}  tag
          </record>
        ]
        msgs = ['1', '2']
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          assert_equal({@hostname=>'hostname',"foo.#{@tag}"=>'tag'}, r)
        end
      end

      test "disabled typecasting of values with enable_ruby #{enable_ruby}" do
        config = %[
          auto_typecast false
          enable_ruby #{enable_ruby}
          <record>
            single      ${record["source"]}
            multiple    ${record["source"]}${record["source"]}
            with_prefix prefix-${record["source"]}
            with_suffix ${record["source"]}-suffix
            with_quote  record["source"][""]
          </record>
        ]
        msgs = [
          { "source" => "string" },
          { "source" => 123 },
          { "source" => [1, 2] },
          { "source" => {a:1, b:2} },
          { "source" => nil },
        ]
        expected_results = [
          { single: "string",
            multiple: "stringstring",
            with_prefix: "prefix-string",
            with_suffix: "string-suffix",
            with_quote: %Q{record["source"][""]} },
          { single: 123.to_s,
            multiple: "#{123.to_s}#{123.to_s}",
            with_prefix: "prefix-#{123.to_s}",
            with_suffix: "#{123.to_s}-suffix",
            with_quote: %Q{record["source"][""]} },
          { single: [1, 2].to_s,
            multiple: "#{[1, 2].to_s}#{[1, 2].to_s}",
            with_prefix: "prefix-#{[1, 2].to_s}",
            with_suffix: "#{[1, 2].to_s}-suffix",
            with_quote: %Q{record["source"][""]} },
          { single: {a:1, b:2}.to_s,
            multiple: "#{{a:1, b:2}.to_s}#{{a:1, b:2}.to_s}",
            with_prefix: "prefix-#{{a:1, b:2}.to_s}",
            with_suffix: "#{{a:1, b:2}.to_s}-suffix",
            with_quote: %Q{record["source"][""]} },
          { single: nil.to_s,
            multiple: "#{nil.to_s}#{nil.to_s}",
            with_prefix: "prefix-#{nil.to_s}",
            with_suffix: "#{nil.to_s}-suffix",
            with_quote: %Q{record["source"][""]} },
        ]
        actual_results = []
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          actual_results << {
            single: r["single"],
            multiple: r["multiple"],
            with_prefix: r["with_prefix"],
            with_suffix: r["with_suffix"],
            with_quote: r["with_quote"],
          }
        end
        assert_equal(expected_results, actual_results)
      end

      test "enabled typecasting of values with enable_ruby #{enable_ruby}" do
        config = %[
          auto_typecast yes
          enable_ruby #{enable_ruby}
          <record>
            single      ${record["source"]}
            multiple    ${record["source"]}${record["source"]}
            with_prefix prefix-${record["source"]}
            with_suffix ${record["source"]}-suffix
          </record>
        ]
        msgs = [
          { "source" => "string" },
          { "source" => 123 },
          { "source" => [1, 2] },
          { "source" => {a:1, b:2} },
          { "source" => nil },
        ]
        expected_results = [
          { single: "string",
            multiple: "stringstring",
            with_prefix: "prefix-string",
            with_suffix: "string-suffix" },
          { single: 123,
            multiple: "#{123.to_s}#{123.to_s}",
            with_prefix: "prefix-#{123.to_s}",
            with_suffix: "#{123.to_s}-suffix" },
          { single: [1, 2],
            multiple: "#{[1, 2].to_s}#{[1, 2].to_s}",
            with_prefix: "prefix-#{[1, 2].to_s}",
            with_suffix: "#{[1, 2].to_s}-suffix" },
          { single: {a:1, b:2},
            multiple: "#{{a:1, b:2}.to_s}#{{a:1, b:2}.to_s}",
            with_prefix: "prefix-#{{a:1, b:2}.to_s}",
            with_suffix: "#{{a:1, b:2}.to_s}-suffix" },
          { single: nil,
            multiple: "#{nil.to_s}#{nil.to_s}",
            with_prefix: "prefix-#{nil.to_s}",
            with_suffix: "#{nil.to_s}-suffix" },
        ]
        actual_results = []
        filtered = filter(config, msgs)
        filtered.each_with_index do |(_t, r), i|
          actual_results << {
            single: r["single"],
            multiple: r["multiple"],
            with_prefix: r["with_prefix"],
            with_suffix: r["with_suffix"],
          }
        end
        assert_equal(expected_results, actual_results)
      end
    end

    test 'unknown placeholder (enable_ruby no)' do
      config = %[
        enable_ruby no
        <record>
          message ${unknown}
        </record>
      ]
      filter(config) { |d|
        mock(d.instance.log).warn("unknown placeholder `${unknown}` found")
      }
    end

    data('integer key' => ['${record["1"]}', 'int'],
         'symbol key' => ['${record["sym"]}', 'symbol'],
         'missing key' => ['${record["none"]}', nil],
         'index' => ['${tag_parts[1]}', 'tag'],
         'negative index' => ['${tag_parts[-2]}', 'test'],
         'too large index' => ['${tag_parts[2]}', nil],
         'too small index' => ['${tag_parts[-3]}', nil])
    test 'keys and indexes of placeholders (enable_ruby no)' do |(placeholder, expected)|
      d = create_driver(%[
        <record>
          foo #{placeholder}
        </record>
      ])
      d.run { d.feed(@tag, @time, {1 => 'int', :sym => 'symbol', nil => 'nil'}) }
      assert_equal([expected], d.filtered_records.map { |r| r['foo'] })
      assert_equal(expected.nil?, d.logs.any? { |log| log.include?("unknown placeholder `#{placeholder}` found") })
    end

    test 'only the placeholders in the record map are prepared' do
      expander = Fluent::Plugin::RecordTransformerFilter::PlaceholderExpander.new(
        log: Fluent::Test::TestLogger.new,
        record_map: {'x-${tag}' => ['${tag_parts[-1]}', {'y' => 'v=${record["k"]}'}], 'z' => 1}
      )
      values = {'tag' => 'a.b', 'tag_parts' => ['a', 'b'], 'time' => expander.time_value(@time), 'record' => {'k' => 1, 'unused' => 2}}

      assert_equal({'${tag}' => 'a.b', '${tag_parts[-1]}' => 'b', '${record["k"]}' => 1}, expander.prepare_placeholders(values))
      assert_nil(values['time'])
    end

    # Some third-party plugins use this class directly.
    test 'all placeholders are prepared without the record map' do
      expander = Fluent::Plugin::RecordTransformerFilter::PlaceholderExpander.new(log: Fluent::Test::TestLogger.new)
      maps = ['${other}', '${record["k"]}'].map { |str| expander.preprocess_map({'foo' => str}) }
      placeholders = expander.prepare_placeholders({'other' => 'x', 'tag_parts' => ['a'], 'record' => {'k' => 1}})

      assert_equal({'${other}' => 'x', '${tag_parts[0]}' => 'a', '${tag_parts[-1]}' => 'a', '${record["k"]}' => 1}, placeholders)
      assert_equal(['x', '1'], maps.map { |map| expander.expand(map['foo'], placeholders) })
      assert_equal(Time.at(@time).to_s, expander.time_value(@time))
    end

    test 'expression is evaluated for each event (enable_ruby yes)' do
      d = create_driver(%[
        enable_ruby yes
        <record>
          upcase ${record["message"].upcase}
          count ${@count = (@count || 0) + 1}
          return ${return record["message"] if record["message"] == "b"; "not b"}
          constant ${RECORD_TRANSFORMER_TEST ||= record["message"]}
        </record>
      ])
      d.run { %w[a b].each { |message| d.feed(@tag, @time, {'message' => message}) } }
      assert_equal([{'message' => 'a', 'upcase' => 'A', 'count' => 1, 'return' => 'not b', 'constant' => 'a'},
                    {'message' => 'b', 'upcase' => 'B', 'count' => 2, 'return' => 'b', 'constant' => 'a'}], d.filtered_records)
    end

    test 'the last match does not remain in the next event (enable_ruby yes)' do
      d = create_driver(%[
        enable_ruby yes
        <record>
          user ${record["message"] && record["message"] =~ /user=(\\w+)/; $1}
        </record>
      ])
      d.run { [{'message' => 'user=alice'}, {'other' => 1}].each { |record| d.feed(@tag, @time, record) } }
      assert_equal(['alice', nil], d.filtered_records.map { |r| r['user'] })
    end

    test 'the last match is not shared between threads (enable_ruby yes)' do
      d = create_driver(%[
        enable_ruby yes
        <record>
          user ${record["message"] =~ /user=(\\w+)/; record["wait"].call; $1}
        </record>
      ])
      feed = ->(user, wait) { d.instance.filter_stream(@tag, Fluent::OneEventStream.new(@time, {'message' => "user=#{user}", 'wait' => wait})).first[1]['user'] }
      bob = nil
      alice = feed.call('alice', -> { bob = Thread.new { feed.call('bob', -> {}) }.value })
      assert_equal(['alice', 'bob'], [alice, bob])
    end

    test 'expand fields starting with @ (enable_ruby no)' do
      config = %[
        enable_ruby no
        <record>
          foo ${record["@timestamp"]}
        </record>
      ]
      d = create_driver(config)
      message = {"@timestamp" => "foo"}
      d.run { d.feed(@tag, @time, message) }
      filtered = d.filtered
      filtered.each do |t, r|
        assert_equal(message["@timestamp"], r['foo'])
      end
    end

    test 'auto_typecast placeholder containing {} (enable_ruby yes)' do
      config = %[
        tag tag
        enable_ruby yes
        auto_typecast yes
        <record>
          foo ${record.map{|k,v|v}}
        </record>
      ]
      d = create_driver(config)
      message = {"@timestamp" => "foo"}
      d.run { d.feed(@tag, @time, message) }
      filtered = d.filtered
      filtered.each do |t, r|
        assert_equal([message["@timestamp"]], r['foo'])
      end
    end

    test 'CGI.escape / CGI.unescape' do
      config = %[
        tag tag
        enable_ruby yes
        <record>
          encoded_url ${CGI.escape(record["url"])}
          decoded_text ${CGI.unescape(record["quoted"])}
        </record>
      ]
      d = create_driver(config)
      message = {"url": "http://example.com/?q=ruby & cgi", "quoted": "hello%21"}
      d.run { d.feed(@tag, @time, message) }
      filtered = d.filtered
      filtered.each do |t, r|
        assert_equal("http%3A%2F%2Fexample.com%2F%3Fq%3Druby+%26+cgi", r['encoded_url'])
        assert_equal("hello!", r['decoded_text'])
      end
    end
  end # test placeholders

  sub_test_case 'test error record' do
    test 'invalid record for placeholders' do
      d = create_driver(%[
        enable_ruby yes
        <record>
          foo ${record["unknown"]["key"]}
        </record>
      ])
      flexmock(d.instance.router).should_receive(:emit_error_event).
        with(String, Fluent::EventTime, Hash, RuntimeError).once
      d.run do
        d.feed(@tag, Fluent::EventTime.now, {'key' => 'value'})
      end
    end
  end
end
