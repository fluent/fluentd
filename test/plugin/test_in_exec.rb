require_relative '../helper'
require 'fluent/test/driver/input'
require 'fluent/plugin/in_exec'
require 'timecop'

class ExecInputTest < Test::Unit::TestCase
  SCRIPT_PATH = File.expand_path(File.join(File.dirname(__FILE__), '..', 'scripts', 'exec_script.rb'))
  TEST_TIME = "2011-01-02 13:14:15"
  TEST_UNIX_TIME = Time.parse(TEST_TIME)

  def setup
    Fluent::Test.setup
    @test_time = event_time()
  end

  def create_driver(conf)
    Fluent::Test::Driver::Input.new(Fluent::Plugin::ExecInput).configure(conf)
  end

  DEFAULT_CONFIG_ONLY_WITH_KEYS = %[
    command ruby #{SCRIPT_PATH} "#{TEST_TIME}" 0
    run_interval 1s
    tag "my.test.data"
    <parse>
      keys ["k1", "k2", "k3"]
    </parse>
  ]

  TSV_CONFIG = %[
    command ruby #{SCRIPT_PATH} "#{TEST_TIME}" 0
    run_interval 0.3
    <parse>
      @type tsv
      keys time, tag, k1
    </parse>
    <extract>
      tag_key tag
      time_key time
      time_type string
      time_format %Y-%m-%d %H:%M:%S
    </extract>
  ]

  JSON_CONFIG = %[
    command ruby #{SCRIPT_PATH} #{TEST_UNIX_TIME.to_i} 1
    run_interval 0.3
    <parse>
      @type json
    </parse>
    <extract>
      tag_key tag
      time_key time
      time_type unixtime
    </extract>
  ]

  MSGPACK_CONFIG = %[
    command ruby #{SCRIPT_PATH} #{TEST_UNIX_TIME.to_i} 2
    run_interval 0.3
    <parse>
      @type msgpack
    </parse>
    <extract>
      tag_key tagger
      time_key datetime
      time_type unixtime
    </extract>
  ]

  # here document for not de-quoting backslashes
  REGEXP_CONFIG = %[
    command ruby #{SCRIPT_PATH} "#{TEST_TIME}" 3
    run_interval 0.3
    tag regex_tag
] + <<'EOC'
    <parse>
      @type regexp
      expression "(?<time>[^\\]]*) (?<message>[^ ]*)"
      time_key time
      time_type string
      time_format %Y-%m-%d %H:%M:%S
    </parse>
EOC

  sub_test_case 'with configuration with sections' do
    test 'configure with default tsv format without extract' do
      d = create_driver DEFAULT_CONFIG_ONLY_WITH_KEYS
      assert{ d.instance.parser.is_a? Fluent::Plugin::TSVParser }
      assert_equal "my.test.data", d.instance.tag
      assert_equal ["k1", "k2", "k3"], d.instance.parser.keys
    end

    test 'configure raises error if both of tag and extract.tag_key are missing' do
      assert_raise Fluent::ConfigError.new("'tag' or 'tag_key' option is required on exec input") do
        create_driver %[
          command ruby -e 'puts "yay"'
          <parse>
            keys y1
          </parse>
        ]
      end
    end

    test 'configure for tsv' do
      d = create_driver TSV_CONFIG
      assert{ d.instance.parser.is_a? Fluent::Plugin::TSVParser }
      assert_equal ["time", "tag", "k1"], d.instance.parser.keys
      assert_equal "tag", d.instance.extract_config.tag_key
      assert_equal "time", d.instance.extract_config.time_key
      assert_equal :string, d.instance.extract_config.time_type
      assert_equal "%Y-%m-%d %H:%M:%S", d.instance.extract_config.time_format
    end

    test 'configure for json' do
      d = create_driver JSON_CONFIG
      assert{ d.instance.parser.is_a? Fluent::Plugin::JSONParser }
      assert_equal "tag", d.instance.extract_config.tag_key
      assert_equal "time", d.instance.extract_config.time_key
      assert_equal :unixtime, d.instance.extract_config.time_type
    end

    test 'configure for msgpack' do
      d = create_driver MSGPACK_CONFIG
      assert{ d.instance.parser.is_a? Fluent::Plugin::MessagePackParser }
      assert_equal "tagger", d.instance.extract_config.tag_key
      assert_equal "datetime", d.instance.extract_config.time_key
      assert_equal :unixtime, d.instance.extract_config.time_type
    end

    test 'configure for regexp' do
      d = create_driver REGEXP_CONFIG
      assert{ d.instance.parser.is_a? Fluent::Plugin::RegexpParser }
      assert_equal "regex_tag", d.instance.tag
      expression = /(?<time>[^\]]*) (?<message>[^ ]*)/
      assert_equal expression, d.instance.parser.expression
      assert_nil d.instance.extract_config
    end
  end

  TSV_CONFIG_COMPAT = %[
      command ruby #{SCRIPT_PATH} "#{TEST_TIME}" 0
      keys time,tag,k1
      time_key time
      tag_key tag
      time_format %Y-%m-%d %H:%M:%S
      run_interval 0.3
  ]

  JSON_CONFIG_COMPAT = %[
      command ruby #{SCRIPT_PATH} #{TEST_UNIX_TIME.to_i} 1
      format json
      tag_key tag
      time_key time
      run_interval 0.3
  ]

  MSGPACK_CONFIG_COMPAT = %[
      command ruby #{SCRIPT_PATH} #{TEST_UNIX_TIME.to_i} 2
      format msgpack
      tag_key tagger
      time_key datetime
      run_interval 0.3
  ]

  REGEXP_CONFIG_COMPAT = %[
      command ruby #{SCRIPT_PATH} "#{TEST_TIME}" 3
      format /(?<time>[^\\\]]*) (?<message>[^ ]*)/
      tag regex_tag
      run_interval 0.3
  ]

  sub_test_case 'with traditional configuration' do
    test 'configure' do
      d = create_driver TSV_CONFIG_COMPAT
      assert{ d.instance.parser.is_a? Fluent::Plugin::TSVParser }
      assert_equal ["time","tag","k1"], d.instance.parser.keys
      assert_equal "tag", d.instance.extract_config.tag_key
      assert_equal "time", d.instance.extract_config.time_key
      assert_equal "%Y-%m-%d %H:%M:%S", d.instance.extract_config.time_format
    end

    test 'configure_with_json' do
      d = create_driver JSON_CONFIG_COMPAT
      assert{ d.instance.parser.is_a? Fluent::Plugin::JSONParser }
    end

    test 'configure_with_msgpack' do
      d = create_driver MSGPACK_CONFIG_COMPAT
      assert{ d.instance.parser.is_a? Fluent::Plugin::MessagePackParser }
    end

    test 'configure_with_regexp' do
      d = create_driver REGEXP_CONFIG_COMPAT
      assert{ d.instance.parser.is_a? Fluent::Plugin::RegexpParser }
      assert_equal(/(?<time>[^\]]*) (?<message>[^ ]*)/, d.instance.parser.expression)
      assert_equal('regex_tag', d.instance.tag)
    end
  end

  sub_test_case 'with default configuration' do
    setup do
      @current_event_time = event_time('2016-10-31 20:01:30.123 -0700')
      Timecop.freeze(Time.at(@current_event_time))
    end

    teardown do
      Timecop.return
    end

    test 'emits events with current timestamp if time key is not specified' do
      d = create_driver DEFAULT_CONFIG_ONLY_WITH_KEYS
      d.run(expect_records: 2, timeout: 10)

      assert{ d.events.length > 0 }
      d.events.each do |event|
        assert_equal ["my.test.data", @current_event_time, {"k1"=>"2011-01-02 13:14:15", "k2"=>"tag1", "k3"=>"ok"}], event
      end
    end
  end

  sub_test_case 'encoding' do
    data(immediate: "")
    data(run_interval: "run_interval 1")
    test 'can handle non-ascii characters' do |additional_setting|
      content = 'ひらがな漢字'

      d = create_driver %[
        command ruby -e "puts '#{content}'"
        tag test
        encoding utf-8
        <parse>
          @type none
        </parse>
        #{additional_setting}
      ]

      d.run(expect_records: 1, timeout: 10)

      assert{ d.events.length > 0 }
      d.events.each do |event|
        assert_equal({"message" => content}, event[2])
      end
    end

    test 'raise ConfigError for invalid encoding' do
      assert_raise Fluent::ConfigError do
        d = create_driver %[
          command ruby -e "puts foo"
          tag test
          encoding invalid-encode
          <parse>
            @type none
          </parse>
        ]
      end
    end
  end

  data(
    'default' => [TSV_CONFIG,     "tag1", event_time("2011-01-02 13:14:15"), {"k1"=>"ok"}],
    'json'    => [JSON_CONFIG,    "tag1", event_time("2011-01-02 13:14:15"), {"k1"=>"ok"}],
    'msgpack' => [MSGPACK_CONFIG, "tag1", event_time("2011-01-02 13:14:15"), {"k1"=>"ok"}],
    'regexp'  => [REGEXP_CONFIG,  "regex_tag", event_time("2011-01-02 13:14:15"), {"message"=>"hello"}],
    'default_c' => [TSV_CONFIG_COMPAT,     "tag1", event_time("2011-01-02 13:14:15"), {"k1"=>"ok"}],
    'json_c'    => [JSON_CONFIG_COMPAT,    "tag1", event_time("2011-01-02 13:14:15"), {"k1"=>"ok"}],
    'msgpack_c' => [MSGPACK_CONFIG_COMPAT, "tag1", event_time("2011-01-02 13:14:15"), {"k1"=>"ok"}],
    'regexp_c'  => [REGEXP_CONFIG_COMPAT,  "regex_tag", event_time("2011-01-02 13:14:15"), {"message"=>"hello"}],
  )
  test 'emit with formats' do |data|
    config, tag, time, record = data
    d = create_driver(config)

    d.run(expect_emits: 2, timeout: 10)

    assert{ d.events.length > 0 }
    d.events.each {|event|
      assert_equal_event_time(time, event[1])
      assert_equal [tag, time, record], event
    }
  end

  test 'emit error message with read_with_stderr' do
    d = create_driver %[
      tag test
      command ruby #{File.join(File.dirname(SCRIPT_PATH), 'foo_bar_baz_no_existence.rb')}
      connect_mode read_with_stderr
      <parse>
        @type none
      </parse>
    ]
    d.run(expect_records: 1, timeout: 10)

    assert{ d.events.length > 0 }
    d.events.each do |event|
      assert_equal 'test', event[0]
      assert_match(/LoadError/, event[2]['message'])
    end
  end
  sub_test_case 'command_timeout' do
    test 'configure command_timeout' do
      d = create_driver %[
        command ruby -e "sleep 10"
        tag test
        run_interval 1s
        command_timeout 1s
        <parse>
          @type none
        </parse>
      ]
      assert_equal 1.0, d.instance.command_timeout
    end

    test 'command_timeout kills long-running child process' do
      d = create_driver %[
        command ruby -e "sleep 10"
        tag test
        run_interval 5s
        command_timeout 1s
        <parse>
          @type none
        </parse>
      ]
      start_time = Time.now
      d.run(timeout: 5) do
        sleep 1 # avoid to return test immediately
      end
      elapsed = Time.now - start_time
      assert (elapsed >= 1.0 and elapsed < 5), "command should have been killed by command_timeout"
    end

    test 'command_timeout defaults to nil' do
      d = create_driver %[
        command ruby -e "puts 'hello'"
        tag test
        run_interval 1s
        <parse>
          @type none
        </parse>
      ]
      assert_nil d.instance.command_timeout
    end
  end

  sub_test_case 'invalid record in the command output' do
    # The second record has a time that does not match time_format.
    def parse_section(type)
      %[
        <parse>
          @type #{type}
          #{type == "tsv" ? "keys t,k" : ""}
          time_key t
          time_type string
          time_format %Y-%m-%d
        </parse>
      ]
    end

    def run_with_script(script, type)
      d = create_driver %[
        command ruby -rjson -rmsgpack -e '#{script}'
        tag test
        #{parse_section(type)}
      ]
      d.run(expect_records: 2, timeout: 10)
      d
    end

    data(
      json: ["json", 'puts [{t: "2020-01-01", k: "1"}, {t: "bad", k: "2"}, {t: "2020-01-03", k: "3"}].map(&:to_json)'],
      msgpack: ["msgpack", 'print [{t: "2020-01-01", k: "1"}, {t: "bad", k: "2"}, {t: "2020-01-03", k: "3"}].map(&:to_msgpack).join'],
      tsv: ["tsv", 'puts ["2020-01-01\t1", "bad\t2", "2020-01-03\t3"]'],
    )
    test 'skips only the invalid record' do |(type, script)|
      d = run_with_script(script, type)

      assert_equal [{"k" => "1"}, {"k" => "3"}], d.events.map { |_tag, _time, record| record }
      assert_equal [event_time("2020-01-01", format: "%Y-%m-%d"), event_time("2020-01-03", format: "%Y-%m-%d")],
                   d.events.map { |_tag, time, _record| time }
    end

    test 'skips only the record that fails to be emitted when it is not valid UTF-8' do
      d = create_driver %[
        command ruby -rmsgpack -e 'print [{t: "2020-01-01", k: "1"}, {t: "bad", k: "\\xFF".b}, {t: "2020-01-03", k: "3"}].map(&:to_msgpack).join'
        tag test
        <parse>
          @type msgpack
        </parse>
        <extract>
          time_key t
          time_type string
          time_format %Y-%m-%d
        </extract>
      ]
      d.run(expect_records: 2, timeout: 10)

      assert_equal [{"k" => "1"}, {"k" => "3"}], d.events.map { |_tag, _time, record| record }
      assert_equal 1, d.logs.count { |log| log.include?("exec failed to emit") && log.include?("TimeParseError") }
    end

    data(
      "invalid UTF-8 time" => ['tag\t\xFF\t2', "tag"],
      "valid UTF-8 time" => ['tag\t\u3042\t\u3044', "tag"],
      "invalid UTF-8 tag" => ['\xFF\tbad\t2', '"\xFF"'],
      "valid UTF-8 tag" => ['\u3042\tbad\t2', "\u3042"],
    )
    test 'logs a non-ASCII record that fails to be emitted as valid JSON' do |(line, logged_tag)|
      d = create_driver %[
        command ruby -e 'puts "tag\\t2020-01-01\\t1", "#{line}", "tag\\t2020-01-03\\t3"'
        <parse>
          @type tsv
          keys tag,t,k
        </parse>
        <extract>
          tag_key tag
          time_key t
          time_type string
          time_format %Y-%m-%d
        </extract>
      ]
      log_events = []
      stub($log).log_event_enabled { true }
      stub(Fluent::Engine).push_log_event { |tag, _time, record| log_events << record if tag == "fluent.error" }
      d.run(expect_records: 2, timeout: 10)

      assert_equal [{"k" => "1"}, {"k" => "3"}], d.events.map { |_tag, _time, record| record }
      assert_equal [logged_tag], log_events.map { |record| record["tag"] }
      assert_nothing_raised { JSON.generate(log_events.first) }
    end

    data(
      "invalid UTF-8" => ['\xFF\t2', '"\xFF\t2\n"'],
      "valid UTF-8" => ['\u3042\t\u3044', "\u3042\t\u3044\n"],
    )
    test 'logs a non-ASCII line that fails to be parsed as valid JSON' do |(line, logged_line)|
      d = create_driver %[
        command ruby -e '$stdout.binmode; puts "2020-01-01\\t1", "#{line}", "2020-01-03\\t3"'
        tag test
        <parse>
          @type tsv
          keys t,k
          time_key t
          time_type string
          time_format %Y-%m-%d
        </parse>
      ]
      log_events = []
      stub($log).log_event_enabled { true }
      stub(Fluent::Engine).push_log_event { |tag, _time, record| log_events << record if tag == "fluent.warn" && record.key?("line") }
      d.run(expect_records: 2, timeout: 10)

      assert_equal [{"k" => "1"}, {"k" => "3"}], d.events.map { |_tag, _time, record| record }
      assert_equal [logged_line], log_events.map { |record| record["line"] }
      assert_nothing_raised { JSON.generate(log_events.first) }
    end

    data(
      "plain" => ['zzz', "zzz\n"],
      "invalid UTF-8" => ['\xFF', '"\xFF\n"'],
      "valid UTF-8" => ['\u3042', "\u3042\n"],
    )
    test 'logs a warning for a line that does not match the pattern' do |(line, logged_line)|
      d = create_driver %[
        command ruby -e '$stdout.binmode; puts "a 1", "#{line}", "c 3"'
        tag test
        <parse>
          @type regexp
          expression /^(?<name>[a-z]) (?<value>[0-9])$/
        </parse>
      ]
      log_events = []
      stub($log).log_event_enabled { true }
      stub(Fluent::Engine).push_log_event { |tag, _time, record| log_events << record if tag == "fluent.warn" && record.key?("line") }
      d.run(expect_records: 2, timeout: 10)

      assert_equal [{"name" => "a", "value" => "1"}, {"name" => "c", "value" => "3"}],
                   d.events.map { |_tag, _time, record| record }
      assert_equal 1, d.logs.count { |log| log.include?("pattern not matched") }
      assert_equal [logged_line], log_events.map { |record| record["line"] }
      assert_nothing_raised { JSON.generate(log_events.first) }
    end
  end
end
