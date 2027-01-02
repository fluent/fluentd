require_relative '../../helper'

require 'timecop'
require 'fluent/plugin/in_tail'
require 'fluent/plugin/parser_multiline'
require 'fluent/plugin/parser_none'

class IntailLineFeederTest < Test::Unit::TestCase
  # A parser which never matches, like parser plugins which don't implement
  # the `unmatched_lines` feature. Such parsers yield (nil, nil) to the caller.
  class NeverMatchingParser
    def parse(text, &block)
      block.call(nil, nil)
      nil
    end
  end

  # A parser which behaves like parser_multiline configured with format_firstline.
  class FirstlineParser
    def has_firstline?
      true
    end

    def firstline?(text)
      text.start_with?('s ')
    end

    def parse(text, &block)
      block.call(Fluent::EventTime.now, { 'message' => text })
    end
  end

  # A parser whose firstline? call is slow, for testing the flush deadline.
  class SlowFirstlineParser < FirstlineParser
    def firstline?(text)
      sleep 0.1
      super
    end
  end

  # A parser without a firstline that completes records at 'end'.
  class IncompleteUntilEndParser
    def has_firstline?
      false
    end

    def parse(text, &block)
      if text.include?('end')
        block.call(Fluent::EventTime.now, { 'message' => text })
      else
        block.call(nil, nil)
      end
    end
  end

  class RecordingRouter
    attr_reader :emits
    attr_accessor :error_to_raise

    def initialize
      @emits = []
      @error_to_raise = nil
    end

    def emit(tag, time, record)
      @emits << [tag, time, record]
    end

    def emit_stream(tag, es)
      raise @error_to_raise if @error_to_raise

      es.each { |time, record| @emits << [tag, time, record] }
    end
  end

  # Watcher used with a FileFeed.
  Watcher = Struct.new(:tag, :path, :file_feed)

  # Watcher used with the deprecated LineBufferTimerFlusher.
  LegacyWatcher = Struct.new(:tag, :path, :line_buffer_timer_flusher) do
    # TailWatcher exposes the legacy object as file_feed too.
    def file_feed
      line_buffer_timer_flusher
    end
  end

  FILE_PATH = File.expand_path('foo.bar.log', __dir__)

  def setup
    Fluent::Test.setup
    @router = RecordingRouter.new
  end

  def create_parser(type = 'none')
    Fluent::Plugin::PARSER_REGISTRY.lookup(type).new.tap { |parser|
      parser.configure(config_element('parse', '', {}))
    }
  end

  def create_feeder(tag:, tag_prefix: nil, tag_suffix: nil, path_key: nil,
                    emit_unmatched_lines: false, multiline_mode: false, parser: nil,
                    parse_handler: nil, convert_handler: nil, flush_handler: nil, log: nil)
    Fluent::Plugin::TailInput::LineFeeder.new(
      parser: parser || create_parser,
      router_provider: -> { @router },
      log: log || $log,
      tag: tag,
      tag_prefix: tag_prefix,
      tag_suffix: tag_suffix,
      path_key: path_key,
      emit_unmatched_lines: emit_unmatched_lines,
      multiline_mode: multiline_mode,
      parse_handler: parse_handler,
      convert_handler: convert_handler,
      flush_handler: flush_handler,
    )
  end

  # Builds a FileFeed and its watcher.
  def create_file_feed(line_feeder, flush_interval: nil, path: FILE_PATH)
    file_feed = line_feeder.new_file_feed(flush_interval: flush_interval)
    [file_feed, Watcher.new('foo.bar.log', path, file_feed)]
  end

  def emitted_tags
    @router.emits.map { |tag, _, _| tag }
  end

  def emitted_records
    @router.emits.map { |_, _, record| record }
  end

  sub_test_case 'FileFeed#feed_lines' do
    data('without *': { tag: 'tail', tag_prefix: nil, tag_suffix: nil, expected_tag: 'tail' },
         'only *': { tag: '*', tag_prefix: '', tag_suffix: '', expected_tag: 'foo.bar.log' },
         'prefix': { tag: 'pre.*', tag_prefix: 'pre.', tag_suffix: '', expected_tag: 'pre.foo.bar.log' },
         'suffix': { tag: '*.post', tag_prefix: '', tag_suffix: '.post', expected_tag: 'foo.bar.log.post' },
         'prefix and suffix': { tag: 'pre.*.post', tag_prefix: 'pre.', tag_suffix: '.post', expected_tag: 'pre.foo.bar.log.post' },
         'extra * is ignored': { tag: 'pre.*.post*ignore', tag_prefix: 'pre.', tag_suffix: '.post', expected_tag: 'pre.foo.bar.log.post' })
    test 'emits events with the tag built for each watcher' do |data|
      line_feeder = create_feeder(tag: data[:tag], tag_prefix: data[:tag_prefix], tag_suffix: data[:tag_suffix])
      file_feed, tw = create_file_feed(line_feeder)

      assert_true file_feed.feed_lines(['foo', 'bar'], tw)

      assert_equal([data[:expected_tag], data[:expected_tag]], emitted_tags)
      assert_equal([{ 'message' => 'foo' }, { 'message' => 'bar' }], emitted_records)
    end

    test 'adds the path_key field to records' do
      line_feeder = create_feeder(tag: 'tail', path_key: 'path')
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(['foo'], tw)

      assert_equal({ 'message' => 'foo', 'path' => FILE_PATH }, emitted_records[0])
    end

    test 'emits unmatched lines when the parser does not match' do
      line_feeder = create_feeder(tag: 'tail', emit_unmatched_lines: true, parser: NeverMatchingParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(['foo'], tw)

      assert_equal([{ 'unmatched_line' => 'foo' }], emitted_records)
    end

    test 'does not emit anything when the parser does not match' do
      line_feeder = create_feeder(tag: 'tail', parser: NeverMatchingParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      assert_true file_feed.feed_lines(['foo'], tw)

      assert_equal([], @router.emits)
    end

    test 'returns false when the router raises BufferOverflowError' do
      @router.error_to_raise = Fluent::Plugin::Buffer::BufferOverflowError.new('buffer is full')
      line_feeder = create_feeder(tag: 'tail')
      file_feed, tw = create_file_feed(line_feeder)

      assert_false file_feed.feed_lines(['foo'], tw)
    end

    test 'returns true when the router raises an error other than BufferOverflowError' do
      @router.error_to_raise = RuntimeError.new('unexpected error')
      line_feeder = create_feeder(tag: 'tail')
      file_feed, tw = create_file_feed(line_feeder)

      assert_true file_feed.feed_lines(['foo'], tw)
    end

    test 'buffers multiline lines until the next firstline' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(["s test1\n", "f test2\n", "s test3\n"], tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal({ 'message' => "s test1\nf test2" }, emitted_records[0])
      assert_equal("s test3\n", file_feed.line_buffer)
    end

    test 'keeps the buffered line between the feeds of the file' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)
      file_feed.feed_lines(["f test3\n", "s test4\n"], tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal({ 'message' => "s test1\nf test2\nf test3" }, emitted_records[0])
      assert_equal("s test4\n", file_feed.line_buffer)
    end

    test 'passes the watcher of the file to the parser' do
      watchers = []
      parse_handler = ->(lines, tw) {
        watchers << tw
        Fluent::MultiEventStream.new
      }
      line_feeder = create_feeder(tag: 'tail', parse_handler: parse_handler)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(['foo'], tw)

      assert_equal([tw], watchers)
    end

    # The deadline to flush the buffered line starts at the beginning of the
    # parsing of LineFeeder#parse_multilines, like the deprecated
    # LineBufferTimerFlusher did, so a slow parser does not postpone the flush of
    # the buffered line.
    test 'starts the flush timer before the lines are parsed' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true,
                                  parser: SlowFirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0.01)

      file_feed.feed_lines(["s test1\n"], tw)
      file_feed.on_notify(tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal({ 'message' => 's test1' }, emitted_records[0])
      assert_nil file_feed.line_buffer
    end

    # The plugins which override TailInput#parse_multilines without calling super
    # don't start the deadline of the buffered line, like the plugins which didn't
    # call #reset_timer of the deprecated LineBufferTimerFlusher didn't.
    test "does not start the flush timer when the parse handler doesn't" do
      parse_handler = ->(lines, tw) {
        tw.file_feed.line_buffer = lines.join
        Fluent::MultiEventStream.new
      }
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new,
                                  parse_handler: parse_handler)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)

      file_feed.feed_lines(["s test1\n"], tw)
      file_feed.on_notify(tw)

      assert_equal([], @router.emits)
      assert_equal("s test1\n", file_feed.line_buffer)
    end

    data('ignorecase' => [{ 'ignorecase' => 'true' }, 'ERROR:'],
         'no options' => [{}, 'error:'])
    test 'waits for the next line when the value is only the trailing newline' do |(options, prefix)|
      parser = Fluent::Plugin::MultilineParser.new
      parser.configure(config_element('parse', '', { 'format1' => '/^error:\s*(?<msg>.+)$/' }.merge(options)))
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(["#{prefix}\n", "boom\n", "#{prefix} ok\n"], tw)

      assert_equal([{ 'msg' => 'boom' }, { 'msg' => 'ok' }], emitted_records)
    end

    data('blank line' => ['/^(?<msg>.+)$/', ["foo\n", "\n", "bar\n"],
                          [{ 'msg' => 'foo' }, { 'msg' => 'bar' }]],
         'line without a value' => ['/^(?<level>\w+):\s(?<msg>.*)$/', ["info:\n", "error: x\n"],
                                    [{ 'level' => 'error', 'msg' => 'x' }]],
         'lines without a value and \A' => ['/\A(?<level>\w+):\s(?<msg>.*)$/', ["info:\n", "info:\n", "error: x\n", "info: y\n"],
                                            [{ 'level' => 'error', 'msg' => 'x' }, { 'level' => 'info', 'msg' => 'y' }]],
         'optional second line and \z' => ['/\A(?<level>\w+): (?<msg>\w+)(?:\n(?<detail>  .+))?\z/', ["error: x\n", "  at y\n", "error: z\n", "  at w\n"],
                                           [{ 'level' => 'error', 'msg' => 'x', 'detail' => '  at y' }, { 'level' => 'error', 'msg' => 'z', 'detail' => '  at w' }]])
    test 'keeps the events when a line matches only with or only without its newline' do |(format, lines, expected)|
      parser = Fluent::Plugin::MultilineParser.new
      parser.configure(config_element('parse', '', { 'format1' => format }))
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser)
      file_feed, tw = create_file_feed(line_feeder)

      lines.each_slice(2) { |batch| file_feed.feed_lines(batch, tw) }

      assert_equal(expected, emitted_records)
    end

    test 'continues after the joined lines have an invalid time' do
      parser = Fluent::Plugin::MultilineParser.new
      parser.configure(config_element('parse', '', { 'format1' => '/^(?<level>\w+):\s(?<time>\S+)?$/', 'time_format' => '%Y-%m-%d' }))
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(["info:\n", "foo\n", "error: 2027-01-01\n"], tw)

      assert_equal([{ 'level' => 'error' }], emitted_records)
    end
  end

  sub_test_case 'FileFeed#on_notify' do
    test 'flushes the buffered line when the flush interval has passed' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)
      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)

      assert_equal([], @router.emits)

      file_feed.on_notify(tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal({ 'message' => "s test1\nf test2" }, emitted_records[0])
      assert_nil file_feed.line_buffer
    end

    test 'flushes the buffered line even if the wall clock goes backward' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)
      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)

      Timecop.travel(Time.now - 3600) do
        file_feed.on_notify(tw)
      end

      assert_equal({ 'message' => "s test1\nf test2" }, emitted_records[0])
      assert_nil file_feed.line_buffer
    end

    test 'does not flush the buffered line before the flush interval' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 30)
      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)

      file_feed.on_notify(tw)

      assert_equal([], @router.emits)
      assert_equal("s test1\nf test2\n", file_feed.line_buffer)
    end

    test 'does nothing when no line was fed' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)

      file_feed.on_notify(tw)

      assert_equal([], @router.emits)
    end

    test 'does not flush the buffered line when the flush interval is not set' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: nil)
      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)

      file_feed.on_notify(tw)

      assert_equal([], @router.emits)
      assert_equal("s test1\nf test2\n", file_feed.line_buffer)
    end

    test 'does not set the flush interval of a multiline parser without a firstline' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: IncompleteUntilEndParser.new)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)

      file_feed.feed_lines(["test1\n", "test2\n"], tw)
      file_feed.on_notify(tw)

      assert_equal([], @router.emits)
      assert_equal("test1\ntest2\n", file_feed.line_buffer)
    end
  end

  sub_test_case 'FileFeed#close' do
    test 'flushes the buffered line' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)
      file_feed.close(tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal({ 'message' => "s test1\nf test2" }, emitted_records[0])
      assert_nil file_feed.line_buffer
    end

    test 'does nothing when no line was buffered' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.close(tw)

      assert_equal([], @router.emits)
    end
  end

  sub_test_case 'FileFeed#flush_buffer' do
    test 'emits the buffered line' do
      line_feeder = create_feeder(tag: 'tail', path_key: 'path')
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.flush_buffer("foo\n", tw)

      assert_equal('tail', emitted_tags[0])
      assert_equal({ 'message' => 'foo', 'path' => FILE_PATH }, emitted_records[0])
    end

    test 'emits the buffered line as unmatched_line when the parser does not match' do
      line_feeder = create_feeder(tag: 'tail', path_key: 'path', emit_unmatched_lines: true, parser: NeverMatchingParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.flush_buffer("incomplete line\n", tw)

      assert_equal('tail', emitted_tags[0])
      assert_equal({ 'unmatched_line' => 'incomplete line', 'path' => FILE_PATH }, emitted_records[0])
    end

    test 'does not emit anything when emit_unmatched_lines is disabled' do
      line_feeder = create_feeder(tag: 'tail', parser: NeverMatchingParser.new)
      file_feed, tw = create_file_feed(line_feeder)

      file_feed.flush_buffer("incomplete line\n", tw)

      assert_equal([], @router.emits)
    end
  end

  sub_test_case 'invalid UTF-8 with the multiline parser' do
    BAD_LINES = [
      "a:1\n".b, "caf\xE9:2\n".b, "  continued\n".b, "c:3\n".b,
    ].freeze

    def create_multiline_parser(firstline:, format1: '/^(?<key>\w+):(?<value>.*)/')
      conf = { 'format1' => format1 }
      conf['format_firstline'] = firstline if firstline
      Fluent::Plugin::PARSER_REGISTRY.lookup('multiline').new.tap { |parser|
        parser.configure(config_element('parse', '', conf))
      }
    end

    # Lines as in_tail passes them: read from a file, tagged with the configured encoding.
    def lines_with(encoding, lines)
      lines.map { |line| line.dup.force_encoding(encoding) }
    end

    def create_multiline_feed(parser, flush_interval: nil)
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: flush_interval)
      [file_feed, tw]
    end

    data('UTF-8 string with ASCII format_firstline' => [Encoding::UTF_8, '/^\w+:/'],
         'binary string with UTF-8 format_firstline' => [Encoding::ASCII_8BIT, '/^\p{Alpha}+:/'])
    test 'drops the buffered event and the invalid line in firstline?' do |(encoding, firstline)|
      parser = create_multiline_parser(firstline: firstline, format1: '/^(?<key>\p{Alpha}+):(?<value>.*)/')
      file_feed, tw = create_multiline_feed(parser)

      assert_nothing_raised do
        assert_true(file_feed.feed_lines(lines_with(encoding, BAD_LINES), tw))
      end
      # "a:1" is buffered when the invalid line is found, so it is dropped with it.
      # "c:3" stays buffered.
      assert_equal([], emitted_records)

      assert_true(file_feed.feed_lines(lines_with(encoding, ["d:4\n"]), tw))
      assert_equal([{ 'key' => 'c', 'value' => '3' }], emitted_records)
    end

    test 'does not emit a truncated event when the invalid line is a continuation' do
      file_feed, tw = create_multiline_feed(create_multiline_parser(firstline: '/^\w+:/'))
      lines = ["start:1\n", "  valid continuation\n", "  caf\xE9 invalid continuation\n", "next:2\n", "last:3\n"]

      assert_nothing_raised do
        assert_true(file_feed.feed_lines(lines_with(Encoding::UTF_8, lines), tw))
      end
      assert_equal([{ 'key' => 'next', 'value' => '2' }], emitted_records)
    end

    test 'drops the buffer with the invalid line when format_firstline is not set' do
      parser = create_multiline_parser(firstline: nil, format1: '/^(?<key>\w+):(?<value>[^\n]*)/')
      file_feed, tw = create_multiline_feed(parser)

      assert_nothing_raised do
        assert_true(file_feed.feed_lines(lines_with(Encoding::UTF_8, BAD_LINES + ["d:4\n"]), tw))
      end
      assert_equal(
        [{ 'key' => 'a', 'value' => '1' }, { 'key' => 'c', 'value' => '3' }, { 'key' => 'd', 'value' => '4' }],
        emitted_records
      )
    end

    test 'flush_buffer drops the buffer with the invalid line' do
      parser = create_multiline_parser(firstline: '/^\w+:/', format1: '/^(?<key>\p{Alpha}+):(?<value>.*)/')
      file_feed, tw = create_multiline_feed(parser, flush_interval: 0)

      file_feed.feed_lines(lines_with(Encoding::ASCII_8BIT, ["a:1\n", "b:2 caf\xE9\n"]), tw)
      assert_equal([{ 'key' => 'a', 'value' => '1' }], emitted_records)

      assert_nothing_raised { file_feed.on_notify(tw) }
      assert_nil(file_feed.line_buffer)

      file_feed.feed_lines(lines_with(Encoding::ASCII_8BIT, ["d:4\n", "e:5\n"]), tw)
      assert_equal([{ 'key' => 'a', 'value' => '1' }, { 'key' => 'd', 'value' => '4' }], emitted_records)
    end

    test 'flush_buffer rescues ArgumentError from an UTF-8 buffer with invalid bytes' do
      parser = create_multiline_parser(firstline: '/^\w+:/')
      file_feed, tw = create_multiline_feed(parser, flush_interval: 0)

      file_feed.line_buffer = "b:2 caf\xE9\n".dup.force_encoding(Encoding::UTF_8)
      file_feed.reset_timer

      assert_nothing_raised { file_feed.on_notify(tw) }
      assert_nil(file_feed.line_buffer)
      assert_equal([], emitted_records)
    end

    test 'rescues Encoding::CompatibilityError when format_firstline is not set' do
      parser = create_multiline_parser(firstline: nil, format1: '/^(?<key>\p{Alpha}+):(?<value>[^\n]*)/')
      file_feed, tw = create_multiline_feed(parser)

      assert_nothing_raised do
        assert_true(file_feed.feed_lines(lines_with(Encoding::ASCII_8BIT, BAD_LINES + ["d:4\n"]), tw))
      end
      assert_equal(
        [{ 'key' => 'a', 'value' => '1' }, { 'key' => 'c', 'value' => '3' }, { 'key' => 'd', 'value' => '4' }],
        emitted_records
      )
    end

    test 'keeps the buffered event when only the first line check needs a copy of the invalid line' do
      parser = create_multiline_parser(
        firstline: '/^\d{4}-\d{2}-\d{2}/',
        format1: '/^(?<date>\S+) (?<message>.*)/'
      )
      file_feed, tw = create_multiline_feed(parser)
      lines = ["2026-12-01 start\n", "2026-12-02 caf\xE9\n", "  continued\n", "2026-12-03 next\n", "2026-12-04 last\n"]

      assert_nothing_raised do
        assert_true(file_feed.feed_lines(lines_with(Encoding::UTF_8, lines), tw))
      end
      assert_equal(
        [{ 'date' => '2026-12-01', 'message' => 'start' }, { 'date' => '2026-12-03', 'message' => 'next' }],
        emitted_records
      )
    end

    sub_test_case 'errors raised in the block are not rescued' do
      class ErrorParser
        def initialize(has_firstline)
          @has_firstline = has_firstline
        end

        def has_firstline?
          @has_firstline
        end

        def firstline?(text)
          true
        end

        def parse(text, &block)
          block.call(Fluent::EventTime.now, { 'message' => text })
        end
      end

      test 'from the convert handler' do
        convert_handler = ->(_line, _es, _tw) { raise ArgumentError, 'from handler' }
        line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: ErrorParser.new(false), convert_handler: convert_handler)
        file_feed, tw = create_file_feed(line_feeder)

        assert_raise(ArgumentError.new('from handler')) { file_feed.feed_lines(["a\n"], tw) }
      end

      test 'from router.emit in flush_buffer' do
        line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: ErrorParser.new(true))
        file_feed, tw = create_file_feed(line_feeder)
        router = Object.new
        def router.emit(*) = raise(ArgumentError, 'from emit')
        line_feeder.instance_variable_set(:@router_provider, -> { router })

        assert_raise(ArgumentError.new('from emit')) { file_feed.flush_buffer("a\n", tw) }
      end
    end
  end

  sub_test_case 'logging invalid lines' do
    def create_log(level: nil)
      log = Fluent::Test::TestLogger.new
      log.log_event_enabled = true
      log.level = level if level
      log
    end

    def log_event_records
      records = []
      stub(Fluent::Engine).push_log_event { |tag, _time, record| records << record if tag == 'fluent.warn' && record.key?('line') }
      yield
      records
    end

    def create_regexp_parser(expression)
      Fluent::Plugin::PARSER_REGISTRY.lookup('regexp').new.tap { |parser|
        parser.configure(config_element('parse', '', {
          'expression' => expression,
          'time_key' => 'time',
          'time_format' => '%Y-%m-%d',
        }))
      }
    end

    def create_multiline_parser(firstline:, format1: '/^(?<key>\p{Alpha}+):(?<value>.*)/')
      conf = { 'format1' => format1 }
      conf['format_firstline'] = firstline if firstline
      Fluent::Plugin::PARSER_REGISTRY.lookup('multiline').new.tap { |parser|
        parser.configure(config_element('parse', '', conf))
      }
    end

    test 'logs a valid UTF-8 line that fails time_format as valid JSON' do
      log = create_log
      line_feeder = create_feeder(tag: 'tail', parser: create_regexp_parser('/^(?<time>[^ ]+) (?<k>.*)$/'), log: log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["caf\xC3\xA9 bad\n".b, "2026-12-08 ok2\n".b], tw))
      end

      assert_equal([{ 'k' => 'ok2' }], emitted_records)
      assert_equal(1, records.size)
      assert_equal(["café bad", Encoding::UTF_8], [records.first['line'], records.first['line'].encoding])
      assert_equal(Encoding::UTF_8, records.first['error'].encoding)
      assert_include(records.first['error'], 'café')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'logs a line with invalid UTF-8 bytes as valid JSON' do
      log = create_log
      line_feeder = create_feeder(tag: 'tail', parser: create_regexp_parser('/^(?<time>[^ ]+) (?<k>\p{Alpha}+)$/'), log: log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["caf\xE9 bad\n".b, "2026-12-08 ok\n".b], tw))
      end

      assert_equal([{ 'k' => 'ok' }], emitted_records)
      assert_equal(1, records.size)
      assert_equal("caf\xE9 bad".b.dump, records.first['line'])
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'logs only the first 16 KiB of a long line that is not valid UTF-8' do
      line_feeder = create_feeder(tag: 'tail', parser: create_regexp_parser('/^(?<time>[^ ]+) (?<k>.*)$/'), log: create_log)
      file_feed, tw = create_file_feed(line_feeder)
      invalid_line = 'bad '.b + "\xE9".b * 20_000
      valid_line = 'bad ' + 'é' * 20_000
      records = log_event_records do
        assert_true(file_feed.feed_lines([invalid_line + "\n", valid_line.b + "\n"], tw))
      end

      assert_equal([invalid_line.byteslice(0, 16 * 1024).dump + '...', valid_line], records.map { |record| record['line'] })
    end

    test 'logs the line when firstline? fails on an invalid line' do
      log = create_log
      parser = create_multiline_parser(firstline: '/^\p{Alpha}+:/')
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser, log: log)
      file_feed, tw = create_file_feed(line_feeder)
      bad_line = "\xC6\xFC\xCB\xDC\xE9:2\n".b.dup.force_encoding(Encoding::EUC_JP)
      good_lines = ["d:4\n", "e:5\n", "f:6\n"].map { |line| line.b.dup.force_encoding(Encoding::EUC_JP) }
      records = log_event_records do
        assert_true(file_feed.feed_lines([bad_line] + good_lines, tw))
      end

      assert_equal([{ 'key' => 'd', 'value' => '4' }, { 'key' => 'e', 'value' => '5' }], emitted_records)
      assert_equal(1, records.size)
      assert_true(records.first['line'].valid_encoding?)
      assert_equal(bad_line.dump, records.first['line'])
      assert_include(records.first['message'], 'invalid line found, dropping it and the buffered event')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'logs a line that fails to be parsed as valid JSON when format_firstline is not set' do
      log = create_log
      parser = create_multiline_parser(firstline: nil)
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser, log: log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["a:1\n".b, "caf\xE9:2\n".b, "c:3\n".b], tw))
      end

      assert_equal([{ 'key' => 'a', 'value' => '1' }, { 'key' => 'c', 'value' => '3' }], emitted_records)
      assert_equal(1, records.size)
      assert_equal("caf\xE9:2\n".b.dump, records.first['line'])
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'logs the buffered line as valid JSON when it fails to be flushed' do
      log = create_log
      parser = create_multiline_parser(firstline: '/^\w+:/')
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: parser, log: log)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)
      records = log_event_records do
        file_feed.feed_lines(["a:1\n".b, "b:2 caf\xE9\n".b], tw)
        assert_nothing_raised { file_feed.on_notify(tw) }
      end

      assert_equal([{ 'key' => 'a', 'value' => '1' }], emitted_records)
      assert_equal(1, records.size)
      assert_equal("b:2 caf\xE9".b.dump, records.first['line'])
      assert_nothing_raised { JSON.generate(records.first) }
    end

    data('EUC-JP' => Encoding::EUC_JP,
         'Shift_JIS' => Encoding::Shift_JIS)
    test 'logs a line that is valid in the configured encoding as it is' do |encoding|
      log = create_log
      line_feeder = create_feeder(tag: 'tail', parser: create_regexp_parser('/^(?<time>[^ ]+) (?<k>.*)$/'), log: log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["日本 失敗\n".encode(encoding)], tw))
      end

      assert_equal(1, records.size)
      assert_equal('日本 失敗', records.first['line'])
      event = JSON.parse(JSON.generate(records.first))
      assert_equal('日本 失敗', event['line'])
      assert_include(event['error'], '日本')
    end

    test 'logs a line that has no UTF-8 conversion in the configured encoding as valid JSON' do
      log = create_log
      line_feeder = create_feeder(tag: 'tail', parser: create_regexp_parser('/^(?<time>[^ ]+) (?<k>.*)$/'), log: log)
      file_feed, tw = create_file_feed(line_feeder)
      line = "\x87\x40 bad".b.force_encoding(Encoding::Shift_JIS)
      records = log_event_records do
        assert_true(file_feed.feed_lines([line + "\n"], tw))
      end

      assert_equal(1, records.size)
      assert_equal(line.dump, records.first['line'])
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'logs an ASCII line as before' do
      log = create_log
      line_feeder = create_feeder(tag: 'tail', parser: create_regexp_parser('/^(?<time>[^ ]+) (?<k>.*)$/'), log: log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["bad ok\n".b, "2026-12-08 ok2\n".b], tw))
      end

      assert_equal([{ 'k' => 'ok2' }], emitted_records)
      assert_equal(1, records.size)
      assert_equal(["bad ok".b, Encoding::ASCII_8BIT], [records.first['line'], records.first['line'].encoding])
      assert_include(records.first['error'], 'invalid time format')
      assert_nothing_raised { JSON.generate(records.first) }
    end

    test 'keeps reading when the parser raises an exception whose to_s is not a String' do
      log = create_log
      error_class = Class.new(StandardError) { def to_s = 42 }
      parser = create_parser
      stub(parser).parse do |text, &block|
        raise error_class if text == 'bad'
        block.call(Fluent::EventTime.now, { 'k' => text })
      end
      line_feeder = create_feeder(tag: 'tail', parser: parser, log: log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["bad\n".b, "ok\n".b], tw))
      end

      assert_equal([{ 'k' => 'ok' }], emitted_records)
      assert_equal([['bad', 42]], records.map { |record| record.values_at('line', 'error') })
    end

    test 'keeps reading when the message of a parser error freezes its copies' do
      message_class = Class.new(String) do
        def initialize_copy(other)
          super
          freeze
        end
      end
      parser = create_parser
      stub(parser).parse do |text, &block|
        raise ArgumentError, message_class.new('café'.b) if text == 'bad'
        block.call(Fluent::EventTime.now, { 'k' => text })
      end
      line_feeder = create_feeder(tag: 'tail', parser: parser, log: create_log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["bad\n".b, "ok\n".b], tw))
      end

      assert_equal([{ 'k' => 'ok' }], emitted_records)
      assert_equal([['bad', 'café'.b]], records.map { |record| [record['line'], record['error'].b] })
    end

    data('BasicObject' => [-> { BasicObject.new }, []],
         'String whose encoding raises' => [-> { Class.new(String) { def encoding = raise(TypeError) }.new('café'.b) }, [['bad', 'café']]])
    test 'keeps reading when the message of a parser error has its own methods' do |(create_message, warnings)|
      error_class = Class.new(ArgumentError) { define_method(:to_s) { create_message.call } }
      parser = create_parser
      stub(parser).parse do |text, &block|
        raise error_class if text == 'bad'
        block.call(Fluent::EventTime.now, { 'k' => text })
      end
      line_feeder = create_feeder(tag: 'tail', parser: parser, log: create_log)
      file_feed, tw = create_file_feed(line_feeder)
      accepted = nil
      records = log_event_records do
        # test-unit can't print an error caused by such a message, so rescue it here.
        accepted = (file_feed.feed_lines(["bad\n".b, "ok\n".b], tw) rescue false)
      end

      assert_true(accepted)
      assert_equal([{ 'k' => 'ok' }], emitted_records)
      assert_equal(warnings, records.map { |record| record.values_at('line', 'error') })
    end

    data('ASCII' => 'bad value',
         'EUC-JP' => '失敗'.encode(Encoding::EUC_JP))
    test 'logs the message of a parser error itself when it needs no conversion' do |text|
      message = Class.new(String) { def inspect = '[parser diagnostic]' }.new(text)
      parser = create_parser
      stub(parser).parse { raise ArgumentError, message }
      line_feeder = create_feeder(tag: 'tail', parser: parser, log: create_log)
      file_feed, tw = create_file_feed(line_feeder)
      records = log_event_records do
        assert_true(file_feed.feed_lines(["bad\n".b], tw))
      end

      assert_equal(1, records.size)
      assert_equal(text.encode(Encoding::UTF_8), records.first['error'])
      assert_include(records.first['message'], 'error=[parser diagnostic]')
    end

    test 'does not make the fields of the warning when the warn level is disabled' do
      log = create_log(level: 'error')
      converted = false
      error_class = Class.new(ArgumentError) { define_method(:to_s) { converted = true; 'café'.b } }
      parser = create_parser
      stub(parser).parse { raise error_class }
      line_feeder = create_feeder(tag: 'tail', parser: parser, log: log)
      file_feed, tw = create_file_feed(line_feeder)

      assert_true(file_feed.feed_lines(["bad\n".b], tw))

      assert_false(converted)
      assert_empty(log.logs)
    end
  end

  # A plugin which overrides TailInput#setup_watcher may build the deprecated
  # TailWatcher::LineBufferTimerFlusher and pass it to TailWatcher by itself.
  # LineFeeder#feed_lines feeds the lines of such a watcher, keeping the line
  # buffer and the timer of that flusher.
  sub_test_case 'LineFeeder#feed_lines with the deprecated LineBufferTimerFlusher' do
    def create_legacy_flusher_watcher(flush_interval:, path: FILE_PATH, &flush_method)
      flusher = Fluent::Plugin::TailInput::TailWatcher::LineBufferTimerFlusher.new($log, flush_interval, &flush_method)
      [flusher, LegacyWatcher.new('foo.bar.log', path, flusher)]
    end

    test 'parses and emits the lines and keeps the buffered line in the flusher' do
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      flusher, tw = create_legacy_flusher_watcher(flush_interval: 4) { |_tw, _buf| nil }

      assert_true line_feeder.feed_lines(["s test1\n", "f test2\n", "s test3\n"], tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal({ 'message' => "s test1\nf test2" }, emitted_records[0])
      assert_equal("s test3\n", flusher.line_buffer)
    end

    test 'flushes the buffered line with the flush method of the flusher when the flush interval has passed' do
      flushed = []
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)
      flusher, tw = create_legacy_flusher_watcher(flush_interval: 0) { |tw, buf| flushed << [tw.path, buf] }

      line_feeder.feed_lines(["s test1\n", "f test2\n"], tw)
      flusher.on_notify(tw)

      assert_equal([[FILE_PATH, "s test1\nf test2\n"]], flushed)
      assert_nil flusher.line_buffer
    end

    test 'does not start the timer of a multiline parser without a firstline' do
      flushed = []
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: IncompleteUntilEndParser.new)
      flusher, tw = create_legacy_flusher_watcher(flush_interval: 0) { |_tw, buf| flushed << buf }

      line_feeder.feed_lines(["test1\n", "test2\n"], tw)
      flusher.on_notify(tw)

      assert_equal([], flushed)
      assert_equal("test1\ntest2\n", flusher.line_buffer)
    end

    # The deadline of the buffered line starts at the beginning of the parsing of
    # LineFeeder#parse_multilines, like TailInput#parse_multilines did before
    # LineFeeder extracted it, so a slow parser does not postpone the flush.
    test 'starts the flush timer before the lines are parsed' do
      flushed = []
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: SlowFirstlineParser.new)
      flusher, tw = create_legacy_flusher_watcher(flush_interval: 0.01) { |_tw, buf| flushed << buf }

      line_feeder.feed_lines(["s test1\n"], tw)
      flusher.on_notify(tw)

      assert_equal(["s test1\n"], flushed)
    end

    # The plugins which override TailInput#parse_multilines without calling super
    # don't start the timer of the deprecated LineBufferTimerFlusher, like the
    # plugins which didn't call #reset_timer of it didn't.
    test "does not start the flush timer when the parse handler doesn't" do
      flushed = []
      parse_handler = ->(lines, tw) {
        tw.line_buffer_timer_flusher.line_buffer = lines.join
        Fluent::MultiEventStream.new
      }
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new,
                                  parse_handler: parse_handler)
      flusher, tw = create_legacy_flusher_watcher(flush_interval: 0) { |_tw, buf| flushed << buf }

      line_feeder.feed_lines(["s test1\n"], tw)
      flusher.on_notify(tw)

      assert_equal([], flushed)
      assert_equal("s test1\n", flusher.line_buffer)
    end

    test 'emits the events when the watcher has no flusher' do
      line_feeder = create_feeder(tag: 'tail')
      tw = LegacyWatcher.new('foo.bar.log', FILE_PATH, nil)

      assert_true line_feeder.feed_lines(['foo'], tw)

      assert_equal(['tail'], emitted_tags)
      assert_equal([{ 'message' => 'foo' }], emitted_records)
    end
  end

  # TailInput binds its own line processing methods and passes them as handlers,
  # so that the methods overridden by a plugin which inherits TailInput are used
  # instead of the ones of LineFeeder.
  sub_test_case 'handlers injected by TailInput' do
    test 'uses the injected parse_handler' do
      parse_handler = ->(lines, _tw) {
        es = Fluent::MultiEventStream.new
        es.add(Fluent::EventTime.now, { 'custom' => lines.join('|') })
        es
      }
      line_feeder = create_feeder(tag: 'tail', parse_handler: parse_handler)
      file_feed, tw = create_file_feed(line_feeder)

      assert_true file_feed.feed_lines(['foo', 'bar'], tw)

      assert_equal([{ 'custom' => 'foo|bar' }], emitted_records)
    end

    test 'uses the injected convert_handler' do
      converted = []
      convert_handler = ->(line, es, _tw) {
        converted << line
        es.add(Fluent::EventTime.now, { 'custom' => line })
      }
      line_feeder = create_feeder(tag: 'tail', convert_handler: convert_handler)
      file_feed, tw = create_file_feed(line_feeder)

      assert_true file_feed.feed_lines(['foo', 'bar'], tw)

      assert_equal(['foo', 'bar'], converted)
      assert_equal([{ 'custom' => 'foo' }, { 'custom' => 'bar' }], emitted_records)
    end

    test 'uses the injected parse_handler in the multiline mode too' do
      parse_handler = ->(lines, tw) {
        tw.file_feed.line_buffer = lines.join
        Fluent::MultiEventStream.new
      }
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true,
                                  parser: FirstlineParser.new, parse_handler: parse_handler)
      file_feed, tw = create_file_feed(line_feeder)

      assert_true file_feed.feed_lines(["s test1\n"], tw)

      assert_equal([], @router.emits)
      assert_equal("s test1\n", file_feed.line_buffer)
    end

    test 'uses the injected flush_handler when the buffered line is flushed' do
      flushed = []
      flush_handler = ->(tw, buf) { flushed << [tw.path, buf] }
      line_feeder = create_feeder(tag: 'tail', multiline_mode: true,
                                  parser: FirstlineParser.new, flush_handler: flush_handler)
      file_feed, tw = create_file_feed(line_feeder, flush_interval: 0)

      file_feed.feed_lines(["s test1\n", "f test2\n"], tw)
      file_feed.close(tw)

      assert_equal([[FILE_PATH, "s test1\nf test2\n"]], flushed)
    end

    test 'falls back to its own methods when no handler is injected' do
      line_feeder = create_feeder(tag: 'tail')

      assert_equal(line_feeder.method(:parse_singleline), line_feeder.instance_variable_get(:@parse_handler))
      assert_equal(line_feeder.method(:convert_line_to_event), line_feeder.instance_variable_get(:@convert_handler))
      assert_equal(line_feeder.method(:flush_buffer), line_feeder.instance_variable_get(:@flush_handler))

      multiline_feeder = create_feeder(tag: 'tail', multiline_mode: true, parser: FirstlineParser.new)

      assert_equal(multiline_feeder.method(:parse_multilines), multiline_feeder.instance_variable_get(:@parse_handler))
    end
  end
end
