# Run from the repository root. See docs/io-event-coolio-compatibility.md.
require 'fluent/test'
require 'fluent/test/driver/input'
require 'fluent/plugin/in_http'
require 'fluent/plugin/in_tail'
require 'fluent/engine'
require 'json'
require 'logger'
require 'net/http'
require 'open3'
require 'socket'
require 'tempfile'
require 'timeout'

backend = Fluent::PluginHelper::EventLoop::EVENT_LOOP_BACKEND
abort 'Unexpected backend' unless backend.to_s == ENV.fetch('FLUENTD_EVENT_LOOP_BACKEND')
compat = defined?(EventLoopCompat::Loop) && Coolio::Loop < EventLoopCompat::Loop
abort 'Unexpected Coolio implementation' unless !!compat == (backend == :io_event_compat)
puts [RUBY_DESCRIPTION, backend, Coolio::Loop.instance_method(:run).source_location,
      Gem.loaded_specs.values_at('cool.io', 'io-event').compact.map(&:full_name)].inspect

def measure(driver, count)
  driver.instance_start
  run = yield
  GC.start
  start = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  cpu = Process.clock_gettime(Process::CLOCK_PROCESS_CPUTIME_ID)
  result = run.call
  cpu = Process.clock_gettime(Process::CLOCK_PROCESS_CPUTIME_ID) - cpu
  wall = Process.clock_gettime(Process::CLOCK_MONOTONIC) - start
  raise "Unexpected record count #{driver.record_count}" unless driver.record_count == count + 1
  puts JSON.generate(plugin: driver.instance.class.name, count: count, wall: wall, cpu: cpu, rps: result)
ensure
  driver.instance_shutdown(log: Logger.new(File::NULL))
  Fluent::Engine.stop
end

def http
  Fluent::Test.setup
  port = TCPServer.open('127.0.0.1', 0) { |s| s.addr[1] }
  url = "http://127.0.0.1:#{port}/bench"
  driver = Fluent::Test::Driver::Input.new(Fluent::Plugin::HttpInput).configure(
    "port #{port}\nbind 127.0.0.1\nkeepalive_timeout 5\nuse_204_response false\n")
  Tempfile.create(['bench', '.json']) do |file|
    body = JSON.generate('message' => 'x' * 96)
    file.write(body)
    file.flush
    measure(driver, 8000) do
      raise unless Net::HTTP.post(URI(url), body, 'Content-Type' => 'application/json').code == '200'
      lambda do
        output, error, status = Open3.capture3('ab', '-k', '-n', '8000', '-c', '8', '-p', file.path,
                                               '-T', 'application/json', url)
        raise error + output unless status.success? && output.match?(/^Failed requests:\s+0$/) && !output.include?('Non-2xx responses:')
        Float(output[/Requests per second:\s+([\d.]+)/, 1])
      end
    end
  end
end

def tail
  Fluent::Test.setup
  Tempfile.create('tail') do |file|
    driver = Fluent::Test::Driver::Input.new(Fluent::Plugin::TailInput).configure(
      "path #{file.path}\ntag bench\nread_from_head true\n<parse>\n@type none\n</parse>\n")
    batch = ("x" * 111 + "\n") * 1024
    file.sync = true
    file.write("warmup\n")
    measure(driver, 128 * 1024) do
      Timeout.timeout(10) { sleep 0.001 until driver.record_count == 1 }
      lambda do
        128.times do
          file.write(batch)
          sleep 0.001
        end
        Timeout.timeout(10) { sleep 0.001 until driver.record_count >= 128 * 1024 + 1 }
        nil
      end
    end
  end
end

Integer(ENV.fetch('REPEATS', '5')).times do
  http
  tail
end
