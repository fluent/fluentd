require_relative '../helper'

require 'test-unit'
require 'win32/event' if Fluent.windows?

require 'fluent/command/ctl'

class TestFluentdCtl < ::Test::Unit::TestCase
  def assert_win32_event(event_name, command, pid_or_svcname)
    event = Win32::Event.new(event_name)
    ipc = Win32::Ipc.new(event.handle)
    ret = Win32::Ipc::TIMEOUT

    wait_thread = Thread.new do
      ret = ipc.wait(1)
    end
    Fluent::Ctl.new([command, pid_or_svcname]).call
    wait_thread.join
    assert_equal(Win32::Ipc::SIGNALED, ret)
  end

  data("shutdown" => ["shutdown", "TERM", ""],
       "restart" => ["restart", "HUP", "HUP"],
       "flush" => ["flush", "USR1", "USR1"],
       "reload" => ["reload", "USR2", "USR2"])
  def test_commands(data)
    command, signal, event_suffix = data

    if Fluent.windows?
      event_name = "fluentd_54321"
      event_name << "_#{event_suffix}" unless event_suffix.empty?
      assert_win32_event(event_name, command, "54321")
    else
      got_signal = false
      Signal.trap(signal) do
        got_signal = true
      end
      Fluent::Ctl.new([command, Process.pid.to_s]).call
      assert_true(got_signal)
    end
  end

  data("shutdown" => ["shutdown", ""],
       "restart" => ["restart", "HUP"],
       "flush" => ["flush", "USR1"],
       "reload" => ["reload", "USR2"])
  def test_commands_with_winsvcname(data)
    omit "Only for Windows" unless Fluent.windows?
    omit "Need ffi 1.17.3 or later but blocked by https://github.com/chef/ffi-win32-extensions/issues/14" if Gem::Version.new(FFI::VERSION) < Gem::Version.new("1.17.3")

    command, event_suffix = data
    event_name = "testfluentdwinsvc"
    event_name << "_#{event_suffix}" unless event_suffix.empty?

    assert_win32_event(event_name, command, "testfluentdwinsvc")
  end

  data("not a number" => [["shutdown", "abc"], "Error: Invalid PID: abc"],
       "zero" => [["shutdown", "0"], "Error: Invalid PID: 0"],
       "leading zero" => [["shutdown", "0123"], "Error: Invalid PID: 0123"],
       "digits on the first line" => [["shutdown", "123\nabc"], "Error: Invalid PID: 123\nabc"],
       "digits on the second line" => [["shutdown", "abc\n123"], "Error: Invalid PID: abc\n123"],
       "two trailing newlines" => [["shutdown", "123\n\n"], "Error: Invalid PID: 123\n\n"],
       "no PID" => [["shutdown"], "Error: PID isn't specified!"])
  def test_invalid_pid(data)
    omit "Windows accepts a service name instead of a PID" if Fluent.windows?

    argv, message = data
    out = capture_stdout do
      e = assert_raise(SystemExit) do
        Fluent::Ctl.new(argv)
      end
      assert_equal(1, e.status)
    end
    assert_include(out, message)
  end

  data("unknown option" => ["--foo", "Error: invalid option: --foo"],
       "negative PID" => ["-1", "Error: invalid option: -1"])
  def test_invalid_option(data)
    argument, message = data
    out = capture_stdout do
      e = assert_raise(SystemExit) do
        Fluent::Ctl.new(["shutdown", argument])
      end
      assert_equal(1, e.status)
    end
    assert_include(out, "Usage:")
    assert_include(out, message)
  end

  def test_pid_with_trailing_newline
    omit "Windows accepts a service name instead of a PID" if Fluent.windows?

    # The PID file that `fluentd --daemon` writes ends with a newline.
    mock(Process).kill(:USR1, Process.pid) { 1 }
    assert_nothing_raised do
      Fluent::Ctl.new(["flush", "#{Process.pid}\n"]).call
    end
  end

  data("process not found" => Errno::ESRCH.new,
       "permission denied" => Errno::EPERM.new,
       "access denied" => Errno::EACCES.new,
       "out of range" => RangeError.new("PID out of range"))
  def test_signal_error(error)
    omit "Windows uses events instead of signals" if Fluent.windows?

    mock(Process).kill(:USR1, 54321) { raise error }
    out = capture_stdout do
      e = assert_raise(SystemExit) do
        Fluent::Ctl.new(["flush", "54321"]).call
      end
      assert_equal(1, e.status)
    end
    assert_equal("Error: #{error.message}\n", out)
  end

  def test_default_winsvc_name
    omit "Only for Windows" unless Fluent.windows?

    ctl = assert_nothing_raised do
      Fluent::Ctl.new(["shutdown"])
    end
    mock(ctl).call_winsvc_control_code("shutdown", "fluentdwinsvc") { true }
    ctl.call
  end
end
