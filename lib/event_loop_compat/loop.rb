#
# EventLoopCompat - PoC compatibility layer for cool.io on top of io-event.
#
# The public API intentionally mimics a small subset of Coolio::Loop:
#
#   loop = EventLoopCompat::Loop.new
#   watcher.attach(loop)
#   loop.run(timeout)   # blocks until stop or no active watchers
#   loop.stop           # can be called from another thread
#
# All selector / fiber / timer operations are executed on the event loop
# thread. Watcher operations issued from other threads are queued and
# applied by the event loop thread. The queue is drained by a control
# fiber parked on a self-pipe, so a command queued just before the loop
# enters select is never lost (Selector#wakeup alone would be, because
# it is a no-op when the loop is not blocked yet).
#

require 'io/event'
require 'io/event/timers'

module EventLoopCompat
  class Loop
    # The io-event selector instance. Only valid while running, and only
    # touched from the event loop thread (except #wakeup).
    attr_reader :selector

    # Called as error_handler.call(watcher, error) when a watcher callback
    # raises. The loop keeps running whatever the handler does.
    attr_accessor :error_handler

    def initialize(error_handler: nil)
      @timers = IO::Event::Timers.new
      @error_handler = error_handler

      @mutex = Mutex.new
      @watchers = []
      @commands = Queue.new

      @selector = nil
      @loop_thread = nil
      @drive_thread = nil
      @running = false
      @stop_requested = false

      @notify_reader = nil
      @notify_writer = nil
      @control = nil
      @inotify = nil
      # Watchers whose runtime was started while the loop is not running
      # (run_once mode), and the runtimes started during such calls.
      @started = {}
      @idle_runtimes = []
      @event_count = 0
    end

    def timers
      @timers
    end

    def running?
      @running
    end

    # All attached watchers. Same meaning as Coolio::Loop#watchers.
    def watchers
      synchronize { @watchers.dup }
    end

    # The shared inotify instance of this loop, created on first use and
    # dropped by Inotify#close when its last watch is removed (see
    # event_loop_compat/inotify.rb). Like libev, all stat watchers of a
    # loop share one inotify fd instead of one per watched path. Returns
    # nil on platforms without inotify.
    def inotify
      return @inotify if @inotify
      # Required lazily: inotify.rb depends on IOWatcher, which depends
      # on Watcher, which requires this file (circular require).
      require 'event_loop_compat/inotify'
      return nil unless Inotify.supported?
      @inotify = begin
        Inotify.new(self)
      rescue StandardError
        nil
      end
    end

    def __inotify_stopped__(instance)
      @inotify = nil if @inotify.equal?(instance)
    end

    def attach(watcher)
      __attach_watcher__(watcher)
    end

    # Internal hook used by the Coolio compatibility layer. Coolio::Loop#attach
    # delegates to Coolio::Watcher#attach, and Coolio::Watcher#attach calls
    # this method back on the loop; keeping the bookkeeping here avoids the
    # recursion that would otherwise happen between those two public methods.
    def __attach_watcher__(watcher)
      if composite_watcher?(watcher)
        # BufferedIO-like objects are not Watchers themselves (they own
        # internal watchers), but Coolio::IO is a watcher and is passed
        # to Loop#attach by the same call sites. Delegate to keep both
        # backends interchangeable.
        watcher.attach(self)
        return self
      end
      unless watcher.respond_to?(:__attached__)
        raise ArgumentError, "#{watcher.class} is not an EventLoopCompat watcher (was cool.io used with the io-event backend?)"
      end
      synchronize do
        return self if @watchers.include?(watcher)
        @watchers << watcher
      end
      watcher.__attached__(self)
      # Runtime resources (timer handles / IO fibers) must be created on
      # the event loop thread. If the loop is not running, run() creates
      # them when it starts.
      defer([:start_runtime, watcher]) if @running
      self
    end

    def detach(watcher)
      if composite_watcher?(watcher)
        watcher.detach
        return self
      end
      removed = synchronize { @watchers.delete(watcher) }
      return self if removed.nil?
      watcher.__detached__
      if @running
        defer([:stop_runtime, watcher])
      else
        @started.delete(watcher)
        watcher.__stop_runtime__(self)
      end
      self
    end

    def enable(watcher)
      return self unless attached_here?(watcher)
      watcher.__enable_flag__
      defer([:start_runtime, watcher]) if @running
      self
    end

    def disable(watcher)
      return self unless attached_here?(watcher)
      watcher.__disable_flag__
      if @running
        defer([:stop_runtime, watcher])
      else
        @started.delete(watcher)
        watcher.__stop_runtime__(self)
      end
      self
    end

    # Run the event loop. +timeout+ is the maximum time to block in each
    # iteration (same meaning as Coolio::Loop#run / libev max_block), so
    # the loop wakes up periodically even when nothing happens.
    #
    # Returns when stop is requested or when no attached watcher is
    # enabled, like Coolio.
    def run(timeout = nil)
      raise "loop already running" if @running
      # A selector left over from run_once mode belongs to the thread
      # that drove it and must not be reused here.
      discard_idle_selector

      initial = synchronize { @watchers.dup }
      raise RuntimeError, "no watchers for this loop" if initial.empty?

      @selector = IO::Event::Selector.new(Fiber.current)
      @loop_thread = Thread.current
      @running = true
      @stop_requested = false

      begin
        # Watchers whose runtime (fiber / timer handle) was started during
        # this run. Detached watchers leave @watchers, so they must be
        # tracked separately to release their resources on exit.
        runtimes = []

        # Self-pipe + control fiber: commands queued from other threads
        # make the read end readable, which is persistent state that
        # select() always observes, unlike Selector#wakeup.
        @notify_reader, @notify_writer = IO.pipe
        @control = Fiber.new do
          loop do
            events = @selector.io_wait(Fiber.current, @notify_reader, IO::READABLE)
            next unless events
            begin
              @notify_reader.read_nonblock(64)
            rescue IO::WaitReadable, EOFError
            end
            begin
              process_commands(runtimes)
            rescue => e
              __error__(nil, e)
            end
          end
        end
        @control.transfer # parks the control fiber in io_wait

        initial.each do |w|
          if w.attached? && w.enabled?
            w.__start_runtime__(self)
            runtimes << w
          end
        end

        while !@stop_requested && active_count > 0
          process_commands(runtimes)
          # Commands processed above may have removed the last watcher,
          # so re-check before blocking in select.
          break if @stop_requested || active_count == 0
          duration = run_duration(timeout)
          select_with_closed_socket_retry(duration)
          @timers.fire
        end
      ensure
        @running = false
        begin
          @selector.close
        rescue => e
          __error__(nil, e)
        end
        @selector = nil
        @loop_thread = nil
        @control = nil
        begin
          @notify_writer.close if @notify_writer
          @notify_reader.close if @notify_reader
        rescue
        end
        @notify_writer = nil
        @notify_reader = nil
        watchers = synchronize { @watchers.dup }
        (watchers + (runtimes || [])).uniq.each do |w|
          w.__run_finished__
        end
      end

      self
    end

    # Same meaning as Coolio::Loop#run_once: run one iteration of the
    # event loop, processing the events that are ready and blocking at
    # most +timeout+ seconds. The counter client uses this to drive its
    # connection from its own thread without running the loop. The
    # counter client may call it from different threads (the mutex only
    # serializes the calls), so when the calling thread changed since
    # the previous call the selector and the watcher fibers of the
    # previous thread are discarded and rebuilt here: io-event fibers
    # cannot be resumed from another thread.
    def run_once(timeout = nil)
      raise "loop is running" if @running
      if @selector && !Thread.current.equal?(@drive_thread)
        discard_idle_selector
      end
      @selector ||= IO::Event::Selector.new(Fiber.current)
      @drive_thread = Thread.current
      @loop_thread = Thread.current
      begin
        synchronize { @watchers.dup }.each do |w|
          next if @started.key?(w)
          if w.attached? && w.enabled?
            w.__start_runtime__(self)
            @started[w] = true
          end
        end
        process_commands(@idle_runtimes)
        duration = run_duration(timeout)
        @event_count = 0
        ready = select_with_closed_socket_retry(duration)
        @event_count += ready.to_i if ready
        @timers.fire
      ensure
        @loop_thread = nil
      end
      @event_count
    end

    # Request the loop to stop. Safe to call from any thread and safe to
    # call twice (unlike Coolio#stop which raises when not running).
    # Returns true if a stop request was newly made.
    def stop
      return false unless @running
      @stop_requested = true
      # The stop request is a persistent flag, but the loop may be about
      # to enter select() without any timer or IO to wake it. Notify the
      # control fiber through the self-pipe so the flag is observed.
      notify
      @selector.wakeup if @selector
      true
    end

    def __error__(watcher, error)
      handler = @error_handler
      return unless handler
      begin
        handler.call(watcher, error)
      rescue
        # errors in the error handler are ignored
      end
    end

    # Internal hook used by watchers that cannot be counted by the selector
    # itself (timer callbacks). run_once reports the total number of events
    # dispatched during its single iteration.
    def __count_event__
      @event_count += 1
    end

    private

    def composite_watcher?(watcher)
      !watcher.respond_to?(:__attached__) && watcher.respond_to?(:attach) && watcher.respond_to?(:attached?)
    end

    # Discard the selector and the watcher runtimes built in run_once
    # mode. They belong to the thread that created them (io-event
    # fibers cannot cross threads), so they must not be reused by a
    # later run() or by run_once from another thread. The watchers
    # themselves stay attached and are started again on the new
    # driving thread.
    def discard_idle_selector
      return unless @selector
      (@started.keys + @idle_runtimes).uniq.each do |w|
        w.__discard_runtime__
      end
      @started.clear
      @idle_runtimes.clear
      begin
        @selector.close
      rescue => e
        __error__(nil, e)
      end
      @selector = nil
      @drive_thread = nil
    end

    def synchronize(&block)
      @mutex.synchronize(&block)
    end

    def attached_here?(watcher)
      synchronize { @watchers.include?(watcher) }
    end

    def active_count
      synchronize { @watchers.count { |w| w.enabled? } }
    end

    def on_loop_thread?
      @loop_thread && Thread.current.equal?(@loop_thread)
    end

    def defer(command)
      @commands << command
      # The selector returns to run() after callbacks on its own thread,
      # where process_commands runs before the next select. Only another
      # thread needs to wake a blocked selector.
      unless on_loop_thread?
        notify
        @selector.wakeup if @selector
      end
    end

    # The self-pipe write is the reliable notification: it persists
    # until the control fiber drains it, so it cannot be lost between
    # queueing and the loop entering select. The write must never
    # block: a full pipe already holds unread bytes, which is itself a
    # pending notification, so skipping the write is safe. EINTR means
    # nothing was written, so it must be retried.
    def notify
      writer = @notify_writer
      return unless writer
      begin
        writer.write_nonblock(".")
      rescue IO::WaitWritable
        # pipe is full: unread bytes are already pending
      rescue Errno::EINTR
        retry
      rescue IOError
        # pipe closed while the loop was shutting down
      end
    end

    def process_commands(runtimes)
      until @commands.empty?
        command = begin
          @commands.pop(true)
        rescue ThreadError
          break
        end
        kind, watcher = command
        case kind
        when :start_runtime
          if watcher.attached? && watcher.enabled?
            watcher.__start_runtime__(self)
            runtimes << watcher unless runtimes.include?(watcher)
          end
        when :stop_runtime
          watcher.__stop_runtime__(self)
        end
      end
    end

    # Never busy-loop: block until the next timer, or until the periodic
    # +timeout+ when given, or forever when neither is given.
    def run_duration(timeout)
      interval = @timers.wait_interval
      duration = timeout
      if interval && (duration.nil? || interval < duration)
        duration = interval
      end
      # A timer may already be due between wait_interval and fire:
      # ::IO.select rejects negative timeouts, so clamp to zero.
      duration && (duration < 0 ? 0.0 : duration)
    end

    def select_with_closed_socket_retry(duration)
      @selector.select(duration)
    rescue Errno::ENOTSOCK
      # Windows reports ENOTSOCK, rather than EBADF, if another thread
      # closes a socket while io-event's Select backend is in IO.select.
      # The next select rebuilds its IO lists and drops closed sockets.
      @selector.select(0)
    end
  end
end
