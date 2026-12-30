#
# Fluentd
#
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#
#        http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
#

require 'fluent/plugin/input'
require 'fluent/clock'
require 'fluent/file_wrapper'

module Fluent::Plugin
  class TailInput < Fluent::Plugin::Input
    class TailWatcher
      class FIFO
        def initialize(encoding, log, max_line_size=nil, encoding_to_convert=nil)
          @buffer = ''.force_encoding(encoding)
          @eol = "\n".encode(encoding).freeze
          @encoding_to_convert = encoding_to_convert
          @max_line_size = max_line_size
          @skip_current_line = false
          @skipping_current_line_bytesize = 0
          @log = log
        end

        attr_reader :buffer, :max_line_size

        def <<(chunk)
          @buffer << chunk
        end

        def convert(s)
          if @encoding_to_convert
            s.encode!(@encoding_to_convert)
          else
            s
          end
        rescue
          s.encode!(@encoding_to_convert, :invalid => :replace, :undef => :replace)
        end

        def read_lines(lines)
          idx = @buffer.index(@eol)
          has_skipped_line = false

          until idx.nil?
            # Using freeze and slice is faster than slice!
            # See https://github.com/fluent/fluentd/pull/2527
            @buffer.freeze
            slice_position = idx + 1
            rbuf = @buffer.slice(0, slice_position)
            @buffer = @buffer.slice(slice_position, @buffer.size - slice_position)
            idx = @buffer.index(@eol)

            is_long_line = @max_line_size && (
              @skip_current_line || rbuf.bytesize > @max_line_size
            )

            if is_long_line
              @log.warn "received line length is longer than #{@max_line_size}"
              if @skip_current_line
                @log.debug("The continuing line is finished. Finally discarded data: ") { convert(rbuf).chomp }
              else
                @log.debug("skipped line: ") { convert(rbuf).chomp }
              end
              has_skipped_line = true
              @skip_current_line = false
              @skipping_current_line_bytesize = 0
              next
            end

            lines << convert(rbuf)
          end

          is_long_current_line = @max_line_size && (
            @skip_current_line || @buffer.bytesize > @max_line_size
          )

          if is_long_current_line
            @log.debug(
              "The continuing current line length is longer than #{@max_line_size}." +
              " The received data will be discarded until this line is finished." +
              " Discarded data: "
            ) { convert(@buffer).chomp }
            @skip_current_line = true
            @skipping_current_line_bytesize += @buffer.bytesize
            @buffer.clear
          end

          return has_skipped_line
        end

        def reading_bytesize
          return @skipping_current_line_bytesize if @skip_current_line
          @buffer.bytesize
        end
      end

      class IOHandler
        BYTES_TO_READ = 64 * 1024
        SHUTDOWN_TIMEOUT = 5
        ASYNC_PENDING = :async_pending

        class ReadBytesLimitState
          attr_writer :on_empty

          def initialize
            @start_reading_time = nil
            @number_bytes_read = 0
            @readers = []
            @watchers = []
            @mutex = Mutex.new
          end

          def add_watcher(watcher)
            @mutex.synchronize do
              @watchers << watcher unless @watchers.include?(watcher)
            end
          end

          def delete_watcher(watcher)
            empty = @mutex.synchronize do
              @watchers.delete(watcher)
              empty_without_lock?
            end
            @on_empty.call if empty && @on_empty
          end

          def register_reader(reader)
            @mutex.synchronize do
              @readers << reader unless @readers.include?(reader)
            end
          end

          def unregister_reader(reader)
            empty = @mutex.synchronize do
              @readers.delete(reader)
              empty_without_lock?
            end
            @on_empty.call if empty && @on_empty
          end

          def start_reading
            @mutex.synchronize do
              @start_reading_time ||= Fluent::Clock.now
            end
          end

          def add_bytes(bytes)
            @mutex.synchronize do
              @number_bytes_read += bytes
            end
          end

          def limit_reached?(limit, reader, log: nil, path: nil, priority: true, shared_window: true)
            return false if limit < 0

            @mutex.synchronize do
              reset_window if shared_window && window_expired?

              active_reader = @readers.find { |registered_reader| registered_reader.priority_active? }
              return true if priority && reader && active_reader && active_reader != reader
              return false if @number_bytes_read < limit

              @start_reading_time ||= Fluent::Clock.now
              time_spent_reading = Fluent::Clock.now - @start_reading_time
              log&.debug("time_spent_reading: #{time_spent_reading} #{path}")

              if time_spent_reading < 1
                true
              else
                reset_window
                false
              end
            end
          end

          private

          def empty_without_lock?
            @readers.empty? && @watchers.empty?
          end

          def window_expired?
            @start_reading_time && Fluent::Clock.now - @start_reading_time >= 1
          end

          def reset_window
            @start_reading_time = nil
            @number_bytes_read = 0
          end
        end

        attr_accessor :shutdown_timeout

        def initialize(watcher, path:, read_lines_limit:, read_bytes_limit_per_second:, read_bytes_limit_state: nil, shared_read_bytes_limit: false, max_line_size: nil, log:, open_on_every_update:, encoding: Encoding::ASCII_8BIT, encoding_to_convert: nil, metrics:, open_file: nil, on_group_limit: nil, &receive_lines)
          @watcher = watcher
          @path = path
          @read_lines_limit = read_lines_limit
          @read_bytes_limit_per_second = read_bytes_limit_per_second
          @receive_lines = receive_lines
          @on_group_limit = on_group_limit
          @open_on_every_update = open_on_every_update
          @open_file = open_file
          @link_refused = false
          @encoding = encoding
          @fifo = FIFO.new(encoding, log, max_line_size, encoding_to_convert)
          @lines = []
          @io = nil
          @notify_mutex = Mutex.new
          @log = log
          @read_bytes_limit_state = read_bytes_limit_state || ReadBytesLimitState.new
          @shared_read_bytes_limit = shared_read_bytes_limit
          @read_bytes_limit_state.register_reader(self) if @shared_read_bytes_limit
          @shutdown_start_time = nil
          @shutdown_timeout = SHUTDOWN_TIMEOUT
          @shutdown_mutex = Mutex.new
          @eof = false
          @discarded = false
          @read_error = false
          @metrics = metrics
          @async_pending = false
          @notify_pending = false
          @pending_position = nil
          @pending_read_more = false
          @final_shutdown_read_started = false
          @last_read_position = nil
          @read_inode = nil
          @read_end = 0

          @log.info "following tail of #{@path}"
        end

        def group_watcher
          @watcher.group_watcher
        end

        def on_notify
          @notify_mutex.synchronize { handle_notify }
        end

        def ready_to_shutdown(shutdown_start_time = nil)
          @shutdown_mutex.synchronize {
            @shutdown_start_time =
              shutdown_start_time || Fluent::Clock.now
          }
        end

        def close
          if @io && !@io.closed?
            @io.close
            @io = nil
            @metrics.closed.inc
          end
        end

        def discard
          return if @discarded

          @discarded = true
          close
          @read_bytes_limit_state.unregister_reader(self)
        end

        def opened?
          !!@io
        end

        # True when this handler has read the file of +stat+ to its end and has
        # handed over every complete line read from it. It uses only the state of
        # this handler, not the position entry, which another watcher of the same
        # path may update.
        def read_to_end?(stat)
          !@async_pending && @lines.empty? && !@read_inode.nil? &&
            stat.ino == @read_inode && stat.size <= @read_end
        end

        def eof?
          @eof
        end

        def drained?
          @eof && @lines.empty? && !@async_pending
        end

        def work_left?
          return true unless @lines.empty? && !@async_pending

          if @io && !@io.closed?
            begin
              return @io.stat.size > @io.pos
            rescue
              return !@eof
            end
          end

          !@eof
        end

        def priority_active?
          work_left?
        end

        def final_shutdown_read_timed_out?
          final_shutdown_read? && @final_shutdown_read_started && should_shutdown_now?
        end

        def pending?
          @async_pending
        end

        # Completes a receive callback that returned ASYNC_PENDING. The caller
        # must invoke TailWatcher#on_notify when this returns true.
        def complete_async(success)
          @notify_mutex.synchronize do
            raise 'no asynchronous receive is pending' unless @async_pending

            begin
              if success
                @watcher.pe.update_pos(@pending_position)
                @lines.clear
              end
              should_notify = (success && @pending_read_more) || @notify_pending
              @pending_read_more = false if success
              should_notify
            rescue => error
              @log.error error.to_s
              @log.error_backtrace
              @notify_pending
            ensure
              @async_pending = false
              @notify_pending = false
              @pending_position = nil
            end
          end
        end

        private

        def final_shutdown_read?
          @shared_read_bytes_limit && @watcher.detached? && @watcher.rotate_wait? && @watcher.shutting_down?
        end

        def limit_bytes_per_second_reached?
          return false if final_shutdown_read?

          priority = @shutdown_mutex.synchronize { @shutdown_start_time.nil? }
          @read_bytes_limit_state.limit_reached?(@read_bytes_limit_per_second, self, log: @log, path: @watcher.path, priority: priority, shared_window: @shared_read_bytes_limit)
        end

        def should_shutdown_now?
          # Ensure to read all remaining lines, but abort immediately if it
          # seems to take too long time.
          @shutdown_mutex.synchronize {
            return false if @shutdown_start_time.nil?
            return Fluent::Clock.now - @shutdown_start_time > @shutdown_timeout
          }
        end

        def handle_notify
          if @async_pending
            @notify_pending = true
            return
          end

          # A notification may arrive while a rejected batch is waiting for capacity.
          @pending_read_more = true unless @lines.empty?

          byte_limit_reached = limit_bytes_per_second_reached?
          group_limit_reached = group_watcher&.limit_lines_reached?(@path)
          if byte_limit_reached || group_limit_reached
            @on_group_limit&.call(@watcher) if group_limit_reached
            if byte_limit_reached && !group_limit_reached && @shared_read_bytes_limit &&
                !(@read_error && path_points_to_another_file?)
              preserve_io
              @read_error = false if @io
              @eof = false unless eof_current?
            end
            @metrics.throttled.inc
            return
          end

          with_io do |io|
            iobuf = ''.force_encoding(@encoding)
            begin
              read_more = false
              has_skipped_line = false
              retried_lines = !@lines.empty?

              if !io.nil? && @lines.empty?
                @final_shutdown_read_started = true if final_shutdown_read?

                begin
                  while true
                    @read_bytes_limit_state.start_reading
                    group_watcher&.update_reading_time(@path)

                    data = io.readpartial(BYTES_TO_READ, iobuf)
                    @eof = false
                    @read_bytes_limit_state.add_bytes(data.bytesize)
                    @fifo << data

                    n_lines_before_read = @lines.size
                    has_skipped_line = @fifo.read_lines(@lines) || has_skipped_line
                    @last_read_position = io.pos - @fifo.reading_bytesize
                    group_watcher&.update_lines_read(@path, @lines.size - n_lines_before_read)

                    group_watcher_limit = group_watcher&.limit_lines_reached?(@path)
                    @log.debug "Reading Limit exceeded #{@path} #{group_watcher.number_lines_read}" if group_watcher_limit

                    if group_watcher_limit || limit_bytes_per_second_reached? || should_shutdown_now?
                      # A full chunk can leave more lines unread even without another append.
                      @on_group_limit&.call(@watcher) if group_watcher_limit
                      # Just get out from tailing loop.
                      @metrics.throttled.inc if group_watcher_limit || limit_bytes_per_second_reached?
                      read_more = false
                      break
                    end

                    if @lines.size >= @read_lines_limit
                      # not to use too much memory in case the file is very large
                      read_more = true
                      break
                    end
                  end
                rescue EOFError
                  @eof = true
                ensure
                  iobuf.clear
                  @read_end = io.pos
                end
              end

              position = @last_read_position || (io.pos - @fifo.reading_bytesize if io)
              if @lines.empty?
                @watcher.pe.update_pos(position) if has_skipped_line && position
              else
                received = @receive_lines.call(@lines, @watcher)
                if received == ASYNC_PENDING
                  @pending_position = position
                  @pending_read_more ||= read_more
                  @async_pending = true
                  read_more = false
                elsif received
                  resume_position = position + @fifo.reading_bytesize if position
                  if position
                    @watcher.pe.update_pos(position)
                    io.seek(resume_position) if io && io.pos < resume_position
                  end
                  @lines.clear
                  @pending_read_more = false
                  if retried_lines && final_shutdown_read? && !should_shutdown_now? && !group_watcher&.limit_lines_reached?(@path)
                    read_more = true
                  end
                else
                  # A rejected worker submission must retain the continuation for retry.
                  @pending_read_more ||= read_more
                  read_more = false
                end
              end
            end while read_more
          end
        end

        def preserve_io
          @io = open if @io.nil?
        rescue WatcherSetupError => e
          close
          @eof = true
          raise e
        rescue
          @log.error $!.to_s
          @log.error_backtrace
          close
          @eof = true
        end

        def eof_current?
          return false unless @eof
          return true unless @io && !@io.closed?

          @io.stat.size <= @io.pos
        rescue
          true
        end

        def path_points_to_another_file?
          Fluent::FileWrapper.stat(@path).ino != (@read_inode || @watcher.pe.read_inode)
        rescue Errno::ENOENT
          true
        rescue
          false
        end

        def open
          io = @open_file ? @open_file.call(@path) : Fluent::FileWrapper.open(@path)
          # Warn again if the path becomes a link again.
          @link_refused = false
          io.seek(@watcher.pe.read_pos + @fifo.reading_bytesize)
          # On Windows, FileWrapper gives the IO an #ino that matches FileWrapper.stat.
          inode = io.respond_to?(:ino) ? io.ino : io.stat.ino
          # On a rejected batch the position entry still points before the lines
          # we read. Reopening to deliver them must not rewind the read offset.
          @read_end = io.pos if @lines.empty? || inode != @read_inode
          @read_inode = inode
          @metrics.opened.inc
          io
        rescue RangeError
          io.close if io
          raise WatcherSetupError, "seek error with #{@path}: file position = #{@watcher.pe.read_pos.to_s(16)}, reading bytesize = #{@fifo.reading_bytesize.to_s(16)}"
        rescue Errno::EACCES => e
          @log.warn "#{e}"
          nil
        rescue Errno::ENOENT
          nil
        rescue SymlinkRefusedError
          # This is tried again on each notification, so log it once.
          @log.warn "#{@path} is not opened because it is a symbolic link, or is in a directory which is a symbolic link, and follow_symlinks is false." unless @link_refused
          @link_refused = true
          nil
        end

        def with_io
          if @read_error && @watcher.rotate_wait? && path_points_to_another_file?
            yield nil
            return
          end

          if @open_on_every_update
            io = open
            begin
              yield io
            ensure
              io.close unless io.nil?
            end
          else
            @io ||= open
            yield @io
            @eof = true if @io.nil?
          end
          @read_error = false
        rescue WatcherSetupError => e
          close
          @eof = true
          @read_error = true if @shared_read_bytes_limit
          raise e
        rescue
          @log.error $!.to_s
          @log.error_backtrace
          close
          @eof = true
          @read_error = true if @shared_read_bytes_limit
        end
      end

      class NullIOHandler
        def initialize
        end

        def ready_to_shutdown(shutdown_start_time = nil)
        end

        def io
        end

        def on_notify
        end

        def close
        end

        def opened?
          false
        end

        def eof?
          true
        end

        def eof_since?(time)
          true
        end

        def discard
        end

        def drained?
          true
        end

        def pending?
          false
        end
      end
    end
  end
end
