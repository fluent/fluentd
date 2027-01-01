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

module Fluent::Plugin
  class TcpInput < Input
    Fluent::Plugin.register_input('tcp', self)

    helpers :server, :parser, :extract, :compat_parameters

    MAX_LOGGED_MESSAGE_LENGTH = 16 * 1024

    desc 'Tag of output events.'
    config_param :tag, :string
    desc 'The port to listen to.'
    config_param :port, :integer, default: 5170
    desc 'The bind address to listen to.'
    config_param :bind, :string, default: '0.0.0.0'

    desc "The field name of the client's hostname."
    config_param :source_host_key, :string, default: nil, deprecated: "use source_hostname_key instead."
    desc "The field name of the client's hostname."
    config_param :source_hostname_key, :string, default: nil
    desc "The field name of the client's address."
    config_param :source_address_key, :string, default: nil

    # Setting default to nil for backward compatibility
    desc "The max bytes of message."
    config_param :message_length_limit, :size, default: nil

    config_param :blocking_timeout, :time, default: 0.5

    desc 'The payload is read up to this character.'
    config_param :delimiter, :string, default: "\n" # syslog family add "\n" to each message and this seems only way to split messages in tcp stream
    desc 'Check the remote connection is still available by sending a keepalive packet if this value is true.'
    config_param :send_keepalive_packet, :bool, default: false

    # in_forward like host/network restriction
    config_section :security, required: false, multi: false do
      config_section :client, param_name: :clients, required: true, multi: true do
        desc 'The IP address or host name of the client'
        config_param :host, :string, default: nil
        desc 'Network address specification'
        config_param :network, :string, default: nil
      end
    end

    def configure(conf)
      compat_parameters_convert(conf, :parser)
      parser_config = conf.elements('parse').first
      unless parser_config
        raise Fluent::ConfigError, "<parse> section is required."
      end
      extract_config = conf.elements('extract').first
      # It can also be nil or :default, e.g. with "#{use_nil}"
      if extract_config && extract_config['time_format'].is_a?(String)
        extract_config['time_type'] ||= 'string'
      end
      super
      raise Fluent::ConfigError, "'delimiter' parameter must not be empty" if @delimiter.empty?
      @_event_loop_blocking_timeout = @blocking_timeout
      @source_hostname_key ||= @source_host_key if @source_host_key

      @nodes = nil
      if @security
        @nodes = []
        @security.clients.each do |client|
          if client.host && client.network
            raise Fluent::ConfigError, "both of 'host' and 'network' are specified for client"
          end
          if !client.host && !client.network
            raise Fluent::ConfigError, "Either of 'host' and 'network' must be specified for client"
          end
          source = nil
          if client.host
            begin
              source = IPSocket.getaddress(client.host)
            rescue SocketError
              raise Fluent::ConfigError, "host '#{client.host}' cannot be resolved"
            end
          end
          source_addr = begin
                          IPAddr.new(source || client.network)
                        rescue ArgumentError
                          raise Fluent::ConfigError, "network '#{client.network}' address format is invalid"
                        end
          @nodes.push(source_addr)
        end
      end

      @parser = parser_create(conf: parser_config)
      # The parser returns the current time by default for a record without time, which hides time_key of <extract>.
      # Do not set this in parser_config, because some parsers (e.g. multiline) also pass it to an inner parser.
      if @_extract_time_key && !parser_config.has_key?('estimate_current_event') && @parser.respond_to?(:estimate_current_event=)
        @parser.estimate_current_event = false
      end
    end

    def multi_workers_ready?
      true
    end

    def zero_downtime_restart_ready?
      true
    end

    def start
      super

      log.info "listening tcp socket", bind: @bind, port: @port
      # The received data is binary (ASCII-8BIT), so match the delimiter as bytes.
      delimiter = @delimiter.b
      del_size = delimiter.bytesize
      # A partial delimiter does not count toward the message length limit.
      buffer_limit = @message_length_limit + del_size - 1 if @message_length_limit
      if @_extract_enabled && @_extract_tag_key
        server_create_connection(:in_tcp_server_single_emit, @port, bind: @bind, resolve_name: !!@source_hostname_key, send_keepalive_packet: @send_keepalive_packet) do |conn|
          discard_till_next_delimiter = false
          conn.data do |data|
            unless check_client(conn)
              conn.close
              next
            end

            buf = conn.buffer
            search_pos = [buf.length - del_size + 1, 0].max
            buf << data
            pos = 0
            while i = buf.index(delimiter, search_pos)
              msg = buf[pos...i]
              pos = search_pos = i + del_size

              if discard_till_next_delimiter
                discard_till_next_delimiter = false
                next
              end

              if !@message_length_limit.nil? && @message_length_limit < msg.bytesize
                log.info "The received data is larger than 'message_length_limit', dropped:", limit: @message_length_limit, size: msg.bytesize
                log.on_debug { log.debug "The received data is larger than 'message_length_limit':", head: msg[...32].dump }
                next
              end

              parse_message(msg) do |time, record|
                unless record && (time || @_extract_time_key)
                  log.on_warn { warn_pattern_not_matched(msg) }
                  next
                end

                tag = extract_tag_from_record(record)
                tag ||= @tag
                next unless time ||= extract_time(record, msg)

                record[@source_address_key] = conn.remote_addr if @source_address_key
                record[@source_hostname_key] = conn.remote_host if @source_hostname_key
                router.emit(tag, time, record)
              end
            end
            buf.slice!(0, pos) if pos > 0
            # Discard an oversized message without waiting for its delimiter.
            if buffer_limit && buf.bytesize > buffer_limit
              # The rest of a long message fills the buffer again on each read, so log only the first clear.
              unless discard_till_next_delimiter
                log.info "The buffer size exceeds 'message_length_limit', cleared:", limit: @message_length_limit, size: buf.bytesize
                log.on_debug { log.debug "The buffer size exceeds 'message_length_limit':", head: buf[...32].dump }
              end
              # Don't clear all of it. The last bytes can be the first part of a delimiter split between reads.
              buf.slice!(0, buf.bytesize - (del_size - 1))
              # We should discard the subsequent data until the next delimiter comes.
              discard_till_next_delimiter = true
              next
            end
          end
        end
      else
        server_create_connection(:in_tcp_server_batch_emit, @port, bind: @bind, resolve_name: !!@source_hostname_key, send_keepalive_packet: @send_keepalive_packet) do |conn|
          discard_till_next_delimiter = false
          conn.data do |data|
            unless check_client(conn)
              conn.close
              next
            end

            buf = conn.buffer
            search_pos = [buf.length - del_size + 1, 0].max
            buf << data
            pos = 0
            es = Fluent::MultiEventStream.new
            while i = buf.index(delimiter, search_pos)
              msg = buf[pos...i]
              pos = search_pos = i + del_size

              if discard_till_next_delimiter
                discard_till_next_delimiter = false
                next
              end

              if !@message_length_limit.nil? && @message_length_limit < msg.bytesize
                log.info "The received data is larger than 'message_length_limit', dropped:", limit: @message_length_limit, size: msg.bytesize
                log.on_debug { log.debug "The received data is larger than 'message_length_limit':", head: msg[...32].dump }
                next
              end

              parse_message(msg) do |time, record|
                unless record && (time || @_extract_time_key)
                  log.on_warn { warn_pattern_not_matched(msg) }
                  next
                end

                next unless time ||= extract_time(record, msg)

                record[@source_address_key] = conn.remote_addr if @source_address_key
                record[@source_hostname_key] = conn.remote_host if @source_hostname_key
                es.add(time, record)
              end
            end
            router.emit_stream(@tag, es) unless es.empty?
            buf.slice!(0, pos) if pos > 0
            # Discard an oversized message without waiting for its delimiter.
            if buffer_limit && buf.bytesize > buffer_limit
              # The rest of a long message fills the buffer again on each read, so log only the first clear.
              unless discard_till_next_delimiter
                log.info "The buffer size exceeds 'message_length_limit', cleared:", limit: @message_length_limit, size: buf.bytesize
                log.on_debug { log.debug "The buffer size exceeds 'message_length_limit':", head: buf[...32].dump }
              end
              # Don't clear all of it. The last bytes can be the first part of a delimiter split between reads.
              buf.slice!(0, buf.bytesize - (del_size - 1))
              # We should discard the subsequent data until the next delimiter comes.
              discard_till_next_delimiter = true
              next
            end
          end
        end
      end
    end

    private

    def parse_message(msg)
      block_failed = false
      @parser.parse(msg) do |time, record|
        yield time, record
      rescue Exception
        block_failed = true
        raise
      end
    rescue => e
      # An error raised in the block is not a parser error.
      raise if block_failed

      log.on_warn { log.warn "failed to parse message", error: loggable_error(e), message: loggable_message(msg[...MAX_LOGGED_MESSAGE_LENGTH]), size: msg.bytesize }
      log.debug_backtrace(e.backtrace)
    end

    # Returns nil when the time value is invalid. Rescue only here, because an emit error is not a time error.
    def extract_time(record, msg)
      # 'types' of <parse> may have converted the field already
      if record[@_extract_time_key].is_a?(Fluent::EventTime)
        return @_extract_keep_time_key ? record[@_extract_time_key] : record.delete(@_extract_time_key)
      end

      extract_time_from_record(record) || Fluent::EventTime.now
    rescue Fluent::TimeParser::TimeParseError => e
      log.on_warn { log.warn "invalid time in message", error: loggable_error(e), message: loggable_message(msg[...MAX_LOGGED_MESSAGE_LENGTH]), size: msg.bytesize }
      nil
    end

    def warn_pattern_not_matched(msg)
      if msg.length > MAX_LOGGED_MESSAGE_LENGTH
        log.warn "pattern not matched", message: loggable_message(msg[...MAX_LOGGED_MESSAGE_LENGTH]), size: msg.bytesize
      else
        log.warn "pattern not matched", message: loggable_message(msg)
      end
    end

    # Log#event escapes the message with inspect, so invalid bytes are not
    # escaped here again. Escaping twice makes the log event longer, and it
    # can go over the buffer chunk limit.
    def loggable_message(msg)
      return msg if msg.ascii_only?

      utf8_msg = msg.dup.force_encoding(Encoding::UTF_8)
      utf8_msg.valid_encoding? ? utf8_msg : msg
    end

    # The parser error message can have the received data in it. Log#event
    # puts Exception#inspect into the log event as is, and fluentd's own log
    # events can go to outputs that make JSON.
    def loggable_error(e)
      return e if e.message.ascii_only?

      utf8_message = e.message.dup.force_encoding(Encoding::UTF_8)
      # Exception#exception raises FrozenError on a frozen exception.
      e.dup.exception(utf8_message.valid_encoding? ? utf8_message : e.message.dump)
    end

    def check_client(conn)
      if @nodes
        remote_addr = conn.remote_addr
        node = @nodes.find { |n| n.include?(remote_addr) rescue false }
        unless node
          log.warn "anonymous client '#{remote_addr}' denied"
          return false
        end
      end

      true
    end
  end
end
