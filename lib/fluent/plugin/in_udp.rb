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
  class UdpInput < Input
    Fluent::Plugin.register_input('udp', self)

    helpers :server, :parser, :extract, :compat_parameters

    desc 'Tag of output events.'
    config_param :tag, :string
    desc 'The port to listen to.'
    config_param :port, :integer, default: 5160
    desc 'The bind address to listen to.'
    config_param :bind, :string, default: '0.0.0.0'

    desc "The field name of the client's hostname."
    config_param :source_host_key, :string, default: nil, deprecated: "use source_hostname_key instead."
    desc "The field name of the client's hostname."
    config_param :source_hostname_key, :string, default: nil
    desc "The field name of the client's address."
    config_param :source_address_key, :string, default: nil

    desc "Deprecated parameter. Use message_length_limit instead"
    config_param :body_size_limit, :size, default: nil, deprecated: "use message_length_limit instead."
    desc "The max bytes of message"
    config_param :message_length_limit, :size, default: 4096
    desc "Remove newline from the end of incoming payload"
    config_param :remove_newline, :bool, default: true
    desc "The max size of socket receive buffer. SO_RCVBUF"
    config_param :receive_buffer_size, :size, default: nil, deprecated: "use receive_buffer_size in transport section instead."

    config_param :blocking_timeout, :time, default: 0.5

    # overwrite server plugin to change default to :udp and remove tcp/tls protocol from list
    config_section :transport, required: false, multi: false, init: true, param_name: :transport_config do
      config_argument :protocol, :enum, list: [:udp], default: :udp
    end

    def configure(conf)
      compat_parameters_convert(conf, :parser)
      parser_config = conf.elements('parse').first
      unless parser_config
        raise Fluent::ConfigError, "<parse> section is required."
      end
      extract_config = conf.elements('extract').first
      if extract_config&.has_key?('time_format')
        extract_config['time_type'] ||= 'string'
      end
      super
      @_event_loop_blocking_timeout = @blocking_timeout
      @source_hostname_key ||= @source_host_key if @source_host_key
      @message_length_limit = @body_size_limit if @body_size_limit

      # The parser returns the current time by default for a record without time, which hides time_key of <extract>
      parser_config['estimate_current_event'] ||= 'false' if @_extract_time_key
      @parser = parser_create(conf: parser_config)
    end

    def multi_workers_ready?
      true
    end

    def zero_downtime_restart_ready?
      true
    end

    def start
      super

      log.info "listening udp socket", bind: @bind, port: @port
      server_create(:in_udp_server, @port, proto: :udp, bind: @bind, resolve_name: !!@source_hostname_key, max_bytes: @message_length_limit, receive_buffer_size: @receive_buffer_size) do |data, sock|
        data.chomp! if @remove_newline
        begin
          @parser.parse(data) do |time, record|
            unless record && (time || @_extract_time_key)
              log.on_warn { log.warn "pattern not matched", data: loggable_message(data) }
              next
            end

            tag = extract_tag_from_record(record)
            tag ||= @tag
            next unless time ||= extract_time(record, data)

            record[@source_address_key] = sock.remote_addr if @source_address_key
            record[@source_hostname_key] = sock.remote_host if @source_hostname_key
            router.emit(tag, time, record)
          end
        end
      end
    end

    private

    # Returns nil when the time value is invalid. Rescue only here, because an emit error is not a time error.
    def extract_time(record, data)
      extract_time_from_record(record) || Fluent::EventTime.now
    rescue Fluent::TimeParser::TimeParseError => e
      log.on_warn { log.warn "invalid time in message", error: loggable_message(e.message), data: loggable_message(data) }
      nil
    end

    # fluentd's own log events can go to outputs that make JSON, so
    # bytes that are not valid UTF-8 must not stay in the log as is.
    def loggable_message(msg)
      return msg if msg.ascii_only?

      utf8_msg = msg.dup.force_encoding(Encoding::UTF_8)
      utf8_msg.valid_encoding? ? utf8_msg : msg.dump
    end
  end
end
