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

require 'fluent/config/error'
require 'fluent/config/literal_parser'

module Fluent
  module Config
    class Element < Hash
      def initialize(name, arg, attrs, elements, unused = nil)
        @name = name
        @arg = arg
        @elements = elements
        super()
        attrs.each { |k, v|
          self[k] = v
        }
        @unused = unused || attrs.keys
        @v1_config = false
        @corresponding_proxies = [] # some plugins use flat parameters, e.g. in_http doesn't provide <format> section for parser.
        @unused_in = nil # if this element is not used in plugins, corresponding plugin name and parent element name is set, e.g. [source, plugin class].

        # it's global logger, not plugin logger: deprecated message should be global warning, not plugin level.
        @logger = defined?($log) ? $log : nil

        @target_worker_ids = []
      end

      attr_accessor :name, :arg, :unused, :v1_config, :corresponding_proxies, :unused_in
      attr_writer :elements
      attr_reader :target_worker_ids

      RESERVED_PARAMETERS_COMPAT = {
        '@type' => 'type',
        '@id' => 'id',
        '@log_level' => 'log_level',
        '@label' => nil,
      }
      RESERVED_PARAMETERS = RESERVED_PARAMETERS_COMPAT.keys

      def elements(*names, name: nil, arg: nil)
        raise ArgumentError, "name and names are exclusive" if name && !names.empty?
        raise ArgumentError, "arg is available only with name" if arg && !name

        if name
          @elements.select{|e| e.name == name && (!arg || e.arg == arg) }
        elsif !names.empty?
          @elements.select{|e| names.include?(e.name) }
        else
          @elements
        end
      end

      def add_element(name, arg = '')
        e = Element.new(name, arg, {}, [])
        e.v1_config = @v1_config
        @elements << e
        e
      end

      def inspect
        attrs = super
        "<name:#{@name}, arg:#{@arg}, attrs:#{attrs}, elements:#{@elements.inspect}>"
      end

      # Used by PP and Pry
      def pretty_print(q)
        q.text(inspect)
      end

      # This method assumes _o_ is an Element object. Should return false for nil or other object
      def ==(o)
        self.name == o.name && self.arg == o.arg &&
          self.keys.size == o.keys.size &&
          self.keys.reduce(true){|r, k| r && self[k] == o[k] } &&
          self.elements.size == o.elements.size &&
          [self.elements, o.elements].transpose.reduce(true){|r, e| r && e[0] == e[1] }
      end

      def +(o)
        e = Element.new(@name.dup, @arg.dup, o.merge(self), @elements + o.elements, (@unused + o.unused).uniq)
        e.v1_config = @v1_config
        e
      end

      # no code in fluentd uses this method
      def each_element(*names, &block)
        if names.empty?
          @elements.each(&block)
        else
          @elements.each { |e|
            if names.include?(e.name)
              block.yield(e)
            end
          }
        end
      end

      def has_key?(key)
        @unused_in = [] # some sections, e.g. <store> in copy, is not defined by config_section so clear unused flag for better warning message in check_not_fetched.
        @unused.delete(key)
        super
      end

      def [](key)
        @unused_in = [] # ditto
        @unused.delete(key)

        if RESERVED_PARAMETERS.include?(key) && !has_key?(key) && has_key?(RESERVED_PARAMETERS_COMPAT[key])
          @logger.warn "'#{RESERVED_PARAMETERS_COMPAT[key]}' is deprecated parameter name. use '#{key}' instead." if @logger
          return self[RESERVED_PARAMETERS_COMPAT[key]]
        end

        super
      end

      def check_not_fetched(&block)
        each_key { |key|
          if @unused.include?(key)
            block.call(key, self)
          end
        }
        @elements.each { |e|
          e.check_not_fetched(&block)
        }
      end

      def to_s(nest = 0)
        indent = "  " * nest
        nindent = "  " * (nest + 1)
        out = ""
        if @arg.nil? || @arg.empty?
          out << "#{indent}<#{@name}>\n"
        else
          out << "#{indent}<#{@name} #{masked_arg}>\n"
        end
        each_pair { |k, v|
          out << dump_value(k, v, nindent)
        }
        @elements.each { |e|
          out << e.to_s(nest + 1)
        }
        out << "#{indent}</#{@name}>\n"
        out
      end

      def to_masked_element
        new_elems = @elements.map { |e| e.to_masked_element }
        new_elem = Element.new(@name, masked_arg, {}, new_elems, @unused)
        new_elem.v1_config = @v1_config
        new_elem.corresponding_proxies = @corresponding_proxies
        each_pair { |k, v|
          new_elem[k] = secret_param?(k) ? 'xxxxxx' : v
        }
        new_elem
      end

      # Child sections are left out, and values of keys that the section does not define are masked.
      # They may belong to a plugin configured later, e.g. one in <store>, <secondary> or <buffer>,
      # whose secret parameters are not known yet.
      def dump_for_error
        section = dup
        section.elements = []
        section.keys.each do |key|
          next if RESERVED_PARAMETERS.include?(key)
          # A legacy name such as type stands for @type only when @type is not written.
          # Use key?, because Element#has_key? marks the key as used in the original too.
          reserved = key && RESERVED_PARAMETERS_COMPAT.key(key)
          next if reserved && !section.key?(reserved)
          section[key] = 'xxxxxx' unless section.param_defined?(key)
        end
        section.to_s
      end

      def secret_param?(key)
        params_for(key).any? { |_proxy, _name, opts| opts[:secret] }
      end

      def param_defined?(key)
        return false unless key.is_a?(String)

        params_for(key).any? { |_proxy, name, _opts|
          # SectionGenerator reads an alias only when the name itself is not written.
          name.to_s == key || !key?(name.to_s)
        }
      end

      def secret_argument?
        @corresponding_proxies.any? { |proxy|
          _name, _block, opts = proxy.argument
          opts && opts[:secret]
        }
      end

      def masked_arg
        return @arg unless secret_argument?
        return @arg if @arg.nil? || (@arg.respond_to?(:empty?) && @arg.empty?)

        'xxxxxx'
      end

      def param_type(key)
        _proxy, _name, opts = params_for(key).first
        opts && opts[:type]
      end

      def default_value(key)
        proxy, name, _opts = params_for(key).first
        proxy && proxy.defaults[name]
      end

      def dump_value(k, v, nindent)
        return "#{nindent}#{k} xxxxxx\n" if secret_param?(k)
        return "#{nindent}#{k} #{v}\n" unless @v1_config

        # for v1 config
        if v.nil?
          "#{nindent}#{k} \n"
        elsif v == :default
          "#{nindent}#{k} #{default_value(k)}\n"
        else
          case param_type(k)
          when :string
            "#{nindent}#{k} \"#{self.class.unescape_parameter(v.to_s)}\"\n"
          when :enum, :integer, :float, :size, :bool, :time
            "#{nindent}#{k} #{v}\n"
          when :hash, :array
            "#{nindent}#{k} #{v}\n"
          else
            # Unknown type
            "#{nindent}#{k} #{v}\n"
          end
        end
      end

      def self.unescape_parameter(v)
        result = ''
        v.each_char { |c| result << LiteralParser.unescape_char(c) }
        result
      end

      def set_target_worker_id(worker_id)
        @target_worker_ids = [worker_id]
        @elements.each { |e|
          e.set_target_worker_id(worker_id)
        }
      end

      def set_target_worker_ids(worker_ids)
        @target_worker_ids = worker_ids.uniq
        @elements.each { |e|
          e.set_target_worker_ids(worker_ids.uniq)
        }
      end

      def for_every_workers?
        @target_worker_ids.empty?
      end

      def for_this_worker?
        @target_worker_ids.include?(Fluent::Engine.worker_id)
      end

      def for_another_worker?
        !@target_worker_ids.empty? && !@target_worker_ids.include?(Fluent::Engine.worker_id)
      end

      private

      # The parameters that accept the key as their name or alias, matched by name first.
      # A key can match several of them, e.g. an alias that is also the name of another parameter.
      def params_for(key)
        return [] if @corresponding_proxies.empty?

        param_key = key.to_s.to_sym
        params = []
        @corresponding_proxies.each { |proxy|
          _block, opts = proxy.params[param_key]
          params << [proxy, param_key, opts] if opts
        }
        @corresponding_proxies.each { |proxy|
          proxy.param_names_with_alias(param_key).each { |name|
            _block, opts = proxy.params[name]
            params << [proxy, name, opts] if opts
          }
        }
        params
      end
    end
  end
end
