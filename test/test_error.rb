require_relative 'helper'
require 'fluent/error'

class UnrecoverableErrorTest < ::Test::Unit::TestCase
  data('to_s is not a String' => Class.new(StandardError) { def to_s = 42 },
       'to_s is not implemented' => Class.new(StandardError) { def to_s = raise(NotImplementedError) },
       'to_s raises LoadError' => Class.new(StandardError) { def to_s = raise(LoadError) },
       'to_s raises SecurityError' => Class.new(StandardError) { def to_s = raise(SecurityError) },
       'to_s calls itself' => Class.new(StandardError) { def to_s = to_s() })
  test 'message is a String even when the given exception cannot be converted' do |error_class|
    assert_equal('an unrecoverable error occurs in Fluentd process', Fluent::UnrecoverableError.new(error_class.new).message)
  end
end
