require_relative 'helper'
require 'fluent/error'

class UnrecoverableErrorTest < ::Test::Unit::TestCase
  test 'message is a String even when the given exception cannot be converted' do
    error_class = Class.new(StandardError) { def to_s = 42 }

    assert_equal('an unrecoverable error occurs in Fluentd process', Fluent::UnrecoverableError.new(error_class.new).message)
  end
end
