require_relative '../helper'
require 'fluent/plugin/buffer'

class BufferMetadataTest < Test::Unit::TestCase

  def meta(timekey=nil, tag=nil, variables=nil)
    Fluent::Plugin::Buffer::Metadata.new(timekey, tag, variables)
  end

  setup do
    Fluent::Test.setup
  end

  sub_test_case 'about metadata' do
    test 'comparison of variables should be stable' do
      m = meta(nil, nil, nil)
      # different sets of keys
      assert_equal(-1, m.cmp_variables({}, {a: 1}))
      assert_equal(1, m.cmp_variables({a: 1}, {}))
      assert_equal(1, m.cmp_variables({c: 1}, {a: 1}))
      assert_equal(-1, m.cmp_variables({a: 1}, {a: 1, b: 2}))
      assert_equal(1, m.cmp_variables({a: 1, c: 1}, {a: 1, b: 2}))
      assert_equal(1, m.cmp_variables({a: 1, b: 0, c: 1}, {a: 1, b: 2}))
      # same set of keys
      assert_equal(-1, m.cmp_variables({a: 1}, {a: 2}))
      assert_equal(-1, m.cmp_variables({a: 1, b: 0}, {a: 1, b: 1}))
      assert_equal(-1, m.cmp_variables({a: 1, b: 1, c: 100}, {a: 1, b: 1, c: 200}))
      assert_equal(-1, m.cmp_variables({b: 1, c: 100, a: 1}, {a: 1, b: 1, c: 200})) # comparison sorts keys
      assert_equal(-1, m.cmp_variables({a: nil}, {a: 1}))
      assert_equal(-1, m.cmp_variables({a: 1, b: nil}, {a: 1, b: 1}))
    end

    test 'comparison of variables sorts numbers before strings' do
      m = meta
      assert_equal(-1, m.cmp_variables({a: 200}, {a: "200"}))
      assert_equal(1, m.cmp_variables({a: "200"}, {a: 200}))

      expected = [1, 1.5, 200, "200", "unknown"].map { |value| meta(nil, nil, {a: value}) }
      100.times do
        assert_equal expected, expected.shuffle.sort
      end
    end

    test 'comparison of variables distinguishes nil from false, and an integer from an equal float' do
      m = meta
      [[200, 200.0], [nil, false]].each do |a, b|
        result = m.cmp_variables({a: a}, {a: b})
        assert_not_equal(0, result)
        assert_equal(-result, m.cmp_variables({a: b}, {a: a}))
      end
    end

    test 'comparison of metadata should be stable' do
      n = Time.now.to_i

      assert_equal(0, meta(nil, nil, nil) <=> meta(nil, nil, nil))
      assert_equal(0, meta(n, nil, nil) <=> meta(n, nil, nil))
      assert_equal(0, meta(nil, "t1", nil) <=> meta(nil, "t1", nil))
      assert_equal(0, meta(nil, nil, {}) <=> meta(nil, nil, {}))
      assert_equal(0, meta(nil, nil, {a: "1"}) <=> meta(nil, nil, {a: "1"}))
      assert_equal(0, meta(n, nil, {}) <=> meta(n, nil, {}))
      assert_equal(0, meta(n, "t1", {}) <=> meta(n, "t1", {}))
      assert_equal(0, meta(n, "t1", {a: "x", b: 10}) <=> meta(n, "t1", {a: "x", b: 10}))

      # timekey is 1st comparison key
      assert_equal(-1, meta(n - 300, nil, nil) <=> meta(n - 270, nil, nil))
      assert_equal(1, meta(n + 1, "a", nil) <=> meta(n - 1, "b", nil))
      assert_equal(-1, meta(n - 1, nil, {a: 100}) <=> meta(n + 1, nil, {}))

      # tag is 2nd
      assert_equal(-1, meta(nil, "a", {}) <=> meta(nil, "b", {}))
      assert_equal(-1, meta(n, "a", {}) <=> meta(n, "b", {}))
      assert_equal(1, meta(nil, "x", {a: 1}) <=> meta(nil, "t", {}))
      assert_equal(1, meta(n, "x", {a: 1}) <=> meta(n, "t", {}))
      assert_equal(1, meta(nil, "x", {a: 1}) <=> meta(nil, "t", {a: 1}))
      assert_equal(1, meta(n, "x", {a: 1}) <=> meta(n, "t", {a: 2}))
      assert_equal(1, meta(n, "x", {a: 1}) <=> meta(n, "t", {a: 10, b: 1}))

      # variables is the last
      assert_equal(-1, meta(nil, nil, {}) <=> meta(nil, nil, {a: 1}))
      assert_equal(-1, meta(n, "t", {}) <=> meta(n, "t", {a: 1}))
      assert_equal(1, meta(n, "t", {a: 1}) <=> meta(n, "t", {}))
      assert_equal(-1, meta(n, "t", {a: 1}) <=> meta(n, "t", {a: 2}))
      assert_equal(-1, meta(n, "t", {a: 1}) <=> meta(n, "t", {a: 1, b: 1}))
      assert_equal(1, meta(nil, nil, {b: 1}) <=> meta(nil, nil, {a: 1}))
      assert_equal(1, meta(n, "t", {b: 1}) <=> meta(n, "t", {a: 1}))
    end

    data(timekey: [[1, "t", {a: "x"}], [2, "t", {a: "x"}]],
         tag: [[1, "t1", {a: "x"}], [1, "t2", {a: "x"}]],
         tag_only: [[nil, "t1", nil], [nil, "t2", nil]],
         variables: [[1, "t", {a: "x"}], [1, "t", {a: "y"}]])
    test 'hash depends on timekey, tag and variables' do |(a, b)|
      assert_equal(meta(*a).hash, meta(*Marshal.load(Marshal.dump(a))).hash)
      assert_not_equal(meta(*a).hash, meta(*b).hash)
    end

    test 'metadata whose seq was reset has the same hash as equal metadata' do
      m = meta(1, "t", {a: "x"}).dup_next
      m.hash
      m.seq = 0

      assert_equal(meta(1, "t", {a: "x"}).hash, m.hash)
    end

    data("timekey=" => [:timekey=, [2], [2, "t", {a: "x"}]],
         "tag=" => [:tag=, ["t2"], [1, "t2", {a: "x"}]],
         "variables=" => [:variables=, [{a: "y"}], [1, "t", {a: "y"}]],
         "[:tag]=" => [:[]=, [:tag, "t2"], [1, "t2", {a: "x"}]],
         "['tag']=" => [:[]=, ["tag", "t2"], [1, "t2", {a: "x"}]],
         "[1]=" => [:[]=, [1, "t2"], [1, "t2", {a: "x"}]])
    test 'metadata has the same hash as equal metadata after a field is changed' do |(setter, args, expected)|
      m = meta(1, "t", {a: "x"})
      m.hash
      m.public_send(setter, *args)

      assert_equal(meta(*expected), m)
      assert_equal(meta(*expected).hash, m.hash)
    end

    test 'metadata can be found as a key of Hash after strings in variables are changed' do
      m = meta(1, "t", {a: +"x"})
      stage = {m => :chunk}
      m.variables[:a] << "y"

      assert_equal(:chunk, stage[m])
    end

    test 'metadata can be sorted' do
      n = Time.now.to_i
      m0 = meta(nil, nil, nil)
      m1 = meta(n - 1, nil, nil)
      m2 = meta(n - 1, "a", nil)
      m3 = meta(n - 1, "a", {a: 1})
      m4 = meta(n - 1, "a", {a: 100})
      m5 = meta(n - 1, "a", {a: 100, b: 1})
      m6 = meta(n - 1, "aa", nil)
      m7 = meta(n - 1, "aa", {a: 1})
      m8 = meta(n - 1, "b", nil)
      m9 = meta(n, nil, nil)
      m10 = meta(n + 1, nil, {a: 1})
      expected = [m0, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10].freeze
      ary = expected.dup
      100.times do
        assert_equal expected, ary.shuffle.sort
      end
    end
  end
end
