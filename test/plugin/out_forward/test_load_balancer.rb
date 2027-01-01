require_relative '../../helper'
require 'flexmock/test_unit'

require 'fluent/plugin/out_forward/load_balancer'

class LoadBalancerTest < Test::Unit::TestCase
  sub_test_case 'select_healthy_node' do
    test 'select healthy node' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      n1 = flexmock('node', :'standby?' => false, :'available?' => false, weight: 1)
      n2 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)

      lb.rebuild_weight_array([n1, n2])
      lb.select_healthy_node do |node|
        assert_equal(node, n2)
      end

      lb.select_healthy_node do |node|
        assert_equal(node, n2)
      end
    end

    test 'call like round robin' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      n1 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)
      n2 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)

      lb.rebuild_weight_array([n1, n2])

      lb.select_healthy_node do |node|
        # to handle random choice
        if node == n1
          lb.select_healthy_node do |node|
            assert_equal(node, n2)
          end

          lb.select_healthy_node do |node|
            assert_equal(node, n1)
          end
        else
          lb.select_healthy_node do |node|
            assert_equal(node, n1)
          end

          lb.select_healthy_node do |node|
            assert_equal(node, n2)
          end
        end
      end
    end

    test 'call like round robin without weight=0 node' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      n1 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)
      n2 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)
      n3 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 0)

      lb.rebuild_weight_array([n1, n2, n3])

      lb.select_healthy_node do |node|
        # to handle random choice
        if node == n1
          lb.select_healthy_node do |node|
            assert_equal(node, n2)
          end

          lb.select_healthy_node do |node|
            assert_equal(node, n1)
          end

          lb.select_healthy_node do |node|
            assert_equal(node, n2)
          end
        else
          lb.select_healthy_node do |node|
            assert_equal(node, n1)
          end

          lb.select_healthy_node do |node|
            assert_equal(node, n2)
          end

          lb.select_healthy_node do |node|
            assert_equal(node, n1)
          end
        end
      end
    end

    test 'raise an error if all node are unavailable' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      lb.rebuild_weight_array([flexmock('node', :'standby?' => false, :'available?' => false, weight: 1)])
      assert_raise(Fluent::Plugin::ForwardOutput::NoNodesAvailable) do
        lb.select_healthy_node
      end
    end

    test 'it regards weight=0 node as unavailable' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      lb.rebuild_weight_array([flexmock('node', :'standby?' => false, :'available?' => true, weight: 0)])
      assert_raise(Fluent::Plugin::ForwardOutput::NoNodesAvailable) do
        lb.select_healthy_node
      end
    end
  end

  sub_test_case 'availability_changed?' do
    test 'compares the nodes with their availability at the last rebuild' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      available = true
      n1 = flexmock('node', :'standby?' => false, weight: 1)
      n1.should_receive(:available?).and_return { available }

      lb.rebuild_weight_array([n1])
      assert_false lb.availability_changed?([n1])

      available = false
      assert_true lb.availability_changed?([n1])

      lb.rebuild_weight_array([n1])
      assert_false lb.availability_changed?([n1])
    end

    test 'regards a node added after the last rebuild as a change' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      n1 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)
      n2 = flexmock('node', :'standby?' => false, :'available?' => true, weight: 1)

      lb.rebuild_weight_array([n1])

      assert_true lb.availability_changed?([n1, n2])
    end
  end

  sub_test_case 'select_standby' do
    test 'covers promoted standbys even when concurrent selection advances the cursor' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      primary = flexmock('primary', :'standby?' => false, :'available?' => true, weight: 2)
      s1 = flexmock('standby1', :'standby?' => true, :'available?' => true, weight: 1)
      s2 = flexmock('standby2', :'standby?' => true, :'available?' => true, weight: 1)
      lb.rebuild_weight_array([primary, s1, s2])

      visited = []
      first_candidate = nil
      result, node = lb.select_standby({primary => true}, {}) do |candidate|
        visited << candidate
        first_candidate ||= candidate
        if candidate == first_candidate
          lb.select_healthy_node { :advance } if visited.size == 1
          raise Errno::ECONNRESET
        end
        :ok
      end

      assert_equal :ok, result
      assert_true visited.include?(s1)
      assert_true visited.include?(s2)
      assert_not_equal visited.first, node
    end

    test 'fills lost weight with standbys in configuration order' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      primary = flexmock('primary', :'standby?' => false, :'available?' => true, weight: 2)
      s1 = flexmock('standby1', :'standby?' => true, :'available?' => true, weight: 1)
      s2 = flexmock('standby2', :'standby?' => true, :'available?' => true, weight: 1)
      s3 = flexmock('standby3', :'standby?' => true, :'available?' => true, weight: 1)
      lb.rebuild_weight_array([primary, s1, s2, s3])

      visited = []
      assert_raise(Errno::ECONNRESET) do
        lb.select_standby({primary => true}, {}) do |candidate|
          visited << candidate
          raise Errno::ECONNRESET
        end
      end

      first_s3 = visited.index(s3)
      assert_not_nil first_s3
      assert_equal [s1, s2].map(&:object_id).sort, visited[0...first_s3].uniq.map(&:object_id).sort
      assert_equal [s3], visited[first_s3..].uniq
    end

    test 'raises NoNodesAvailable when no standby is available' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      primary = flexmock('primary', :'standby?' => false, :'available?' => true, weight: 1)
      standby = flexmock('standby', :'standby?' => true, :'available?' => false, weight: 1)
      lb.rebuild_weight_array([primary, standby])

      assert_raise(Fluent::Plugin::ForwardOutput::NoNodesAvailable) do
        lb.select_standby({primary => true}, {}) { :ok }
      end
    end

    test 'continues to remaining standby groups when a standby raises an unrecoverable error' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      primary = flexmock('primary', :'standby?' => false, :'available?' => true, weight: 1)
      s1 = flexmock('standby1', :'standby?' => true, :'available?' => true, weight: 1)
      s2 = flexmock('standby2', :'standby?' => true, :'available?' => true, weight: 1)
      lb.rebuild_weight_array([primary, s1, s2])

      visited = []
      result, node = lb.select_standby({primary => true}, {}) do |candidate|
        visited << candidate
        raise TypeError, 'broken handshake' if candidate == s1

        :ok
      end

      assert_equal :ok, result
      assert_equal s2, node
      assert_true visited.include?(s1)
      assert_true visited.include?(s2)
    end

    test 'select_healthy_node tries remaining nodes when one node raises an unrecoverable error' do
      lb = Fluent::Plugin::ForwardOutput::LoadBalancer.new($log)
      n1 = flexmock('n1', :'standby?' => false, :'available?' => true, weight: 1)
      n2 = flexmock('n2', :'standby?' => false, :'available?' => true, weight: 1)
      lb.rebuild_weight_array([n1, n2])

      visited = []
      result, node = lb.select_healthy_node do |candidate|
        visited << candidate
        raise MessagePack::MalformedFormatError, 'broken handshake' if candidate == n1

        :ok
      end

      assert_equal :ok, result
      assert_equal n2, node
      assert_true visited.include?(n2)
    end
  end
end
