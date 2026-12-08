require_relative 'helper'
require 'fluent/match'

class MatchTest < Test::Unit::TestCase
  include Fluent

  def test_simple
    assert_glob_match('a', 'a')
    assert_glob_match('a.b', 'a.b')
    assert_glob_not_match('a', 'b')
    assert_glob_not_match('a.b', 'aab')
  end

  def test_wildcard
    assert_glob_match('a*', 'a')
    assert_glob_match('a*', 'ab')
    assert_glob_match('a*', 'abc')

    assert_glob_match('*a', 'a')
    assert_glob_match('*a', 'ba')
    assert_glob_match('*a', 'cba')

    assert_glob_match('*a*', 'a')
    assert_glob_match('*a*', 'ba')
    assert_glob_match('*a*', 'ac')
    assert_glob_match('*a*', 'bac')

    assert_glob_not_match('a*', 'a.b')
    assert_glob_not_match('a*', 'ab.c')
    assert_glob_not_match('a*', 'ba')
    assert_glob_not_match('*a', 'ab')

    assert_glob_match('a.*', 'a.b')
    assert_glob_match('a.*', 'a.c')
    assert_glob_not_match('a.*', 'ab')

    assert_glob_match('a.*.c', 'a.b.c')
    assert_glob_match('a.*.c', 'a.c.c')
    assert_glob_not_match('a.*.c', 'a.c')
  end

  def test_recursive_wildcard
    assert_glob_match('a.**', 'a')
    assert_glob_not_match('a.**', 'ab')
    assert_glob_not_match('a.**', 'abc')
    assert_glob_match('a.**', 'a.b')
    assert_glob_not_match('a.**', 'ab.c')
    assert_glob_not_match('a.**', 'ab.d.e')

    assert_glob_match('a**', 'a')
    assert_glob_match('a**', 'ab')
    assert_glob_match('a**', 'abc')
    assert_glob_match('a**', 'a.b')
    assert_glob_match('a**', 'ab.c')
    assert_glob_match('a**', 'ab.d.e')

    assert_glob_match('**.a', 'a')
    assert_glob_not_match('**.a', 'ba')
    assert_glob_not_match('**.a', 'c.ba')
    assert_glob_match('**.a', 'b.a')
    assert_glob_match('**.a', 'cb.a')
    assert_glob_match('**.a', 'd.e.a')

    assert_glob_match('**a', 'a')
    assert_glob_match('**a', 'ba')
    assert_glob_match('**a', 'c.ba')
    assert_glob_match('**a', 'b.a')
    assert_glob_match('**a', 'cb.a')
    assert_glob_match('**a', 'd.e.a')
  end

  def test_or
    assert_glob_match('a.{b,c}', 'a.b')
    assert_glob_match('a.{b,c}', 'a.c')
    assert_glob_not_match('a.{b,c}', 'a.d')

    assert_glob_match('a.{b,c}.**', 'a.b')
    assert_glob_match('a.{b,c}.**', 'a.c')
    assert_glob_not_match('a.{b,c}.**', 'a.d')
    assert_glob_not_match('a.{b,c}.**', 'a.cd')

    assert_glob_match('a.{b.**,c}', 'a.b')
    assert_glob_match('a.{b.**,c}', 'a.b.c')
    assert_glob_match('a.{b.**,c}', 'a.c')
    assert_glob_not_match('a.{b.**,c}', 'a.c.d')
  end

  def test_multi_pattern_or
    assert_or_match('a.b a.c', 'a.b')
    assert_or_match('a.b a.c', 'a.c')
    assert_or_not_match('a.b a.c', 'a.d')

    assert_or_match('a.b.** a.c.**', 'a.b')
    assert_or_match('a.b.** a.c.**', 'a.c')
    assert_or_not_match('a.b.** a.c.**', 'a.d')
    assert_or_not_match('a.b.** a.c.**', 'a.cd')

    assert_or_match('a.b.** a.c', 'a.b')
    assert_or_match('a.b.** a.c', 'a.b.c')
    assert_or_match('a.b.** a.c', 'a.c')
    assert_or_not_match('a.b.** a.c', 'a.c.d')
  end

  def test_regex_pattern
    assert_glob_match('/a/', 'a')
    assert_glob_not_match('/a/', 'abc')
    assert_glob_match('/a.*/', 'abc')
    assert_glob_not_match('/b.*/', 'abc')
    assert_glob_match('/a\..*/', 'a.b.c')
    assert_glob_not_match('/(?!a\.).*/', 'a.b.c')
    assert_glob_not_match('/a\..*/', 'b.b.c')
    assert_glob_match('/(?!a\.).*/', 'b.b.c')
  end

  def test_utf8_pattern_with_binary_tag
    assert_glob_match('app.あ', 'app.あ')
    assert_glob_match('app.あ', 'app.あ'.b)
    assert_glob_match('app.あ', 'app.あ'.b.freeze)
    assert_glob_not_match('other.い', 'app.あ'.b)
    assert_glob_match('app.{あ,い}', 'app.あ'.b)

    assert_glob_match('/^app\.\p{Hiragana}$/', 'app.あ'.b)
    assert_glob_not_match('/^app\.\p{Hiragana}$/', 'app.漢'.b)
    assert_glob_match('/^app\.あ$/', 'app.あ'.b)

    assert_glob_match('app.**', 'app.あ'.b)
    assert_glob_match('app.*', 'app.あ'.b)

    assert_or_match('other.い app.**', 'app.あ'.b)
    assert_or_match('other.い app.あ', 'app.あ'.b)
    assert_or_not_match('other.い other.う', 'app.あ'.b)

    tag = 'app.あ'.b
    assert_true GlobMatchPattern.new('app.あ').match(tag)
    assert_equal Encoding::ASCII_8BIT, tag.encoding
  end

  def test_utf8_pattern_with_incompatible_tag
    assert_raise(Encoding::CompatibilityError) do
      GlobMatchPattern.new('app.あ').match("app.\xff".b)
    end
    assert_raise(Encoding::CompatibilityError) do
      GlobMatchPattern.new('/^app\.\p{Hiragana}$/').match("app.\xff".b)
    end
    assert_raise(Encoding::CompatibilityError) do
      GlobMatchPattern.new('app.あ').match('app.あ'.encode(Encoding::EUC_JP))
    end
    assert_raise(Encoding::CompatibilityError) do
      GlobMatchPattern.new('app.あ').match('app.あ'.b.force_encoding(Encoding::ISO_8859_1))
    end
  end

  #def test_character_class
  #  assert_match('[a]', 'a')
  #  assert_match('[ab]', 'a')
  #  assert_match('[ab]', 'b')
  #  assert_not_match('[ab]', 'c')
  #
  #  assert_match('[a-b]', 'a')
  #  assert_match('[a-b]', 'a')
  #  assert_match('[a-b]', 'b')
  #  assert_not_match('[a-b]', 'c')
  #
  #  assert_match('[a-b0-9]', 'a')
  #  assert_match('[a-b0-9]', '0')
  #  assert_not_match('[a-b0-9]', 'c')
  #end

  def assert_glob_match(pat, str)
    assert_true GlobMatchPattern.new(pat).match(str)
    assert_true EventRouter::Rule.new(pat, nil).match?(str)
  end

  def assert_glob_not_match(pat, str)
    assert_false GlobMatchPattern.new(pat).match(str)
    assert_false EventRouter::Rule.new(pat, nil).match?(str)
  end

  def assert_or_match(pats, str)
    assert_true EventRouter::Rule.new(pats, nil).match?(str)
  end

  def assert_or_not_match(pats, str)
    assert_false EventRouter::Rule.new(pats, nil).match?(str)
  end
end
