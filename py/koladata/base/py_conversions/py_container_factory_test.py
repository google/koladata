# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import abc
import collections
from collections import abc as collections_abc
import dataclasses
import types
import typing
from typing import Any

from absl.testing import absltest
from absl.testing import parameterized
from koladata.base.py_conversions import testing_clib

# Registers the conversion of raw Python exceptions from absl::Status.
from koladata.types import data_slice as _

PyKeyValueFactory = testing_clib.PyKeyValueFactory


@dataclasses.dataclass
class Node:
  value: Any = None
  next: Any = None


@dataclasses.dataclass(frozen=True)
class FrozenNode:
  value: Any = None
  next: Any = None


@dataclasses.dataclass
class Point:
  """A dataclass with a custom `__new__`, i.e. constructed in one step."""

  x: Any = None
  y: Any = None

  def __new__(cls, *args, **kwargs):
    del args, kwargs
    return super().__new__(cls)


_T = typing.TypeVar('_T')


@dataclasses.dataclass
class Box(typing.Generic[_T]):
  value: _T | None = None


class _SubNamespace(types.SimpleNamespace):
  pass


class _BadRepr:

  def __repr__(self):
    raise RuntimeError('repr failed')


def _failing_factory(**kw):
  raise RuntimeError(f'boom: {kw}')


@dataclasses.dataclass(init=False)
class _BadInit:

  def __init__(self, a):  # pylint: disable=return-in-init
    del a
    return 1


def _build(factory, keys, values):
  return factory.build(factory.preallocate(), keys, values)


class PySequenceTest(parameterized.TestCase):

  def test_list(self):
    slot = testing_clib.preallocate_py_sequence()
    self.assertIs(type(slot), list)
    res = testing_clib.build_py_sequence(slot, None, [slot, 2])
    self.assertIs(res, slot)
    self.assertIs(res[0], res)
    self.assertEqual(res[1], 2)

  def test_tuple(self):
    self.assertIsNone(testing_clib.preallocate_py_sequence(tuple))
    res = testing_clib.build_py_sequence(None, tuple, [1, 'b'])
    self.assertIs(type(res), tuple)
    self.assertEqual(res, (1, 'b'))

  @parameterized.parameters(
      (None, list, [1, 2]),
      (list, list, [1, 2]),
      (list[int], list, [1, 2]),
      (typing.List[int], list, [1, 2]),
      (collections_abc.Sequence[int], list, [1, 2]),
      (types.SimpleNamespace, list, [1, 2]),
      (tuple, tuple, (1, 2)),
      (tuple[int, ...], tuple, (1, 2)),
      (typing.Tuple[int, ...], tuple, (1, 2)),
  )
  def test_for_target_class(self, target_cls, expected_cls, expected):
    slot = testing_clib.preallocate_py_sequence(target_cls)
    res = testing_clib.build_py_sequence(slot, target_cls, [1, 2])
    self.assertIs(type(res), expected_cls)
    self.assertEqual(res, expected)

  def test_list_without_preallocate(self):
    res = testing_clib.build_py_sequence(None, None, [1, 'b'])
    self.assertIs(type(res), list)
    self.assertEqual(res, [1, 'b'])

  @parameterized.named_parameters(
      ('preallocated_list', True, None, list, []),
      ('unallocated_list', False, None, list, []),
      ('tuple', False, tuple, tuple, ()),
  )
  def test_empty_items(self, preallocate, target_cls, expected_cls, expected):
    slot = (
        testing_clib.preallocate_py_sequence(target_cls)
        if preallocate
        else None
    )
    res = testing_clib.build_py_sequence(slot, target_cls, [])
    self.assertIs(type(res), expected_cls)
    self.assertEqual(res, expected)
    if preallocate:
      self.assertIs(res, slot)

  def test_tuple_rejects_preallocated_slot(self):
    with self.assertRaisesRegex(
        ValueError, 'must be the result of Preallocate'
    ):
      testing_clib.build_py_sequence([], tuple, [1])

  @parameterized.named_parameters(('empty', []), ('non_empty', [1]))
  def test_list_rejects_non_list_slot(self, items):
    with self.assertRaisesRegex(
        ValueError, 'must be the result of Preallocate'
    ):
      testing_clib.build_py_sequence({}, list, items)


class PyKeyValueFactoryTest(parameterized.TestCase):

  def test_dict_singleton(self):
    factory = PyKeyValueFactory.dict()
    self.assertFalse(factory.requires_string_keys())
    self.assertEqual(factory.build(None, [1, 'b'], [2, 3]), {1: 2, 'b': 3})
    self.assertEqual(factory.build(None, [], []), {})
    self.assertEqual(_build(factory, [], []), {})
    slot = factory.preallocate()
    self.assertIs(type(slot), dict)
    res = factory.build(slot, [1, 'b'], [slot, 3])
    self.assertIs(res, slot)
    self.assertIs(res[1], res)
    self.assertEqual(res['b'], 3)

  def test_simple_namespace_singleton(self):
    factory = PyKeyValueFactory.simple_namespace()
    self.assertTrue(factory.requires_string_keys())
    self.assertEqual(
        factory.build(None, ['a', 'b'], [1, 2]),
        types.SimpleNamespace(a=1, b=2),
    )
    self.assertEqual(factory.build(None, [], []), types.SimpleNamespace())
    self.assertEqual(_build(factory, [], []), types.SimpleNamespace())
    slot = factory.preallocate()
    self.assertIs(type(slot), types.SimpleNamespace)
    res = factory.build(slot, ['self_ref', 'b'], [slot, 3])
    self.assertIs(res, slot)
    self.assertIs(res.self_ref, res)
    self.assertEqual(res.b, 3)

  @parameterized.parameters(
      PyKeyValueFactory.simple_namespace,
      lambda: PyKeyValueFactory.for_target_class(Node),
      lambda: PyKeyValueFactory.for_target_class(Point),
  )
  def test_kwargs_require_string_names(self, get_factory):
    with self.assertRaisesRegex(TypeError, 'must be strings'):
      _build(get_factory(), [1], [2])

  def test_simple_namespace_dunder_keys(self):
    factory = PyKeyValueFactory.simple_namespace()
    res = factory.build(None, ['__dict__', '__class__'], [1, 2])
    self.assertEqual(
        res, types.SimpleNamespace(**{'__dict__': 1, '__class__': 2})
    )

  @parameterized.parameters(
      (PyKeyValueFactory.dict, [], ['a'], [1]),
      (PyKeyValueFactory.dict, [], [], []),
      (PyKeyValueFactory.simple_namespace, {}, ['a'], [1]),
      (PyKeyValueFactory.simple_namespace, {}, [], []),
      (lambda: PyKeyValueFactory.for_target_class(Node), {}, ['value'], [1]),
      (
          lambda: PyKeyValueFactory.for_target_class(Point),
          types.SimpleNamespace(),
          ['x', 'y'],
          [1, 2],
      ),
  )
  def test_rejects_invalid_slot(self, get_factory, wrong_slot, keys, values):
    with self.assertRaisesRegex(
        ValueError, 'must be the result of Preallocate'
    ):
      get_factory().build(wrong_slot, keys, values)

  @parameterized.parameters(
      (PyKeyValueFactory.dict, ['a', 'b'], [1]),
      (PyKeyValueFactory.dict, ['a'], [1, 2]),
      (PyKeyValueFactory.simple_namespace, ['a', 'b'], [1]),
      (PyKeyValueFactory.simple_namespace, ['a'], [1, 2]),
      (lambda: PyKeyValueFactory.for_target_class(Node), ['a', 'b'], [1]),
      (lambda: PyKeyValueFactory.for_target_class(Node), ['a'], [1, 2]),
      (lambda: PyKeyValueFactory.for_target_class(Point), ['a', 'b'], [1]),
      (lambda: PyKeyValueFactory.for_target_class(Point), ['a'], [1, 2]),
  )
  def test_mismatched_keys_and_values_length(self, get_factory, keys, values):
    with self.assertRaisesRegex(ValueError, 'same size'):
      get_factory().build(None, keys, values)

  def test_dict_unhashable_key_error(self):
    with self.assertRaisesRegex(TypeError, 'unhashable'):
      _build(PyKeyValueFactory.dict(), [[]], [1])

  @parameterized.parameters(
      (dict, False, True, [1, 'b'], [2, 3], {1: 2, 'b': 3}),
      (dict[Any, Any], False, True, [1, 'b'], [2, 3], {1: 2, 'b': 3}),
      (dict[str, int], False, True, ['a', 'b'], [2, 3], {'a': 2, 'b': 3}),
      (typing.Dict[Any, Any], False, True, [1, 'b'], [2, 3], {1: 2, 'b': 3}),
      (
          typing.Dict[str, int],
          False,
          True,
          ['a', 'b'],
          [2, 3],
          {'a': 2, 'b': 3},
      ),
      (
          types.SimpleNamespace,
          True,
          True,
          ['a', 'b'],
          [1, 2],
          types.SimpleNamespace(a=1, b=2),
      ),
      (Node, True, True, ['value', 'next'], [1, 2], Node(1, 2)),
      (FrozenNode, True, True, ['value', 'next'], [1, 2], FrozenNode(1, 2)),
      (Point, True, False, ['x', 'y'], [1, 2], Point(1, 2)),
  )
  def test_for_target_class(
      self,
      target_cls,
      requires_string_keys,
      two_phase,
      keys,
      values,
      expected,
  ):
    factory = PyKeyValueFactory.for_target_class(target_cls)
    self.assertEqual(factory.requires_string_keys(), requires_string_keys)
    self.assertEqual(factory.preallocate() is not None, two_phase)
    for res in (
        factory.build(None, keys, values),
        _build(factory, keys, values),
    ):
      self.assertIs(type(res), type(expected))
      self.assertEqual(res, expected)

  @parameterized.parameters(
      (Node, Node()),
      (Point, Point()),
  )
  def test_empty_keys(self, cls, expected):
    factory = PyKeyValueFactory.for_target_class(cls)
    self.assertEqual(factory.build(None, [], []), expected)
    self.assertEqual(_build(factory, [], []), expected)

  @parameterized.parameters(
      (dict, False, True, ['a', 'b'], [1, 2], {'a': 1, 'b': 2}),
      (
          types.SimpleNamespace,
          True,
          True,
          ['a', 'b'],
          [1, 2],
          types.SimpleNamespace(a=1, b=2),
      ),
      (Node, True, False, ['value', 'next'], [1, 2], Node(1, 2)),
      (
          lambda **kw: sorted(kw.items()),
          True,
          False,
          ['b', 'a'],
          [2, 1],
          [('a', 1), ('b', 2)],
      ),
      (
          lambda **kw: sorted(kw.items()),
          True,
          False,
          [],
          [],
          [],
      ),
  )
  def test_from_obj_arg(
      self, arg, requires_string_keys, two_phase, keys, values, expected
  ):
    factory = PyKeyValueFactory.from_obj_arg(arg)
    self.assertEqual(factory.requires_string_keys(), requires_string_keys)
    self.assertEqual(factory.preallocate() is not None, two_phase)
    for res in (
        factory.build(None, keys, values),
        _build(factory, keys, values),
    ):
      self.assertIs(type(res), type(expected))
      self.assertEqual(res, expected)

  @parameterized.parameters(
      (dict, True, [1, 'b'], [2, 3], {1: 2, 'b': 3}),
      (
          collections.OrderedDict,
          False,
          [2, 1],
          ['b', 'a'],
          collections.OrderedDict([(2, 'b'), (1, 'a')]),
      ),
      (
          types.SimpleNamespace,
          False,
          ['a', 'b'],
          [1, 2],
          types.SimpleNamespace(a=1, b=2),
      ),
      (
          lambda d: sorted(d.items()),
          False,
          [2, 1],
          ['b', 'a'],
          [(1, 'a'), (2, 'b')],
      ),
  )
  def test_from_dict_arg(self, arg, two_phase, keys, values, expected):
    factory = PyKeyValueFactory.from_dict_arg(arg)
    self.assertFalse(factory.requires_string_keys())
    self.assertEqual(factory.preallocate() is not None, two_phase)
    for res in (
        factory.build(None, keys, values),
        _build(factory, keys, values),
    ):
      self.assertIs(type(res), type(expected))
      self.assertEqual(res, expected)

  def test_dict_arg_simple_namespace_non_string_keys_fail(self):
    factory = PyKeyValueFactory.from_dict_arg(types.SimpleNamespace)
    with self.assertRaisesRegex(TypeError, 'must be strings'):
      _build(factory, [1], [2])

  def test_from_arg_none(self):
    self.assertIsNone(PyKeyValueFactory.from_obj_arg(None))
    self.assertIsNone(PyKeyValueFactory.from_dict_arg(None))

  def test_from_arg_errors(self):
    with self.assertRaisesRegex(
        TypeError, 'expecting obj_factory to be callable, got int'
    ):
      PyKeyValueFactory.from_obj_arg(1)
    with self.assertRaisesRegex(
        TypeError, 'expecting dict_factory to be callable, got int'
    ):
      PyKeyValueFactory.from_dict_arg(1)

  @parameterized.parameters(
      (int, 'int'),
      (tuple, 'tuple'),
      (list[int], r'list\[int\]'),
      (collections.OrderedDict, r'collections\.OrderedDict'),
      (
          collections.OrderedDict[str, int],
          r'collections\.OrderedDict\[str, int\]',
      ),
      (typing.Dict, r'typing\.Dict'),
      (types.GenericAlias(dict, (int,)), r'dict\[int\]'),
      (typing.Mapping[str, int], r'typing\.Mapping\[str, int\]'),
      (
          collections_abc.Mapping[str, int],
          r'collections\.abc\.Mapping\[str, int\]',
      ),
      (collections.UserDict[str, int], r'collections\.UserDict\[str, int\]'),
      (typing.Annotated[dict, 'm'], r"typing\.Annotated\[dict, 'm'\]"),
      (typing.Annotated[Node, 'm'], r"typing\.Annotated\[.*Node, 'm'\]"),
      (Box[int], r'.*Box\[int\]'),
      (_SubNamespace, '_SubNamespace'),
      (lambda **kw: kw, r'<function .*<lambda>.*>'),
      (collections.namedtuple('NamedTuple', ['x']), 'NamedTuple'),
      (Node(), r'Node\(value=None, next=None\)'),
  )
  def test_for_target_class_unsupported_class(self, cls, name):
    with self.assertRaisesRegex(
        ValueError,
        f'requested output class is {name}; expected a dataclass, '
        'SimpleNamespace or dict',
    ):
      PyKeyValueFactory.for_target_class(cls)

  def test_for_target_class_unsupported_bad_repr(self):
    with self.assertRaisesRegex(
        ValueError,
        'requested output class is <unknown>; expected a dataclass, '
        'SimpleNamespace or dict',
    ):
      PyKeyValueFactory.for_target_class(_BadRepr())

  def test_custom_metaclass_call_uses_one_phase(self):
    calls = []

    class CustomMeta(type):

      def __call__(cls, **kwargs):
        calls.append(kwargs)
        return super().__call__(**kwargs)

    @dataclasses.dataclass
    class CustomObj(metaclass=CustomMeta):
      a: int

    factory = PyKeyValueFactory.for_target_class(CustomObj)
    self.assertIsNone(factory.preallocate())
    res = _build(factory, ['a'], [1])
    self.assertIs(type(res), CustomObj)
    self.assertEqual(res.a, 1)
    self.assertEqual(calls, [{'a': 1}])

  @parameterized.parameters(
      (Node, 'next'),
      (FrozenNode, 'next'),
  )
  def test_two_phase_supports_cycles(self, cls, key):
    factory = PyKeyValueFactory.for_target_class(cls)
    slot = factory.preallocate()
    self.assertIs(type(slot), cls)
    res = factory.build(slot, [key], [slot])
    self.assertIs(res, slot)
    self.assertIs(getattr(res, key), res)

  @parameterized.parameters(
      (
          PyKeyValueFactory.for_target_class,
          Node,
          ['unknown'],
          [1],
          TypeError,
          'unexpected keyword argument',
      ),
      (
          PyKeyValueFactory.from_obj_arg,
          _failing_factory,
          ['a'],
          [1],
          RuntimeError,
          'boom',
      ),
      (
          PyKeyValueFactory.for_target_class,
          _BadInit,
          ['a'],
          [1],
          TypeError,
          r"__init__\(\) should return None, not 'int'",
      ),
  )
  def test_build_errors_are_propagated(
      self, make_factory, target_cls, keys, values, exc_type, message_regex
  ):
    factory = make_factory(target_cls)
    with self.assertRaisesRegex(exc_type, message_regex):
      _build(factory, keys, values)

  def test_two_phase_staticmethod_init(self):
    calls = []

    @dataclasses.dataclass(init=False)
    class StaticInit:

      @staticmethod
      def __init__(**kwargs):
        calls.append(kwargs)

    factory = PyKeyValueFactory.for_target_class(StaticInit)
    self.assertIsNotNone(factory.preallocate())
    res = _build(factory, ['a'], [1])
    self.assertIs(type(res), StaticInit)
    self.assertEqual(calls, [{'a': 1}])

  def test_two_phase_preallocate_error_is_propagated(self):
    @dataclasses.dataclass
    class Abstract(abc.ABC):

      @abc.abstractmethod
      def f(self):
        pass

    factory = PyKeyValueFactory.for_target_class(Abstract)
    with self.assertRaisesRegex(TypeError, "Can't instantiate abstract class"):
      factory.preallocate()
    with self.assertRaisesRegex(TypeError, "Can't instantiate abstract class"):
      factory.build(None, [], [])


if __name__ == '__main__':
  absltest.main()
