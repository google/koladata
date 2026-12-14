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

from collections import abc
import types
import typing

from absl.testing import absltest
from absl.testing import parameterized
from koladata.base.py_conversions import testing_clib

# Registers the conversion of raw Python exceptions from absl::Status.
from koladata.types import data_slice as _

PyKeyValueFactory = testing_clib.PyKeyValueFactory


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
      (abc.Sequence[int], list, [1, 2]),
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

  def test_simple_namespace_requires_string_names(self):
    factory = PyKeyValueFactory.simple_namespace()
    with self.assertRaisesRegex(TypeError, 'must be strings'):
      _build(factory, [1], [2])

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
  )
  def test_singleton_rejects_invalid_slot(
      self, get_factory, wrong_slot, keys, values
  ):
    with self.assertRaisesRegex(
        ValueError, 'must be the result of Preallocate'
    ):
      get_factory().build(wrong_slot, keys, values)

  @parameterized.parameters(
      (PyKeyValueFactory.dict, ['a', 'b'], [1]),
      (PyKeyValueFactory.dict, ['a'], [1, 2]),
      (PyKeyValueFactory.simple_namespace, ['a', 'b'], [1]),
      (PyKeyValueFactory.simple_namespace, ['a'], [1, 2]),
  )
  def test_mismatched_keys_and_values_length(self, get_factory, keys, values):
    with self.assertRaisesRegex(ValueError, 'same size'):
      get_factory().build(None, keys, values)

  def test_dict_unhashable_key_error(self):
    with self.assertRaisesRegex(TypeError, 'unhashable'):
      _build(PyKeyValueFactory.dict(), [[]], [1])


if __name__ == '__main__':
  absltest.main()
