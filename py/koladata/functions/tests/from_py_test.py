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

import collections
import copy
import dataclasses
import enum
import gc
import re
import sys
import threading
import time
import types
from typing import Any, NamedTuple
from unittest import mock

from absl.testing import absltest
from absl.testing import parameterized
from koladata.functions import attrs
from koladata.functions import functions as fns
from koladata.functions import object_factories
from koladata.functions import proto_conversions
from koladata.functions import py_conversions
from koladata.functions.tests import test_pb2
from koladata.operators import kde_operators
from koladata.testing import testing
from koladata.types import data_slice
from koladata.types import schema_constants

kde = kde_operators.kde
kd = kde_operators.kd
kd_internal = kde_operators.kd_internal
ds = data_slice.DataSlice.from_vals


@dataclasses.dataclass
class NestedKlass:
  x: str

  def __hash__(self):
    return hash(self.x)


@dataclasses.dataclass
class TestKlass:
  a: int
  b: NestedKlass
  c: bytes
  x: str = 'x'


@dataclasses.dataclass
class TestKlassInternals:
  a: int
  b: float


@dataclasses.dataclass
class KlassWithSchemaAttr:
  schema: int


from_py = py_conversions.from_py


def _get_child_list_item_id(parent_itemid, **kwargs):
  child_itemid = kde.uuid(
      '__from_py_child__',
      parent=parent_itemid,
      **kwargs,
  ).eval()
  return kde.uuid_for_list(
      '',
      base_itemid=child_itemid,
  ).eval()


def _get_child_dict_item_id(parent_itemid, **kwargs):
  child_itemid = kde.uuid(
      '__from_py_child__',
      parent=parent_itemid,
      **kwargs,
  ).eval()
  return kde.uuid_for_dict(
      '',
      base_itemid=child_itemid,
  ).eval()


def _get_child_entity_item_id(parent_itemid, **kwargs):
  return kde.uuid(
      '__from_py_child__',
      parent=parent_itemid,
      **kwargs,
  ).eval()


def _get_recursive_list(exponential=True):
  py_l = []
  bottom_l = py_l
  for _ in range(3):
    if exponential:
      py_l = [py_l, py_l]
    else:
      py_l = [py_l]
  level_1_l = py_l
  py_l = [level_1_l]
  bottom_l.append(level_1_l)
  return py_l


def _get_deep_list_schema():
  schema = kde.list_schema(schema_constants.OBJECT).eval()
  for _ in range(3):
    schema = kde.list_schema(schema).eval()
  return schema


def _get_recursive_list_schema():
  list_schema = kde.list_schema(schema_constants.INT32).eval()
  top_list_schema = kde.list_schema(list_schema).eval()
  top_list_schema = top_list_schema.with_attrs(
      __items__=list_schema.with_attrs(__items__=top_list_schema)
  )
  return top_list_schema


def _get_recursive_dict(exponential=True):
  py_d = {}
  bottom_d = py_d
  for i in range(3):
    if exponential:
      py_d = {f'd{i}': py_d, f'e{i}': py_d}
    else:
      py_d = {f'd{i}': py_d}

  level_1_d = py_d
  py_d = {'top': level_1_d}
  bottom_d['cycle'] = level_1_d
  return py_d


def _get_recursive_obj():
  @dataclasses.dataclass
  class A:
    value: str = '123'
    children: list[Any] | None = None

  py_obj = A()
  bottom_obj = py_obj
  for _ in range(3):
    py_obj = A(children=[py_obj])
  level_1_obj = py_obj
  bottom_obj.children = [level_1_obj]
  return py_obj


def _get_deep_dict_schema():
  schema = kde.dict_schema(
      schema_constants.STRING, schema_constants.OBJECT
  ).eval()
  for _ in range(3):
    schema = kde.dict_schema(schema_constants.STRING, schema).eval()
  return schema


def _get_recursive_dict_schema():
  dict_schema = kde.dict_schema(
      schema_constants.STRING, schema_constants.INT32
  ).eval()
  top_dict_schema = kde.dict_schema(schema_constants.STRING, dict_schema).eval()
  top_dict_schema = top_dict_schema.with_attrs(
      __values__=dict_schema.with_attrs(__values__=top_dict_schema)
  )
  return top_dict_schema


def _get_deep_obj_schema():
  schema = kde.uu_schema(
      a=schema_constants.INT32, cycle=schema_constants.OBJECT
  ).eval()
  for i in range(3):
    schema = kde.uu_schema(**{f'd{i}': schema}).eval()
  schema = kde.uu_schema(top=schema).eval()
  return schema


def _get_recursive_obj_schema():
  return kde.named_schema(
      'TreeNode',
      value=schema_constants.STRING,
      children=kde.list_schema(kde.named_schema('TreeNode').eval()).eval(),
  ).eval()


@dataclasses.dataclass
class _A:
  x: float | None = None
  y: list[str] | None = None


@dataclasses.dataclass
class _B:
  a_list: list[_A] | None = None
  a_dict: dict[str, _A] | None = None
  a_obj: _A | None = None


@dataclasses.dataclass
class _C:
  b: list[_B]


def _get_sparse_py_object():
  a1 = _A(x=1.0, y=['a', 'b', None])  # pyrefly: ignore[bad-argument-type]
  a2 = _A(x=2.0)

  b1 = _B(a_list=[a1, a2], a_obj=a1)
  b2 = _B(a_list=None, a_dict={'a': a1, 'b': a2, 'c': None})  # pyrefly: ignore[bad-assignment]
  return _C(b=[b1, b2, None])  # pyrefly: ignore[bad-argument-type]


def get_sparse_kd_object():
  schema_a = kde.schema.new_schema(
      x=schema_constants.FLOAT32,
      y=kde.list_schema(schema_constants.STRING).eval(),
  ).eval()
  schema_b = kde.schema.new_schema(
      a_list=kde.list_schema(schema_a).eval(),
      a_dict=kde.dict_schema(schema_constants.STRING, schema_a).eval(),
      a_obj=schema_a,
  ).eval()
  schema_c = kde.schema.new_schema(
      b=kde.list_schema(schema_b).eval(),
  ).eval()
  kd_a1 = schema_a.new(x=1.0, y=fns.list(['a', 'b', None]))
  kd_a2 = schema_a.new(x=2.0)
  return schema_c.new(
      b=fns.list([
          schema_b.new(a_list=fns.list([kd_a1, kd_a2]), a_obj=kd_a1),
          schema_b.new(
              a_list=None,
              a_dict=fns.dict({'a': kd_a1, 'b': kd_a2, 'c': None}),
          ),
          None,
      ])
  )


def _create_test_proto():
  return test_pb2.MessageA(
      some_text='thing 1',
      some_float=1.0,
      message_b_list=[
          test_pb2.MessageB(text='a'),
          test_pb2.MessageB(text='b'),
          test_pb2.MessageB(text='c'),
      ],
  )


@dataclasses.dataclass
class LikeProtoClass:
  some_text: str
  some_float: float
  message_b_list: list[test_pb2.MessageB]


def _create_obj_like_proto():
  return LikeProtoClass(
      some_text='thing 2',
      some_float=2.0,
      message_b_list=[
          test_pb2.MessageB(text='a'),
          test_pb2.MessageB(text='b'),
          test_pb2.MessageB(text='c'),
      ],
  )


def _get_schema_like_proto():
  return kde.schema.new_schema(
      some_text=schema_constants.STRING,
      some_float=schema_constants.FLOAT32,
      message_b_list=kde.list_schema(
          kde.schema.new_schema(text=schema_constants.STRING)
      ).eval(),
  ).eval()


def _expected_proto_text_schema(schema):
  return (
      schema_constants.OBJECT
      if schema == schema_constants.OBJECT
      else schema_constants.STRING
  )


class FromPyTest(parameterized.TestCase):

  @parameterized.named_parameters([
      ('auto_schema', None),
      ('object_schema', schema_constants.OBJECT),
  ])
  def test_none_in_complex_structures(self, input_schema):

    obj = _get_sparse_py_object()

    expected_obj = get_sparse_kd_object()

    if input_schema is None:
      expected_schema = expected_obj.get_schema()
    else:
      expected_schema = schema_constants.OBJECT

    from_py_obj = from_py(obj, schema=input_schema)

    testing.assert_equivalent(from_py_obj.get_schema(), expected_schema)
    testing.assert_equivalent(from_py_obj, expected_obj, schemas_equality=False)

  def test_none_in_complex_structures_with_actual_schema(self):

    obj = _get_sparse_py_object()

    expected_obj = get_sparse_kd_object()

    expected_schema = expected_obj.get_schema()
    from_py_obj = from_py(obj, schema=expected_schema)

    testing.assert_equivalent(from_py_obj.get_schema(), expected_schema)
    testing.assert_equivalent(from_py_obj, expected_obj)

  # More detailed tests for conversions to Koda OBJECT are located in
  # obj_test.py.
  def test_object(self):
    obj = from_py({'a': {'b': [1, 2, 3]}})
    testing.assert_equal(obj.get_schema().no_bag(), schema_constants.OBJECT)
    testing.assert_dicts_keys_equal(obj, ds(['a'], schema_constants.OBJECT))
    values = obj['a']
    testing.assert_equal(values.get_schema().no_bag(), schema_constants.OBJECT)
    testing.assert_dicts_keys_equal(values, ds(['b'], schema_constants.OBJECT))
    nested_values = values['b']
    testing.assert_equal(
        nested_values.get_schema().no_bag(), schema_constants.OBJECT
    )
    testing.assert_equal(
        nested_values[:],
        ds([1, 2, 3], schema_constants.OBJECT).with_bag(obj.get_bag()),
    )

    ref = fns.obj().ref()
    testing.assert_equal(from_py([ref], from_dim=1), ds([ref]))

  def test_same_bag(self):
    db = object_factories.mutable_bag()
    o1 = db.obj()
    o2 = db.obj()

    res = from_py(o1)
    testing.assert_equal_by_fingerprint(res.get_bag(), db)

    res = from_py([[o1, o2], [42]], from_dim=2)
    self.assertTrue(res.get_bag().is_mutable())
    testing.assert_equal(
        res, ds([[o1, o2], [42]], schema_constants.OBJECT).with_bag(db)
    )

    # The result databag is not the same in case of entity schema.
    l1 = db.list()
    l2 = db.list()
    with self.assertRaisesRegex(
        ValueError,
        'could not parse list of primitives / data items on the same level: '
        'cannot find a common schema',
    ):
      _ = from_py([[l1, l2], [o1, o2]], from_dim=2, schema=None)

    res = from_py(
        [[l1, l2], [o1, o2]], from_dim=2, schema=schema_constants.OBJECT
    )
    testing.assert_equivalent(
        res, ds([[l1, l2], [o1, o2]], schema_constants.OBJECT)
    )

    res = from_py([[o1, o2], [l1, l2], [42]], from_dim=2)
    testing.assert_equivalent(
        res,
        ds([[o1, o2], [l1, l2], [42]], schema_constants.OBJECT),
    )

  def test_does_not_borrow_data_from_input_db(self):
    db = object_factories.mutable_bag()
    e1 = db.new(a=42, schema='S')
    e2 = db.new(a=12, schema='S')
    lst = [e1, e2]
    res = from_py(lst)
    self.assertNotEqual(e1.get_bag().fingerprint, res.get_bag().fingerprint)
    self.assertFalse(res.get_bag().is_mutable())

  def test_can_use_frozen_input_bag(self):
    db = object_factories.mutable_bag()
    e = db.new(a=12, schema='S').freeze_bag()
    lst = [e]

    res = from_py(lst)
    testing.assert_equal(res[:].a.no_bag(), ds([12], schema_constants.INT32))

  def test_different_bags(self):
    o1 = fns.obj()  # bag 1
    o2 = fns.list()  # bag 2
    with self.assertRaisesRegex(
        ValueError,
        'could not parse list of primitives / data items on the same level: '
        'cannot find a common schema',
    ):
      _ = from_py([[o1, o2], [42]], from_dim=2, schema=None)

    res = from_py([[o1, o2], [42]], from_dim=2, schema=schema_constants.OBJECT)
    testing.assert_equal(
        res.no_bag(),
        ds([[o1, o2], [42]], schema_constants.OBJECT).no_bag(),
    )

  def test_list(self):
    l = from_py([1, 2, 3])
    testing.assert_equal(l[:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT))
    self.assertFalse(l.get_bag().is_mutable())

    l = from_py([1, 3.14])
    testing.assert_equal(l[:].no_bag(), ds([1, 3.14], schema_constants.OBJECT))

    l = from_py([[1, 2, 3], 4], from_dim=0)
    self.assertEqual(l.get_ndim(), 0)
    testing.assert_equal(
        l[:].S[0][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
    )
    testing.assert_equal(
        l[:].S[1], ds(4, schema_constants.OBJECT).with_bag(l.get_bag())
    )
    self.assertFalse(l.get_bag().is_mutable())

    l = from_py([[1, 2, 3], 4], from_dim=1)
    testing.assert_equal(
        l.S[0][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
    )
    testing.assert_equal(
        l.S[1], ds(4, schema_constants.OBJECT).with_bag(l.get_bag())
    )
    self.assertFalse(l.get_bag().is_mutable())

  def test_list_auto_schema(self):
    l = from_py([1, 2, 3], schema=None)
    testing.assert_equal(l[:].no_bag(), ds([1, 2, 3]))
    self.assertFalse(l.get_bag().is_mutable())

    l = from_py([1, 3.14], schema=None)
    testing.assert_equal(l[:].no_bag(), ds([1, 3.14]))

    with self.assertRaisesRegex(
        ValueError,
        'schema mismatch: expected list/tuple',
    ):
      _ = from_py([[1, 2, 3], 4], from_dim=0, schema=None)

    with self.assertRaisesRegex(
        ValueError,
        'schema mismatch: expected list/tuple',
    ):
      _ = from_py([[1, 2, 3], 4], from_dim=1, schema=None)

  def test_list_with_none(self):
    l = from_py([None, [1, 2, 3], [4, 5]])
    testing.assert_equal(l[:].S[0].no_bag(), ds(None, schema_constants.OBJECT))
    testing.assert_equal(
        l[:].S[1][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
    )
    testing.assert_equal(
        l[:].S[2][:].no_bag(), ds([4, 5], schema_constants.OBJECT)
    )
    self.assertFalse(l.get_bag().is_mutable())

    l = from_py([[1, 2, 3], [4, 5], None])
    testing.assert_equal(l[:].S[2].no_bag(), ds(None, schema_constants.OBJECT))
    testing.assert_equal(
        l[:].S[0][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
    )
    testing.assert_equal(
        l[:].S[1][:].no_bag(), ds([4, 5], schema_constants.OBJECT)
    )
    self.assertFalse(l.get_bag().is_mutable())

  # More detailed tests for conversions to Koda Entities for Lists are located
  # in new_test.py.
  def test_list_with_schema(self):
    # Python list items can be various Python / Koda objects that are normalized
    # to Koda Items.
    l = from_py(
        [1, 2, 3], schema=kde.list_schema(schema_constants.FLOAT32).eval()
    )
    testing.assert_allclose(l[:].no_bag(), ds([1.0, 2.0, 3.0]))

    l = from_py(
        [[1, 2], [ds(42, schema_constants.INT64)]],
        schema=kde.list_schema(
            kde.list_schema(schema_constants.FLOAT64)
        ).eval(),
    )
    testing.assert_allclose(
        l[:][:].no_bag(), ds([[1.0, 2.0], [42.0]], schema_constants.FLOAT64)
    )

    l = from_py(
        [1, 3.14], schema=kde.list_schema(schema_constants.OBJECT).eval()
    )
    testing.assert_equal(l[:].no_bag(), ds([1, 3.14], schema_constants.OBJECT))

    l = from_py(
        [{'a': 2, 'b': 4}, {'c': 6, 'd': 8}],
        schema=kde.list_schema(
            kde.dict_schema(schema_constants.STRING, schema_constants.INT32)
        ).eval(),
    )
    testing.assert_equal(
        l[:]['a'].no_bag(), ds([2, None], schema_constants.INT32)
    )
    testing.assert_equal(
        l[:]['b'].no_bag(), ds([4, None], schema_constants.INT32)
    )
    testing.assert_equal(
        l[:]['c'].no_bag(), ds([None, 6], schema_constants.INT32)
    )
    testing.assert_equal(
        l[:]['d'].no_bag(), ds([None, 8], schema_constants.INT32)
    )

  def test_list_schema_mismatch(self):
    with self.assertRaisesRegex(ValueError, 'schema mismatch'):
      from_py(
          [[1], 2, 3],
          schema=kde.list_schema(schema_constants.INT32).eval(),
          from_dim=1,
      )

  def test_dict_schema_mismatch(self):
    with self.assertRaisesRegex(ValueError, 'schema mismatch'):
      from_py(
          [{'a': 1}, 2, 3],
          schema=kde.dict_schema(
              schema_constants.INT32, schema_constants.INT32
          ).eval(),
          from_dim=1,
      )

  @parameterized.named_parameters([
      ('list', [1, 2, 3]),
      ('dict', {'a': 2, 'b': 4}),
      ('list of dicts', [{'a': 2, 'b': 4}, {'c': 6, 'd': 8}]),
      ('empty_tuple', ()),
      ('tuple', (1, 2, 3)),
      ('obj', dataclasses.make_dataclass('Obj', [('x', int)])(x=123)),
  ])
  def test_same_objects_converted_to_different_items(self, input_obj):
    d = from_py({'x': input_obj, 'y': input_obj})
    self.assertNotEqual(d['x'].get_itemid(), d['y'].get_itemid())
    self.assertEqual(d['x'].to_py(), d['y'].to_py())
    l = from_py([input_obj, input_obj])
    self.assertNotEqual(l[0].get_itemid(), l[1].get_itemid())
    self.assertEqual(l[0].to_py(), l[1].to_py())
    o = from_py({'x': input_obj, 'y': input_obj}, dict_as_obj=True)
    self.assertNotEqual(o.x.get_itemid(), o.y.get_itemid())
    self.assertEqual(o.x.to_py(), o.y.to_py())

  def test_dict_with_object_schema(self):
    # Python dictionary keys and values can be various Python / Koda objects
    # that are normalized to Koda Items.
    d = from_py(
        {ds('a'): [1, 2], 'b': [42]},
        schema=schema_constants.OBJECT,
    )
    testing.assert_dicts_keys_equal(d, ds(['a', 'b'], schema_constants.OBJECT))
    testing.assert_equal(
        d[ds(['a', 'b'])][:].no_bag(),
        ds([[1, 2], [42]], schema_constants.OBJECT),
    )

    d = from_py(
        {ds('a'): {2: 3}, 'b': 3.14},
        schema=kde.dict_schema(
            schema_constants.OBJECT, schema_constants.OBJECT
        ).eval(),
    )
    testing.assert_dicts_keys_equal(d, ds(['a', 'b'], schema_constants.OBJECT))
    testing.assert_dicts_keys_equal(
        d[ds(['a'])], ds([[2]], schema_constants.OBJECT)
    )
    testing.assert_equal(
        d[ds(['a'])][ds([2])].no_bag(), ds([3], schema_constants.OBJECT)
    )
    testing.assert_equal(
        d[ds(['b'])].no_bag(), ds([3.14], schema_constants.OBJECT)
    )

  # More detailed tests for conversions to Koda Entities for Dicts are located
  # in new_test.py.
  def test_dict_with_schema(self):
    # Python dictionary keys and values can be various Python / Koda objects
    # that are normalized to Koda Items.
    d = from_py(
        {ds('a'): [1, 2], 'b': [42]},
        schema=kde.dict_schema(
            schema_constants.STRING, kde.list_schema(schema_constants.INT32)
        ).eval(),
    )
    testing.assert_dicts_keys_equal(d, ds(['a', 'b']))
    testing.assert_equal(d[ds(['a', 'b'])][:].no_bag(), ds([[1, 2], [42]]))

    d = from_py(
        {ds('a'): 1, 'b': 3.14},
        schema=kde.dict_schema(
            schema_constants.STRING, schema_constants.OBJECT
        ).eval(),
    )
    testing.assert_dicts_keys_equal(d, ds(['a', 'b']))
    testing.assert_equal(
        d[ds(['a', 'b'])].no_bag(), ds([1, 3.14], schema_constants.OBJECT)
    )

  def test_primitive(self):
    item = from_py(42, schema=None)
    testing.assert_equal(item.no_bag(), ds(42))
    self.assertFalse(item.has_bag())

    item = from_py(42, schema=schema_constants.FLOAT32)
    testing.assert_equal(item, ds(42.0))
    self.assertFalse(item.has_bag())

    item = from_py(42, schema=schema_constants.OBJECT)
    testing.assert_equal(item.no_bag(), ds(42, schema_constants.OBJECT))
    self.assertFalse(item.has_bag())

  def test_primitive_float64(self):
    item = from_py(0.1, schema=schema_constants.FLOAT64)
    testing.assert_equal(item, fns.float64(0.1))

    float_list = from_py(
        [0.1], schema=kde.list_schema(schema_constants.FLOAT64).eval()
    )
    testing.assert_equal(float_list[:].no_bag(), fns.float64([0.1]))

  def test_string_to_float64_fails(self):
    with self.assertRaisesRegex(ValueError, 'the schema is incompatible'):
      _ = from_py('3.14', schema=schema_constants.FLOAT64)

  def test_primitive_int_enum(self):
    class MyIntEnum(enum.IntEnum):
      A = 1
      B = 2
      C = 2**33

    testing.assert_equal(from_py(MyIntEnum.A, schema=None), ds(1))
    testing.assert_equal(from_py(MyIntEnum.B, schema=None), ds(2))
    testing.assert_equal(from_py(MyIntEnum.C, schema=None), ds(2**33))

  def test_primitive_str_enum(self):
    class MyStrEnum(enum.StrEnum):
      A = 'a'
      B = 'b'

    testing.assert_equal(from_py(MyStrEnum.A, schema=None), ds('a'))
    testing.assert_equal(from_py(MyStrEnum.B, schema=None), ds('b'))

  def test_primitive_casting_error(self):
    with self.assertRaisesRegex(
        ValueError,
        re.escape("""the schema is incompatible:
expected schema: BYTES
assigned schema: MASK"""),
    ):
      from_py(b'xyz', schema=schema_constants.MASK)

  def test_primitive_down_casting_error(self):
    with self.assertRaisesRegex(
        ValueError,
        re.escape("""the schema is incompatible:
expected schema: FLOAT32
assigned schema: INT32"""),
    ):
      from_py(3.14, schema=schema_constants.INT32)
    with self.assertRaisesRegex(
        ValueError,
        re.escape("""the schema is incompatible:
expected schema: FLOAT32
assigned schema: INT32"""),
    ):
      from_py([1, 3.14], from_dim=1, schema=schema_constants.INT32)

  def test_primitives_common_schema(self):
    res = from_py([1, 3.14], from_dim=1, schema=None)
    testing.assert_equal(res, ds([1.0, 3.14]))
    self.assertFalse(res.has_bag())

  def test_primitives_object(self):
    res = from_py([1, 3.14], from_dim=1, schema=schema_constants.OBJECT)
    testing.assert_equal(res.no_bag(), ds([1, 3.14], schema_constants.OBJECT))
    self.assertFalse(res.has_bag())

  def test_empty_object(self):
    res = from_py(None, schema=schema_constants.OBJECT)
    testing.assert_equal(res.no_bag(), ds(None, schema_constants.OBJECT))
    self.assertFalse(res.has_bag())

    res = from_py([], from_dim=1, schema=schema_constants.OBJECT)
    testing.assert_equal(res.no_bag(), ds([], schema_constants.OBJECT))
    self.assertFalse(res.has_bag())

    res = from_py([None, None], from_dim=1, schema=schema_constants.OBJECT)
    testing.assert_equal(
        res.no_bag(), ds([None, None], schema_constants.OBJECT)
    )
    self.assertFalse(res.has_bag())

  def test_list_from_dim(self):
    input_list = [[1, 2.0], [3, 4]]

    l0 = from_py(input_list, from_dim=0)
    self.assertEqual(l0.get_ndim(), 0)
    testing.assert_equal(
        l0[:][:],
        ds(input_list, schema_constants.OBJECT).with_bag(l0.get_bag()),
    )

    l1 = from_py(input_list, from_dim=1)
    self.assertEqual(l1.get_ndim(), 1)
    testing.assert_equal(
        l1[:],
        ds(input_list, schema_constants.OBJECT).with_bag(l1.get_bag()),
    )

    l2 = from_py(input_list, from_dim=2)
    self.assertEqual(l2.get_ndim(), 2)
    testing.assert_equal(l2, ds(input_list, schema_constants.OBJECT))

    l3 = from_py([1, 2.0], from_dim=1)
    testing.assert_equal(l3, ds([1, 2.0], schema_constants.OBJECT))

  def test_empty_from_dim(self):
    l0 = from_py([], from_dim=0)
    testing.assert_equal(
        l0[:], ds([], schema_constants.OBJECT).with_bag(l0.get_bag())
    )

    l1 = from_py([], from_dim=1)
    testing.assert_equal(
        l1, ds([], schema_constants.OBJECT).with_bag(l1.get_bag())
    )

  def test_empty_list_of_lists_with_schema(self):
    schema1 = kde.list_schema(schema_constants.FLOAT64).eval()
    schema2 = kde.list_schema(schema1).eval()
    l0 = from_py([], schema=schema2)
    testing.assert_equal(
        l0[:],
        ds([], schema1).with_bag(l0.get_bag()),
    )

  def test_empty_dict_of_dicts_with_schema(self):
    schema1 = kde.dict_schema(
        key_schema=schema_constants.STRING,
        value_schema=schema_constants.FLOAT64,
    ).eval()
    schema2 = kde.dict_schema(
        key_schema=schema_constants.STRING, value_schema=schema1
    ).eval()
    d = from_py({}, schema=schema2)
    testing.assert_equal(
        d[:],
        ds([], schema1).with_bag(d.get_bag()),
    )

  def test_list_from_dim_with_schema(self):
    input_list = [[1, 2.0], [3, 4]]

    l0 = from_py(
        input_list,
        schema=kde.list_schema(
            kde.list_schema(schema_constants.FLOAT64)
        ).eval(),
        from_dim=0,
    )
    self.assertEqual(l0.get_ndim(), 0)
    testing.assert_equal(
        l0[:][:].no_bag(), ds([[1, 2], [3, 4]], schema_constants.FLOAT64)
    )

    l0_object = from_py(
        input_list,
        schema=schema_constants.OBJECT,
        from_dim=0,
    )
    self.assertEqual(l0_object.get_ndim(), 0)

    testing.assert_equal(
        l0_object[:][:].no_bag(),
        ds([[1, 2.0], [3, 4]], schema_constants.OBJECT),
    )

    l1 = from_py(
        input_list,
        schema=kde.list_schema(schema_constants.FLOAT32).eval(),
        from_dim=1,
    )
    self.assertEqual(l1.get_ndim(), 1)
    testing.assert_equal(
        l1[:].no_bag(), ds([[1, 2], [3, 4]], schema_constants.FLOAT32)
    )

    l2 = from_py(input_list, schema=schema_constants.FLOAT64, from_dim=2)
    self.assertEqual(l2.get_ndim(), 2)
    testing.assert_equal(l2, ds([[1, 2], [3, 4]], schema_constants.FLOAT64))

    l3 = from_py(input_list, schema=schema_constants.OBJECT, from_dim=2)
    self.assertEqual(l3.get_ndim(), 2)
    testing.assert_equal(
        l3.no_bag(), ds([[1, 2.0], [3, 4]], schema_constants.OBJECT)
    )

  def test_dict_from_dim(self):
    input_dict = [{ds('a'): [1, 2], 'b': [42]}, {ds('c'): [3, 4], 'd': [34]}]

    d0 = from_py(input_dict, from_dim=0)
    inner_slice = d0[:]
    testing.assert_dicts_keys_equal(
        inner_slice, ds([['a', 'b'], ['c', 'd']], schema_constants.OBJECT)
    )
    testing.assert_equal(
        inner_slice[ds([['a', 'b'], ['c', 'd']])][:].no_bag(),
        ds([[[1, 2], [42]], [[3, 4], [34]]], schema_constants.OBJECT),
    )

    d1 = from_py(input_dict, from_dim=1)
    testing.assert_dicts_keys_equal(
        d1, ds([['a', 'b'], ['c', 'd']], schema_constants.OBJECT)
    )
    testing.assert_equal(
        d1[ds([['a', 'b'], ['c', 'd']])][:].no_bag(),
        ds([[[1, 2], [42]], [[3, 4], [34]]], schema_constants.OBJECT),
    )

  def test_empty_dict(self):
    d0 = from_py({})
    testing.assert_dicts_keys_equal(d0, ds([], schema_constants.OBJECT))

  def test_from_dim_error(self):
    input_list = [[1, 2, 3], 4]

    with self.assertRaisesRegex(
        ValueError,
        'input has to be a valid nested list. non-lists and lists cannot be'
        ' mixed in a level',
    ):
      _ = from_py(input_list, from_dim=2)

    with self.assertRaisesRegex(
        ValueError,
        'could not traverse the nested list of depth 1 up to the level 12',
    ):
      _ = from_py([1, 3.14], from_dim=12)

    with self.assertRaisesRegex(
        ValueError,
        'could not traverse the nested list of depth 1 up to the level 2',
    ):
      _ = from_py([], from_dim=2)

    schema = kde.schema.new_schema(
        a=schema_constants.STRING, b=kde.list_schema(schema_constants.INT32)
    ).eval()
    with self.assertRaisesRegex(
        ValueError,
        'could not traverse the nested list of depth 1 up to the level 2',
    ):
      _ = from_py([], from_dim=2, schema=schema)

  def test_none(self):
    item = from_py(None, schema=None)
    testing.assert_equal(item, ds(None))

  def test_none_object(self):
    item = from_py(None, schema=schema_constants.OBJECT)
    testing.assert_equal(item, ds(None, schema_constants.OBJECT))

  def test_none_with_schema(self):
    item = from_py(None, schema=schema_constants.FLOAT32)
    testing.assert_equal(item, ds(None, schema_constants.FLOAT32))

    for non_struct_schema in (
        schema_constants.ITEMID,
        schema_constants.SCHEMA,
        schema_constants.NONE,
    ):
      with self.subTest(schema=non_struct_schema):
        testing.assert_equal(
            from_py(None, schema=non_struct_schema),
            ds(None, non_struct_schema),
        )
        testing.assert_equal(
            from_py([None, None], from_dim=1, schema=non_struct_schema),
            ds([None, None], non_struct_schema),
        )

    schema = kde.schema.new_schema(
        a=schema_constants.STRING,
        b=kde.list_schema(schema_constants.INT32),
        c=schema_constants.ITEMID,
    ).eval()
    item = from_py(None, schema=schema)
    testing.assert_equivalent(item.get_schema(), schema)
    testing.assert_equal(item.no_bag(), ds(None, schema.no_bag()))

    # Leading None before a DataItem preserves the DataItem under struct and
    # ITEMID schemas.
    entity = fns.new(a='x', b=[1], c=fns.new().get_itemid(), schema=schema)
    testing.assert_equivalent(
        from_py([None, entity], from_dim=1, schema=schema),
        ds([None, entity]),
        ids_equality=True,
    )
    testing.assert_equal(
        from_py(
            [None, entity.get_itemid()],
            from_dim=1,
            schema=schema_constants.ITEMID,
        ),
        ds([None, entity.get_itemid()], schema_constants.ITEMID),
    )

  def test_empty_slice(self):
    res = from_py([], from_dim=1, schema=schema_constants.FLOAT32)
    testing.assert_equal(res.no_bag(), ds([], schema_constants.FLOAT32))
    schema = kde.schema.new_schema(
        a=schema_constants.STRING, b=kde.list_schema(schema_constants.INT32)
    ).eval()
    res = from_py([], from_dim=1, schema=schema)
    testing.assert_equal(res.no_bag(), ds([], schema.no_bag()))

  def test_obj_reference(self):
    obj = fns.obj()
    item = from_py(obj.ref())
    testing.assert_equal(item, obj.no_bag())

  def test_entity_reference_object_schema(self):
    entity = fns.new(x=42).fork_bag()
    item = from_py(entity.ref())
    self.assertTrue(item.has_bag())
    testing.assert_equal(
        item.get_attr('__schema__').no_bag(), entity.get_schema().no_bag()
    )
    testing.assert_equal(
        item.set_schema(entity.get_schema().no_bag()).no_bag(), entity.no_bag()
    )

  def test_entity_reference_auto_schema(self):
    entity = fns.new(x=42).fork_bag()
    item = from_py(entity.ref(), schema=None)
    self.assertFalse(item.has_bag())
    testing.assert_equal(
        kd.schema.unsafe_with_schema(item, entity.get_schema().no_bag()),
        entity.no_bag(),
    )

  def test_entity_reference_with_schema(self):
    entity = fns.new(x=42).fork_bag()
    item = from_py(entity.ref(), schema=entity.get_schema())
    self.assertTrue(item.get_bag().is_mutable())
    # NOTE: Schema bag is unchanged and treated similar to other inputs.
    testing.assert_equal(item, entity)

  def test_dict_as_obj_if_schema_provided(self):
    schema = kde.named_schema('foo', a=schema_constants.INT32).eval()
    d = from_py({'a': 2}, schema=schema)
    self.assertFalse(d.is_dict())
    testing.assert_equal(d.get_schema(), schema.with_bag(d.get_bag()))
    testing.assert_equal(d.a, ds(2).with_bag(d.get_bag()))

  def test_dict_as_obj_if_schema_provided_with_nested_object(self):
    schema = kde.named_schema(
        'foo', a=schema_constants.INT32, b=schema_constants.OBJECT
    ).eval()
    d = from_py({'a': 2, 'b': {'x': 'abc'}}, schema=schema)
    self.assertFalse(d.is_dict())
    testing.assert_equal(d.get_schema(), schema.with_bag(d.get_bag()))

  def test_obj_in_list_if_schema_provided(self):
    @dataclasses.dataclass
    class TestClass:
      a: int

    with self.subTest('list of dicts as objects'):
      schema = kde.list_schema(
          kde.named_schema('foo', a=schema_constants.INT32)
      ).eval()
      d = from_py(
          [None, {'a': 2}, None, {'a': 3}], schema=schema, dict_as_obj=True
      )
      self.assertFalse(d.is_dict())
      testing.assert_equal(d.get_schema(), schema.with_bag(d.get_bag()))
      testing.assert_equal(d[:].a, ds([None, 2, None, 3]).with_bag(d.get_bag()))

      d = from_py(
          [None, {'a': 2}, None, {'a': 3}], schema=None, dict_as_obj=True
      )
      self.assertFalse(d.is_dict())
      testing.assert_equal(d[:].a, ds([None, 2, None, 3]).with_bag(d.get_bag()))

    with self.subTest('list of data items'):
      db = object_factories.mutable_bag()
      entity_schema = db.named_schema('foo', a=schema_constants.INT32)
      ds1 = db.new(a=2, schema=entity_schema)
      ds2 = db.new(a=3, schema=entity_schema)
      schema = db.list_schema(entity_schema)
      d = from_py([ds1, ds2], schema=schema)
      self.assertFalse(d.is_dict())
      testing.assert_equal(d.get_schema(), schema.with_bag(d.get_bag()))
      testing.assert_equal(d[:].a, ds([2, 3]).with_bag(d.get_bag()))

    with self.subTest('list of dataclasses'):
      ds1 = TestClass(a=2)
      ds2 = TestClass(a=3)
      schema = kde.list_schema(
          kde.named_schema('foo', a=schema_constants.INT32)
      ).eval()
      d = from_py([ds1, ds2], schema=schema)
      self.assertFalse(d.is_dict())
      testing.assert_equal(d.get_schema(), schema.with_bag(d.get_bag()))
      testing.assert_equal(d[:].a, ds([2, 3]).with_bag(d.get_bag()))

    with self.subTest('entities mixed with dataclasses'):
      entity_schema = kde.named_schema('foo', a=schema_constants.INT32).eval()
      schema = kde.list_schema(entity_schema).eval()
      entity = fns.new(a=2, schema=entity_schema)
      obj = TestClass(a=3)
      # This works because we can get attributes of both obj and entity.
      x = from_py([obj, entity], schema=schema, dict_as_obj=True)
      self.assertFalse(x.is_dict())
      testing.assert_equal(x.get_schema(), schema.with_bag(x.get_bag()))
      testing.assert_equal(x[:].a, ds([3, 2]).with_bag(x.get_bag()))

      with self.assertRaisesRegex(
          ValueError,
          'could not parse list of primitives / data items on the same level: '
          'object with unsupported type: TestClass',
      ):
        _ = from_py([entity, obj], schema=schema, dict_as_obj=True)

    with self.subTest('entities mixed with dicts'):
      entity_schema = kde.named_schema('foo', a=schema_constants.INT32).eval()
      schema = kde.list_schema(entity_schema).eval()
      entity = fns.new(a=2, schema=entity_schema)
      d = {'a': 3}
      x = from_py([d, entity], schema=schema, dict_as_obj=True)
      testing.assert_equivalent(
          x,
          fns.list(
              [fns.new(a=3, schema=entity_schema), entity],
              item_schema=entity_schema,
          ),
      )

  def test_dict_as_obj_object(self):
    obj = from_py(
        {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        dict_as_obj=True,
    )

    expected_schema = schema_constants.OBJECT
    expected_b_schema = schema_constants.OBJECT

    testing.assert_equivalent(obj.get_schema(), expected_schema)
    self.assertCountEqual(attrs.dir(obj), ['a', 'b', 'c'])
    testing.assert_equal(obj.a.no_bag(), ds(42, schema=schema_constants.OBJECT))
    b = obj.b
    testing.assert_equivalent(b.get_schema(), expected_b_schema)
    testing.assert_equal(
        b.x.no_bag(), ds('abc', schema=schema_constants.OBJECT)
    )
    testing.assert_equal(
        obj.c.no_bag(), ds(b'xyz', schema=schema_constants.OBJECT)
    )

  def test_dict_as_obj_auto_schema(self):
    obj = from_py(
        {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        dict_as_obj=True,
        schema=None,
    )

    expected_b_schema = kde.schema.new_schema(x=schema_constants.STRING).eval()
    expected_schema = kde.schema.new_schema(
        a=schema_constants.INT32,
        b=expected_b_schema,
        c=schema_constants.BYTES,
    ).eval()

    testing.assert_equivalent(obj.get_schema(), expected_schema)
    self.assertCountEqual(attrs.dir(obj), ['a', 'b', 'c'])
    testing.assert_equal(obj.a.no_bag(), ds(42))
    b = obj.b
    testing.assert_equivalent(b.get_schema(), expected_b_schema)
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(obj.c.no_bag(), ds(b'xyz'))

  def test_dict_as_obj_different_keys_values_object_schema(self):
    obj = from_py(
        [
            {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
            {'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        ],
        dict_as_obj=True,
    )

    testing.assert_equivalent(obj.get_schema(), schema_constants.OBJECT)
    first_obj = obj[:].S[0]
    self.assertCountEqual(attrs.dir(first_obj), ['a', 'b', 'c'])
    testing.assert_equal(
        first_obj.a.no_bag(), ds(42, schema=schema_constants.OBJECT)
    )
    b = first_obj.b
    testing.assert_equivalent(b.get_schema(), schema_constants.OBJECT)
    testing.assert_equal(
        b.x.no_bag(), ds('abc', schema=schema_constants.OBJECT)
    )
    testing.assert_equal(
        first_obj.c.no_bag(), ds(b'xyz', schema=schema_constants.OBJECT)
    )

    second_obj = obj[:].S[1]
    attr_list = ['b', 'c']
    self.assertCountEqual(attrs.dir(second_obj), attr_list)
    b = second_obj.b
    testing.assert_equivalent(b.get_schema(), schema_constants.OBJECT)
    testing.assert_equal(
        b.x.no_bag(), ds('abc', schema=schema_constants.OBJECT)
    )
    testing.assert_equal(
        second_obj.c.no_bag(), ds(b'xyz', schema=schema_constants.OBJECT)
    )

  @parameterized.named_parameters(
      ('dict_as_obj', True),
      ('dict_as_dict', False),
  )
  def test_object_schema_bulk(self, dict_as_obj):
    @dataclasses.dataclass
    class A:
      x: int

    entity = fns.new(e=1)
    py_obj = [
        {'a': 1, 'b': None},
        {'a': [1, {'d': 2}]},
        {},
        None,
        2,
        'abc',
        [A(x=3), types.SimpleNamespace(x=4, y=None), A(x=5)],
        {1: 'x', 'k': {'z': 5}},
        test_pb2.MessageA(some_text='t1'),
        test_pb2.MessageB(text='u1'),
        test_pb2.MessageA(some_text='t2'),
        test_pb2.MessageB(text='u2'),
        test_pb2.MessageA(some_text='t3'),
        ds(6),
        entity,
        {'f': entity},
    ]
    res = from_py(py_obj, from_dim=1, dict_as_obj=dict_as_obj)
    # Equivalent to converting the elements one by one.
    expected = ds(
        [from_py(x, dict_as_obj=dict_as_obj) for x in py_obj],
        schema_constants.OBJECT,
    )
    testing.assert_equivalent(res, expected)

    # Entities in a DataItem don't change their itemid.
    testing.assert_equal(
        res.S[14].get_itemid().no_bag(), entity.get_itemid().no_bag()
    )

    # Groups of > 2 items (the dicts/objects starting at S[0] and the 3 MessageA
    # protos starting at S[8]) are each allocated together in a single
    # TypedDenseSource, while smaller groups use SparseSource[small_allocs].
    dict_prefix = 'Entity' if dict_as_obj else 'Dict'
    self.assertCountEqual(
        kd_internal.get_attr_memory_stats(res, '__schema__').container.to_py(),
        [
            'SparseSource[small_allocs]',
            (
                'TypedDenseSource[OBJECT_ID,'
                f' alloc_id={dict_prefix}:{res.S[0].no_bag()}]'
            ),
            f'TypedDenseSource[OBJECT_ID, alloc_id=Entity:{res.S[8].no_bag()}]',
        ],
    )
    # One-by-one conversion puts every item into its own small allocation.
    self.assertEqual(
        set(
            kd_internal.get_attr_memory_stats(
                expected, '__schema__'
            ).container.to_py()
        ),
        {'SparseSource[small_allocs]'},
    )
    # Nested list items (the 3 Python objects in S[6]) are also allocated
    # together in bulk.
    self.assertEqual(
        kd_internal.get_attr_memory_stats(
            res.S[6][:], '__schema__'
        ).container.to_py(),
        [
            'TypedDenseSource[OBJECT_ID,'
            f' alloc_id=Entity:{res.S[6][0].no_bag()}]'
        ],
    )

  def test_object_schema_bulk_2d(self):
    py_obj = [[{'a': 1}, [2]], [{'b': 3}]]
    res = from_py(py_obj, from_dim=2, dict_as_obj=True)
    expected = ds(
        [[from_py(x, dict_as_obj=True) for x in row] for row in py_obj],
        schema_constants.OBJECT,
    )
    testing.assert_equivalent(res, expected)

  @parameterized.named_parameters(
      ('fresh', [{'a': i, 'b': [{'c': i}]} for i in range(100)]),
      (
          'one_duplicate',
          [{'a': 0, 'b': [{'c': 0}]}] * 2
          + [{'a': i, 'b': [{'c': i}]} for i in range(1, 100)],
      ),
      ('protos', [test_pb2.MessageA(some_text=f't{i}') for i in range(100)]),
  )
  def test_object_schema_bulk_is_compact(self, py_obj):
    res = from_py(py_obj, from_dim=1, dict_as_obj=True)
    one_by_one = ds(
        [from_py(x, dict_as_obj=True) for x in py_obj], schema_constants.OBJECT
    )
    testing.assert_equivalent(res, one_by_one)
    # One by one, each object / list has its own allocation, which takes much
    # more space than the attribute values themselves.
    self.assertLess(
        res.get_bag().get_approx_byte_size(),
        one_by_one.get_bag().get_approx_byte_size() / 2,
    )

  def test_object_schema_bulk_shared_references(self):
    x = {'a': 1}
    py_obj = [x, x, {'a': x}]
    res = from_py(py_obj, from_dim=1, dict_as_obj=True)
    expected = ds(
        [from_py(item, dict_as_obj=True) for item in py_obj],
        schema_constants.OBJECT,
    )
    testing.assert_equivalent(res, expected)
    self.assertNotEqual(
        res.S[0].get_itemid().no_bag(), res.S[1].get_itemid().no_bag()
    )

  def test_object_schema_bulk_cycle(self):
    d = {}
    d['a'] = [d, d]
    with self.assertRaisesRegex(ValueError, 'recursive .* cannot be converted'):
      from_py([{'a': 1}, d], from_dim=1, dict_as_obj=True)

  def test_object_schema_bulk_duplicate_attr_keys(self):
    class Key(str):
      __hash__ = object.__hash__
      __eq__ = object.__eq__

    for py_obj in [
        [{Key('a'): 1, Key('a'): 2}, {'b': 3}],
        [{Key('a'): 1, Key('a'): 2}, {'b': 3}, {'c': 4}],
        [{'é': 1, ds('é'): 2}, {'b': 3}],
    ]:
      res = from_py(py_obj, from_dim=1, dict_as_obj=True)
      expected = ds(
          [from_py(x, dict_as_obj=True) for x in py_obj],
          schema_constants.OBJECT,
      )
      testing.assert_equivalent(res, expected)

  @parameterized.named_parameters(
      ('dict', {'schema': 1}),
      ('dataclass', KlassWithSchemaAttr(schema=1)),
  )
  def test_object_schema_with_schema_attr(self, py_obj):
    res = from_py(py_obj, dict_as_obj=True, schema=schema_constants.OBJECT)
    testing.assert_equal(res.schema.no_bag(), ds(1, schema_constants.OBJECT))

  def test_dict_as_obj_different_keys_values_auto_schema(self):
    obj = from_py(
        [
            {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
            {'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        ],
        dict_as_obj=True,
        schema=None,
    )
    expected_b_schema = kde.schema.new_schema(x=schema_constants.STRING).eval()
    expected_schema = kde.schema.new_schema(
        a=schema_constants.INT32,
        b=expected_b_schema,
        c=schema_constants.BYTES,
    ).eval()
    expected_schema = kde.schema.list_schema(expected_schema).eval()

    # Becomes not an OBJECT schema in case of None schema.
    testing.assert_equivalent(obj.get_schema(), expected_schema)
    first_obj = obj[:].S[0]
    self.assertCountEqual(attrs.dir(first_obj), ['a', 'b', 'c'])
    testing.assert_equal(first_obj.a.no_bag(), ds(42))
    b = first_obj.b
    testing.assert_equivalent(b.get_schema(), expected_b_schema)
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(first_obj.c.no_bag(), ds(b'xyz'))

    second_obj = obj[:].S[1]
    self.assertCountEqual(attrs.dir(second_obj), ['a', 'b', 'c'])
    b = second_obj.b
    testing.assert_equivalent(b.get_schema(), expected_b_schema)
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(second_obj.c.no_bag(), ds(b'xyz'))

  def test_dict_as_obj_entity_with_schema(self):
    schema = kde.schema.new_schema(
        a=schema_constants.FLOAT32,
        b=kde.schema.new_schema(x=schema_constants.STRING),
        c=schema_constants.BYTES,
    ).eval()
    entity = from_py(
        {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        dict_as_obj=True,
        schema=schema,
    )
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), ['a', 'b', 'c'])
    testing.assert_equal(entity.a.no_bag(), ds(42.0))
    b = entity.b
    testing.assert_equal(b.get_schema().no_bag(), schema.b.no_bag())
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(entity.c.no_bag(), ds(b'xyz'))

  def test_dict_as_obj_entity_with_schema_and_different_keys_values(self):
    entity_schema = kde.schema.new_schema(
        a=schema_constants.FLOAT32,
        b=kde.schema.new_schema(x=schema_constants.STRING),
        c=schema_constants.BYTES,
    ).eval()
    schema = kde.schema.list_schema(entity_schema).eval()
    entity = from_py(
        [
            {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
            {'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        ],
        dict_as_obj=True,
        schema=schema,
    )
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    first_entity = entity[:].S[0]
    self.assertCountEqual(attrs.dir(first_entity), ['a', 'b', 'c'])
    testing.assert_equal(first_entity.a.no_bag(), ds(42.0))
    b = first_entity.b
    testing.assert_equal(b.get_schema().no_bag(), entity_schema.b.no_bag())
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(first_entity.c.no_bag(), ds(b'xyz'))

    second_entity = entity[:].S[1]
    self.assertCountEqual(attrs.dir(second_entity), ['a', 'b', 'c'])
    testing.assert_equal(
        second_entity.a.no_bag(), ds(None, schema_constants.FLOAT32)
    )
    b = second_entity.b
    testing.assert_equal(b.get_schema().no_bag(), entity_schema.b.no_bag())
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(second_entity.c.no_bag(), ds(b'xyz'))

  def test_dict_as_obj_entity_with_nested_object(self):
    schema = kde.schema.new_schema(
        a=schema_constants.INT64,
        b=schema_constants.OBJECT,
        c=schema_constants.BYTES,
    ).eval()
    entity = from_py(
        {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        dict_as_obj=True,
        schema=schema,
    )
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), ['a', 'b', 'c'])
    testing.assert_equal(entity.a.no_bag(), ds(42, schema_constants.INT64))
    obj_b = entity.b
    testing.assert_equal(obj_b.get_schema().no_bag(), schema_constants.OBJECT)
    testing.assert_equal(obj_b.x.no_bag(), ds('abc', schema_constants.OBJECT))
    testing.assert_equal(entity.c.no_bag(), ds(b'xyz'))

  def test_dict_as_obj_entity_incomplete_schema(self):
    schema = kde.schema.new_schema(b=schema_constants.OBJECT).eval()
    entity = from_py(
        {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        dict_as_obj=True,
        schema=schema,
    )
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), ['b'])
    testing.assert_equal(
        entity.b.get_schema().no_bag(), schema_constants.OBJECT
    )
    testing.assert_equal(
        entity.b.x.no_bag(), ds('abc', schema_constants.OBJECT)
    )

  def test_dict_as_obj_entity_empty_schema(self):
    schema = kde.schema.new_schema().eval()
    entity = from_py(
        {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
        dict_as_obj=True,
        schema=schema,
    )
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), [])

  def test_dict_as_obj_bag_adoption(self):
    obj_b = from_py({'x': 'abc'}, dict_as_obj=True)
    obj = from_py({'a': 42, 'b': obj_b}, dict_as_obj=True)
    testing.assert_equal(
        obj.b.x.no_bag(), ds('abc', schema=schema_constants.OBJECT)
    )

  def test_dict_as_obj_entity_incompatible_schema(self):
    schema = kde.schema.new_schema(
        a=schema_constants.INT64,
        b=kde.schema.new_schema(x=schema_constants.FLOAT32),
        c=schema_constants.FLOAT32,
    ).eval()
    error_msg = "schema for attribute 'x' is incompatible"
    with self.assertRaisesRegex(ValueError, error_msg):
      from_py(
          {'a': 42, 'b': {'x': 'abc'}, 'c': ds(b'xyz')},
          dict_as_obj=True,
          schema=schema,
      )

  def test_dict_as_obj_dict_key_is_data_item(self):
    # Object.
    obj = from_py({ds('a'): 42}, dict_as_obj=True)
    self.assertCountEqual(attrs.dir(obj), ['a'])
    testing.assert_equal(obj.a.no_bag(), ds(42, schema_constants.OBJECT))
    # Entity - non STRING schema with STRING item.
    entity = from_py(
        {ds('a', schema_constants.OBJECT): 42},
        dict_as_obj=True,
        schema=kde.schema.new_schema(a=schema_constants.INT32).eval(),
    )
    self.assertCountEqual(attrs.dir(entity), ['a'])
    testing.assert_equal(entity.a.no_bag(), ds(42))

  def test_dict_as_obj_non_unicode_key(self):
    d = from_py({b'xyz': 42}, dict_as_obj=True)
    expected = kd.obj(
        kd.dict(
            {b'xyz': 42},
            key_schema=schema_constants.OBJECT,
            value_schema=schema_constants.OBJECT,
        )
    )
    testing.assert_equivalent(d, expected)

  def test_dict_as_obj_non_text_data_item(self):
    d = from_py({ds(b'abc'): 42}, dict_as_obj=True)
    expected = kd.obj(
        kd.dict(
            {b'abc': 42},
            key_schema=schema_constants.OBJECT,
            value_schema=schema_constants.OBJECT,
        )
    )
    testing.assert_equivalent(d, expected)

  def test_dict_as_obj_int_keys(self):
    d = from_py({1: 42, 2: 43}, dict_as_obj=True)
    expected = kd.obj(
        kd.dict(
            {1: 42, 2: 43},
            key_schema=schema_constants.OBJECT,
            value_schema=schema_constants.OBJECT,
        )
    )
    testing.assert_equivalent(d, expected)

  def test_dict_as_obj_mixed_string_and_int_keys(self):
    d = from_py({'a': 42, 2: 43}, dict_as_obj=True)
    expected = kd.obj(
        kd.dict(
            {'a': 42, 2: 43},
            key_schema=schema_constants.OBJECT,
            value_schema=schema_constants.OBJECT,
        )
    )
    testing.assert_equivalent(d, expected)

  def test_dict_as_obj_nested_int_keys(self):
    obj = from_py(
        {'a': 42, 'b': {1: 2, 3: 4}, 'c': {'x': 'abc'}},
        dict_as_obj=True,
    )
    expected = kd.obj(
        a=ds(42, schema_constants.OBJECT),
        b=kd.obj(
            kd.dict(
                {1: 2, 3: 4},
                key_schema=schema_constants.OBJECT,
                value_schema=schema_constants.OBJECT,
            )
        ),
        c=kd.obj(x=ds('abc', schema_constants.OBJECT)),
    )
    testing.assert_equivalent(obj, expected)

  def test_dict_as_obj_list_of_mixed_dicts(self):
    res = from_py([{'a': 1}, {2: 3}], dict_as_obj=True)
    expected = kd.obj(
        kd.list(
            [
                kd.obj(a=ds(1, schema_constants.OBJECT)),
                kd.obj(
                    kd.dict(
                        {2: 3},
                        key_schema=schema_constants.OBJECT,
                        value_schema=schema_constants.OBJECT,
                    )
                ),
            ],
            item_schema=schema_constants.OBJECT,
        )
    )
    testing.assert_equivalent(res, expected)

  def test_dict_as_obj_list_of_mixed_dicts_auto_schema(self):
    with self.assertRaisesRegex(
        ValueError,
        'cannot deduce schema for dicts with mixed keys',
    ):
      _ = from_py([{'a': 1}, {2: 3}], dict_as_obj=True, schema=None)

    with self.assertRaisesRegex(
        ValueError,
        'could not parse list of primitives / data items on the same level: '
        'object with unsupported type: dict',
    ):
      _ = from_py([1, {'foo': 1}, {1: 2}], dict_as_obj=True, schema=None)

    # Note that in the current implementation, the error message varies
    # depending on the order of the elements in the list. It happens because
    # first `int` triggers the fast conversion path.
    with self.assertRaisesRegex(
        ValueError,
        'cannot deduce schema for dicts with mixed keys',
    ):
      _ = from_py([{'foo': 1}, 1, {1: 2}], dict_as_obj=True, schema=None)

  def test_dict_as_obj_all_int_keys_slice_auto_schema(self):
    res = from_py([{1: 2}, {3: 4}], dict_as_obj=True, schema=None)
    expected = kd.list([kd.dict({1: 2}), kd.dict({3: 4})])
    testing.assert_equivalent(res, expected)

  def test_dict_as_obj_all_str_keys_slice_auto_schema(self):
    res = from_py([{'a': 1}, {'b': 2}], dict_as_obj=True, schema=None)
    schema = kde.schema.new_schema(
        a=schema_constants.INT32, b=schema_constants.INT32
    ).eval()
    expected = kd.list([
        kd.new(a=1, b=None, schema=schema),
        kd.new(a=None, b=2, schema=schema),
    ])
    self.assertTrue(res[:].get_schema().is_entity_schema())
    testing.assert_equivalent(res, expected, schemas_equality=False)

  def test_dict_as_obj_nested_list_mixed_dict_auto_schema(self):
    with self.assertRaisesRegex(
        ValueError,
        'cannot deduce schema for dicts with mixed keys',
    ):
      _ = from_py({'foo': [{'a': 1}, {2: 3}]}, dict_as_obj=True, schema=None)

  def test_dict_as_obj_with_dict_schema(self):
    # Python dictionary keys and values can be various Python / Koda objects
    # that are normalized to Koda Items.
    schema = kde.dict_schema(
        schema_constants.STRING, kde.list_schema(schema_constants.INT32)
    ).eval()
    d = from_py(
        {ds('a'): [1, 2], 'b': [42]},
        schema=schema,
        dict_as_obj=True,
    )
    expected = kd.dict(
        {'a': kd.list([1, 2]), 'b': kd.list([42])},
        schema=schema,
    )
    testing.assert_equivalent(d, expected)

  def test_incompatible_schema(self):
    entity = fns.new(x=1)
    schema = kde.schema.new_schema(x=schema_constants.INT32).eval()
    with self.assertRaisesRegex(
        ValueError,
        re.escape("""the schema is incompatible:
expected schema: ENTITY(x=INT32)
assigned schema: ENTITY(x=INT32)"""),
    ):
      _ = from_py(entity, schema=schema)

  def test_dataclasses_auto_schema(self):
    obj = from_py(TestKlass(42, NestedKlass('abc'), b'xyz'), schema=None)

    expected_b_schema = kde.schema.new_schema(x=schema_constants.STRING).eval()
    expected_schema = kde.schema.new_schema(
        a=schema_constants.INT32,
        b=expected_b_schema,
        c=schema_constants.BYTES,
        x=schema_constants.STRING,
    ).eval()

    testing.assert_equivalent(obj.get_schema(), expected_schema)
    self.assertCountEqual(attrs.dir(obj), ['a', 'b', 'c', 'x'])
    testing.assert_equal(obj.a.no_bag(), ds(42))
    b = obj.b
    testing.assert_equivalent(b.get_schema(), expected_b_schema)
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(obj.c.no_bag(), ds(b'xyz'))
    self.assertFalse(b.is_dict())

  def test_dataclasses_object_schema(self):
    obj = from_py(TestKlass(42, NestedKlass('abc'), b'xyz'))

    expected_schema = schema_constants.OBJECT
    expected_b_schema = schema_constants.OBJECT

    testing.assert_equivalent(obj.get_schema(), expected_schema)
    self.assertCountEqual(attrs.dir(obj), ['a', 'b', 'c', 'x'])
    testing.assert_equal(obj.a.no_bag(), ds(42, schema=schema_constants.OBJECT))
    b = obj.b
    testing.assert_equivalent(b.get_schema(), expected_b_schema)
    testing.assert_equal(
        b.x.no_bag(), ds('abc', schema=schema_constants.OBJECT)
    )
    testing.assert_equal(
        obj.c.no_bag(), ds(b'xyz', schema=schema_constants.OBJECT)
    )
    self.assertFalse(b.is_dict())

  @parameterized.named_parameters(
      (
          'no_schema',
          None,
          None,
      ),
      (
          'obj_schema',
          schema_constants.OBJECT,
          schema_constants.OBJECT,
      ),
      (
          'with_schema',
          kde.schema.new_schema(
              a=kde.schema.new_schema(
                  x=schema_constants.INT32, y=schema_constants.FLOAT32
              ),
              b=schema_constants.INT32,
          ).eval(),
          None,
      ),
  )
  def test_simple_namespace(self, schema, expected_schema):
    class SubNamespace(types.SimpleNamespace):
      pass

    for ns_cls in (types.SimpleNamespace, SubNamespace):
      ns1 = ns_cls(x=1, y=3.14)
      ns2 = ns_cls(a=ns1, b=2)
      obj = from_py(ns2, schema=schema)
      inner_obj = obj.a
      testing.assert_equal(inner_obj.x.no_bag(), ds(1, schema=expected_schema))
      testing.assert_equal(
          inner_obj.y.no_bag(), ds(3.14, schema=expected_schema)
      )
      testing.assert_equal(obj.b.no_bag(), ds(2, schema=expected_schema))

  def test_simple_namespace_with_entity_schema_missing_attrs(self):
    class SubNamespace(types.SimpleNamespace):
      pass

    schema = kde.schema.new_schema(
        x=schema_constants.INT64, y=schema_constants.STRING
    ).eval()
    res = from_py(
        [
            types.SimpleNamespace(x=1),
            types.SimpleNamespace(y='hi', extra=99),
            SubNamespace(x=2),
            types.SimpleNamespace(),
            None,
        ],
        schema=schema,
        from_dim=1,
    )
    expected = fns.slice([
        fns.new(x=1, schema=schema),
        fns.new(y='hi', schema=schema),
        fns.new(x=2, schema=schema),
        fns.new(schema=schema),
        None,
    ])
    testing.assert_equivalent(res, expected)

    # Dataclasses missing schema attributes still raise AttributeError.
    with self.assertRaisesRegex(AttributeError, "has no attribute 'y'"):
      _ = from_py(NestedKlass(x='a'), schema=schema)

    # Class spoofing __class__ = SimpleNamespace does not take the __dict__
    # shortcut and raises AttributeError on missing attributes.
    class SpoofedNamespace:
      __class__ = types.SimpleNamespace

      def __init__(self):
        self.x = 1

    with self.assertRaisesRegex(AttributeError, "has no attribute 'y'"):
      from_py(SpoofedNamespace(), schema=schema)

  def test_mixed_dict_and_objects_with_entity_schema(self):
    @dataclasses.dataclass
    class Item:
      a: int
      b: str
      meta: Any

    class PlainObj:
      a = 4
      b = 'plain'
      meta = None

    entity_schema = kde.schema.new_schema(
        a=schema_constants.INT64,
        b=schema_constants.STRING,
        meta=schema_constants.OBJECT,
    ).eval()
    res = from_py(
        [
            types.SimpleNamespace(a=1, meta=types.SimpleNamespace(x=10)),
            {'a': 2, 'b': 'hi', 'meta': {'y': 20}},
            Item(a=3, b='dc', meta=types.SimpleNamespace(z=30)),
            PlainObj(),
            None,
            types.SimpleNamespace(),
        ],
        schema=entity_schema,
        from_dim=1,
    )
    expected = fns.slice([
        fns.new(
            a=1,
            meta=fns.obj(x=ds(10, schema_constants.OBJECT)),
            schema=entity_schema,
        ),
        fns.new(
            a=2,
            b='hi',
            meta=fns.obj(
                fns.dict(
                    {'y': 20},
                    key_schema=schema_constants.OBJECT,
                    value_schema=schema_constants.OBJECT,
                )
            ),
            schema=entity_schema,
        ),
        fns.new(
            a=3,
            b='dc',
            meta=fns.obj(z=ds(30, schema_constants.OBJECT)),
            schema=entity_schema,
        ),
        fns.new(a=4, b='plain', schema=entity_schema),
        None,
        fns.new(schema=entity_schema),
    ])
    testing.assert_equivalent(res, expected)

    with self.assertRaisesRegex(
        ValueError, 'dict_as_obj requires keys to be valid unicode objects'
    ):
      _ = from_py(
          [types.SimpleNamespace(a=1), {1: 2}],
          schema=entity_schema,
          from_dim=1,
      )

    # STRING DataItem dict keys match schema attributes via str hash/eq.
    di_res = from_py(
        [
            {fns.item('a'): 1, fns.item('b'): 'from_di'},
            types.SimpleNamespace(a=2, b='from_ns'),
        ],
        schema=entity_schema,
        from_dim=1,
    )
    testing.assert_equivalent(
        di_res,
        fns.slice([
            fns.new(a=1, b='from_di', schema=entity_schema),
            fns.new(a=2, b='from_ns', schema=entity_schema),
        ]),
    )

    # OrderedDict (non-exact dict) fails consistently standalone and mixed.
    with self.assertRaisesRegex(
        ValueError, r'object with unsupported type: collections\.OrderedDict'
    ):
      from_py(collections.OrderedDict({'a': 1}), schema=entity_schema)
    with self.assertRaisesRegex(
        ValueError, r'object with unsupported type: collections\.OrderedDict'
    ):
      from_py(
          [collections.OrderedDict({'a': 1}), types.SimpleNamespace(a=2)],
          schema=entity_schema,
          from_dim=1,
      )

    # A later element's __getattr__ clearing an earlier dict must not free or
    # corrupt the earlier dict's values before conversion.
    # Allocate a fresh non-interned string owned only by `d` so `d.clear()`
    # frees it unless `from_py` took an owned ref (`getrefcount` adds +1).
    d = {'a': 1, 'b': ''.join(['dynamic', '_val']), 'meta': {'x': 10}}
    self.assertEqual(sys.getrefcount(d['b']), 2)

    class MutatingObj:

      def __getattr__(self, name):
        d.clear()
        return {'a': 2, 'b': 'after', 'meta': None}[name]

    mutated_res = from_py(
        [d, MutatingObj()], schema=entity_schema, from_dim=1
    )
    testing.assert_equivalent(
        mutated_res,
        fns.slice([
            fns.new(
                a=1,
                b='dynamic_val',
                meta=fns.obj(
                    fns.dict(
                        {'x': 10},
                        key_schema=schema_constants.OBJECT,
                        value_schema=schema_constants.OBJECT,
                    )
                ),
                schema=entity_schema,
            ),
            fns.new(a=2, b='after', schema=entity_schema),
        ]),
    )

  @parameterized.parameters(
      (collections.defaultdict(int, {'a': 1}), 'collections.defaultdict'),
      (collections.Counter({'a': 1}), 'Counter'),
      (collections.OrderedDict({'a': 1}), 'collections.OrderedDict'),
  )
  def test_dict_subclass_rejected(self, py_obj, type_name):
    expected_err = re.escape(f'object with unsupported type: {type_name}')
    with self.assertRaisesRegex(ValueError, expected_err):
      from_py(py_obj)
    with self.assertRaisesRegex(ValueError, expected_err):
      from_py(py_obj, dict_as_obj=True)
    with self.assertRaisesRegex(ValueError, expected_err):
      from_py(py_obj, schema=None)
    with self.assertRaisesRegex(ValueError, expected_err):
      from_py(py_obj, schema=None, dict_as_obj=True)
    with self.assertRaisesRegex(ValueError, expected_err):
      from_py([py_obj, {'b': 2}], schema=schema_constants.OBJECT)
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'schema mismatch: expected a dict object when parsing dict as'
            f' object, got {type_name}'
        ),
    ):
      from_py([py_obj, {'b': 2}], schema=None, dict_as_obj=True, from_dim=1)
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            f'schema mismatch: expected a dict object for dict schema, got'
            f' {type_name}'
        ),
    ):
      from_py(
          py_obj,
          schema=kde.dict_schema(
              schema_constants.STRING, schema_constants.INT32
          ).eval(),
      )

  def test_dataclasses_with_schema(self):

    @dataclasses.dataclass
    class TestClass:
      a: float
      b: NestedKlass
      c: bytes
      d: list[int]

    list_schema1 = kde.list_schema(schema_constants.INT32).eval()
    list_schema2 = kde.list_schema(list_schema1).eval()

    schema = kde.schema.new_schema(
        a=schema_constants.FLOAT32,
        b=kde.schema.new_schema(x=schema_constants.STRING),
        c=schema_constants.BYTES,
        d=list_schema2,
    ).eval()
    entity = from_py(
        TestClass(42, NestedKlass('abc'), b'xyz', []), schema=schema
    )
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), ['a', 'b', 'c', 'd'])
    testing.assert_equal(entity.a.no_bag(), ds(42.0))
    b = entity.b
    testing.assert_equal(b.get_schema().no_bag(), schema.b.no_bag())
    testing.assert_equal(b.x.no_bag(), ds('abc'))
    testing.assert_equal(entity.c.no_bag(), ds(b'xyz'))
    testing.assert_equal(
        entity.d[:], ds([], list_schema1.with_bag(entity.get_bag()))
    )

  def test_dataclasses_with_incomplete_schema(self):
    schema = kde.schema.new_schema(
        a=schema_constants.FLOAT32,
    ).eval()
    entity = from_py(TestKlass(42, NestedKlass('abc'), b'xyz'), schema=schema)
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), ['a'])
    testing.assert_equal(entity.a.no_bag(), ds(42.0))

  def test_dataclasses_with_incomplete_schema_wrong_type(self):
    schema = kde.schema.new_schema(
        a=schema_constants.FLOAT32,
    ).eval()
    with self.assertRaisesRegex(
        ValueError,
        re.escape("""the schema is incompatible:
expected schema: FLOAT32
assigned schema: ENTITY(a=FLOAT32)"""),
    ):
      _ = from_py(3.14, schema=schema)

  def test_list_of_dataclasses(self):
    obj = from_py([NestedKlass('a'), NestedKlass('b')], schema=None)
    nested = obj[:]
    testing.assert_equal(nested.S[0].x.no_bag(), ds('a'))
    testing.assert_equal(nested.S[1].x.no_bag(), ds('b'))

  def test_dataclass_with_list(self):
    @dataclasses.dataclass
    class Test:
      l: list[int]

    obj = from_py(Test([1, 2, 3]), schema=None)

    expected_schema = kde.schema.new_schema(
        l=kde.list_schema(schema_constants.INT32).eval()
    ).eval()
    testing.assert_equivalent(obj.get_schema(), expected_schema)
    testing.assert_equal(obj.l[:].no_bag(), ds([1, 2, 3]))

  def test_dataclass_with_koda_obj(self):
    @dataclasses.dataclass
    class Test:
      koda: data_slice.DataSlice

    schema = kde.schema.new_schema(
        koda=kde.schema.new_schema(x=schema_constants.INT32)
    ).eval()
    entity = from_py(Test(fns.new(x=1, schema=schema.koda)), schema=schema)
    testing.assert_equal(entity.get_schema().no_bag(), schema.no_bag())
    self.assertCountEqual(attrs.dir(entity), ['koda'])
    koda = entity.koda
    testing.assert_equal(koda.get_schema().no_bag(), schema.koda.no_bag())
    testing.assert_equal(koda.x.no_bag(), ds(1))

  def test_dataclasses_prevent_memory_leak(self):
    gc.collect()
    base_count = sys.getrefcount(42)
    for _ in range(10):
      from_py(TestKlassInternals(42, 3.14))
    gc.collect()
    self.assertEqual(base_count, sys.getrefcount(42))

  def test_dataclasses_errors(self):
    with mock.patch.object(dataclasses, 'fields', return_value=[1, 2]):
      with self.assertRaisesRegex(
          AttributeError, "'int' object has no attribute 'name'"
      ):
        from_py(TestKlassInternals(42, 3.14))
    with mock.patch.object(dataclasses, 'fields') as fields_mock:
      fields_mock.side_effect = ValueError('fields')
      with self.assertRaisesRegex(ValueError, 'fields'):
        from_py(TestKlassInternals(42, 3.14))
    with mock.patch.object(dataclasses, 'fields', return_value=(1, 2)):
      with self.assertRaisesRegex(AttributeError, "has no attribute 'name'"):
        from_py(TestKlassInternals(42, 3.14))

  def test_dataclasses_field_attribute_error(self):
    class TestField:

      def __init__(self, val):
        self._val = val

      @property
      def name(self):
        return 'non_existent'

    with mock.patch.object(
        dataclasses, 'fields', return_value=(TestField(42), TestField(3.14))
    ):
      with self.assertRaisesRegex(
          AttributeError, "has no attribute 'non_existent'"
      ):
        from_py(TestKlassInternals(42, 3.14))

  def test_dataclasses_field_invalid_name_error(self):
    class TestField:

      def __init__(self, val):
        self._val = val

      @property
      def name(self):
        return b'non_existent'

    with mock.patch.object(
        dataclasses, 'fields', return_value=(TestField(42), TestField(3.14))
    ):
      with self.assertRaisesRegex(
          TypeError, "attribute name must be string, not 'bytes'"
      ):
        from_py(TestKlassInternals(42, 3.14))

  @parameterized.named_parameters(
      ('auto_schema', None),
      ('object_schema', schema_constants.OBJECT),
      (
          'with_schema',
          _get_schema_like_proto(),
      ),
      (
          'with_schema_from_proto',
          proto_conversions.schema_from_proto(test_pb2.MessageA),
      ),
  )
  def test_single_empty_proto_message(self, schema):
    x = from_py(test_pb2.MessageA(), schema=schema)
    self.assertEqual(x.get_ndim(), 0)
    self.assertFalse(x.get_bag().is_mutable())

  @parameterized.named_parameters(
      ('object_schema', schema_constants.OBJECT),
      (
          'with_schema',
          _get_schema_like_proto(),
      ),
      (
          'with_schema_from_proto',
          proto_conversions.schema_from_proto(test_pb2.MessageA),
      ),
  )
  def test_single_proto(self, schema):
    x = from_py(_create_test_proto(), schema=schema)
    self.assertFalse(x.get_bag().is_mutable())
    self.assertEqual(x.get_ndim(), 0)

    self.assertEqual(x.some_text, 'thing 1')
    self.assertEqual(x.some_float, 1.0)
    testing.assert_equal(
        x.message_b_list[:].text.no_bag(),
        ds(['a', 'b', 'c'], _expected_proto_text_schema(schema)),
    )
    testing.assert_equivalent(x.get_schema(), schema)

  def test_single_proto_auto_schema(self):
    x = from_py(_create_test_proto(), schema=None)
    self.assertFalse(x.get_bag().is_mutable())
    self.assertEqual(x.get_ndim(), 0)

    self.assertEqual(x.some_text, 'thing 1')
    self.assertEqual(x.some_float, 1.0)
    testing.assert_equal(x.message_b_list[:].text.no_bag(), ds(['a', 'b', 'c']))

  @parameterized.named_parameters(
      ('auto_schema', None),
      ('object_schema', schema_constants.OBJECT),
      (
          'with_schema_from_proto',
          proto_conversions.schema_from_proto(test_pb2.MessageA),
      ),
  )
  def test_single_proto_extensions_ignored(self, schema):
    m = _create_test_proto()
    m.message_set_extensions.Extensions[
        test_pb2.MessageAExtension.message_set_extension
    ].extra = 1
    m.Extensions[test_pb2.MessageAExtension.message_a_extension].extra = 2
    x = from_py(m, schema=schema)
    self.assertFalse(x.get_bag().is_mutable())
    self.assertEqual(x.get_ndim(), 0)

    self.assertEqual(x.some_text, 'thing 1')
    self.assertEqual(x.some_float, 1.0)
    testing.assert_equal(
        x.message_b_list[:].text.no_bag(),
        ds(['a', 'b', 'c'], _expected_proto_text_schema(schema)),
    )
    self.assertCountEqual(
        attrs.dir(x),
        [
            'some_text',
            'some_float',
            'message_b_list',
            'message_set_extensions',
        ],
    )

  @parameterized.named_parameters(
      ('auto_schema', None),
      ('object_schema', schema_constants.OBJECT),
      (
          'with_schema',
          kde.list_schema(_get_schema_like_proto()).eval(),
      ),
      (
          'with_schema_from_proto',
          kde.list_schema(
              proto_conversions.schema_from_proto(test_pb2.MessageA)
          ).eval(),
      ),
  )
  def test_list_of_protos(self, schema):
    x = from_py([_create_test_proto(), _create_test_proto()], schema=schema)
    x = x[:]
    self.assertEqual(x.S[0].some_text, 'thing 1')
    self.assertEqual(x.S[1].some_text, 'thing 1')
    self.assertEqual(x.S[0].some_float, 1.0)
    self.assertEqual(x.S[1].some_float, 1.0)
    testing.assert_equal(
        x.S[:].message_b_list[:].text.no_bag(),
        ds(
            [['a', 'b', 'c'], ['a', 'b', 'c']],
            _expected_proto_text_schema(schema),
        ),
    )

  def test_list_of_different_protos_with_object_schema(self):
    proto1 = test_pb2.MessageA(
        some_text='thing 1',
        some_float=1.0,
        message_b_list=[
            test_pb2.MessageB(text='a'),
            test_pb2.MessageB(text='b'),
            test_pb2.MessageB(text='c'),
        ],
    )
    proto2 = test_pb2.MessageB(text='a')

    x = from_py([proto1, proto2], schema=schema_constants.OBJECT)
    x = x[:]
    self.assertEqual(x.S[0].some_text, 'thing 1')
    self.assertEqual(x.S[1].text, 'a')
    self.assertEqual(x.S[0].some_float, 1.0)
    testing.assert_equal(
        x.S[0].message_b_list[:].text.no_bag(),
        ds(['a', 'b', 'c'], schema_constants.OBJECT),
    )

  def test_list_of_different_protos_with_superset_schema(self):
    schema = kde.list_schema(
        proto_conversions.schema_from_proto(test_pb2.MessageA2)
    ).eval()

    proto1 = test_pb2.MessageA(
        some_text='thing 1',
        some_float=1.0,
        message_b_list=[
            test_pb2.MessageB(text='a'),
            test_pb2.MessageB(text='b'),
            test_pb2.MessageB(text='c'),
        ],
    )
    proto2 = test_pb2.MessageA2(
        some_text='thing 12',
        some_float=2.0,
    )
    with self.assertRaisesRegex(
        ValueError, 'expected all messages to have the same type'
    ):
      _ = from_py([proto1, proto2], schema=schema)

  def test_sparse_list_of_protos_with_schema(self):
    schema = kde.list_schema(_get_schema_like_proto()).eval()
    x = from_py([_create_test_proto(), None], schema=schema)
    testing.assert_equivalent(x[:].some_text, ds(['thing 1', None]))
    x = from_py([None, _create_test_proto()], schema=schema)
    testing.assert_equivalent(x[:].some_text, ds([None, 'thing 1']))

  def test_sparse_list_of_protos_with_object_schema(self):
    x = from_py([_create_test_proto(), None], schema=schema_constants.OBJECT)
    y = from_py([None, _create_test_proto()], schema=schema_constants.OBJECT)
    testing.assert_equivalent(x[:].S[0], y[:].S[1])

  def test_list_of_proto_mixed_with_dataclasses(self):
    x = from_py([_create_test_proto(), _create_obj_like_proto()])
    x = x[:]
    self.assertEqual(x.S[0].some_text, 'thing 1')
    self.assertEqual(x.S[1].some_text, 'thing 2')
    self.assertEqual(x.S[0].some_float, 1.0)
    self.assertEqual(x.S[1].some_float, 2.0)
    testing.assert_equal(
        x.S[:].message_b_list[:].text.no_bag(),
        ds([['a', 'b', 'c'], ['a', 'b', 'c']], schema_constants.OBJECT),
    )

  @parameterized.named_parameters(
      ('auto_schema', None),
      ('object_schema', schema_constants.OBJECT),
      (
          'with_schema',
          kde.dict_schema(
              schema_constants.STRING,
              _get_schema_like_proto(),
          ).eval(),
      ),
      (
          'with_schema_from_proto',
          kde.dict_schema(
              schema_constants.STRING,
              proto_conversions.schema_from_proto(test_pb2.MessageA),
          ).eval(),
      ),
  )
  def test_dict_of_protos(self, schema):
    x = from_py(
        {'a': _create_test_proto(), 'b': _create_test_proto()}, schema=schema
    )
    self.assertEqual(x['a'].some_text, 'thing 1')
    self.assertEqual(x['b'].some_text, 'thing 1')
    self.assertEqual(x['a'].some_float, 1.0)
    self.assertEqual(x['b'].some_float, 1.0)
    testing.assert_equal(
        x['a'].message_b_list[:].text.no_bag(),
        ds(['a', 'b', 'c'], _expected_proto_text_schema(schema)),
    )

  def test_dict_of_protos_mixed_with_dataclasses(self):
    x = from_py({'a': _create_test_proto(), 'b': _create_obj_like_proto()})
    self.assertEqual(x['a'].some_text, 'thing 1')
    self.assertEqual(x['b'].some_text, 'thing 2')
    self.assertEqual(x['a'].some_float, 1.0)
    self.assertEqual(x['b'].some_float, 2.0)
    testing.assert_equal(
        x['a'].message_b_list[:].text.no_bag(),
        ds(['a', 'b', 'c'], schema_constants.OBJECT),
    )

  @parameterized.named_parameters(
      ('auto_schema', None),
      ('object_schema', schema_constants.OBJECT),
      (
          'with_schema',
          kde.schema.new_schema(
              a=_get_schema_like_proto(),
              b=_get_schema_like_proto(),
          ).eval(),
      ),
      (
          'with_schema_from_proto',
          kde.schema.new_schema(
              a=proto_conversions.schema_from_proto(test_pb2.MessageA),
              b=proto_conversions.schema_from_proto(test_pb2.MessageA),
          ).eval(),
      ),
  )
  def test_obj_with_protos(self, schema):
    @dataclasses.dataclass
    class Test:
      a: test_pb2.MessageA
      b: test_pb2.MessageA

    obj = Test(_create_test_proto(), _create_test_proto())

    x = from_py(obj, schema=schema)
    self.assertEqual(x.a.some_text, 'thing 1')
    self.assertEqual(x.b.some_text, 'thing 1')
    self.assertEqual(x.a.some_float, 1.0)
    self.assertEqual(x.b.some_float, 1.0)
    testing.assert_equal(
        x.a.message_b_list[:].text.no_bag(),
        ds(['a', 'b', 'c'], _expected_proto_text_schema(schema)),
    )

  def test_protos_cannot_be_mixed_with_other_types_with_schema(self):
    schema = kde.list_schema(_get_schema_like_proto()).eval()
    with self.assertRaisesRegex(
        ValueError,
        r'message cast from python to C.. failed, got type LikeProtoClass',
    ):
      _ = from_py(
          [_create_test_proto(), _create_obj_like_proto()], schema=schema
      )

    # Repeated proto fields are not lists.
    with self.assertRaisesRegex(
        ValueError, 'schema mismatch: expected list/tuple'
    ):
      _ = from_py(
          [_create_obj_like_proto(), _create_test_proto()], schema=schema
      )

  def test_proto_deep_object_schema(self):
    msg = test_pb2.MessageC(
        int32_field=10,
        message_field=test_pb2.MessageC(int32_field=20),
        repeated_int32_field=[1, 2],
        repeated_message_field=[test_pb2.MessageC(int32_field=30)],
        map_int32_int32_field={1: 2},
        map_int32_message_field={3: test_pb2.MessageC(int32_field=40)},
    )
    expected = fns.obj(
        int32_field=ds(10, schema_constants.OBJECT),
        message_field=fns.obj(int32_field=ds(20, schema_constants.OBJECT)),
        repeated_int32_field=fns.obj(
            fns.list([1, 2], item_schema=schema_constants.OBJECT)
        ),
        repeated_message_field=fns.obj(
            fns.list(
                [fns.obj(int32_field=ds(30, schema_constants.OBJECT))],
                item_schema=schema_constants.OBJECT,
            )
        ),
        map_int32_int32_field=fns.obj(
            fns.dict(
                {1: 2},
                key_schema=schema_constants.OBJECT,
                value_schema=schema_constants.OBJECT,
            )
        ),
        map_int32_message_field=fns.obj(
            fns.dict(
                {3: fns.obj(int32_field=ds(40, schema_constants.OBJECT))},
                key_schema=schema_constants.OBJECT,
                value_schema=schema_constants.OBJECT,
            )
        ),
    )
    testing.assert_equivalent(
        from_py(msg, schema=schema_constants.OBJECT), expected
    )
    testing.assert_equivalent(
        from_py([msg, copy.deepcopy(msg)], schema=schema_constants.OBJECT),
        fns.obj(
            fns.list([expected, expected], item_schema=schema_constants.OBJECT)
        ),
    )

    # Nested proto inside an OBJECT field of a typed entity schema.
    holder_schema = kde.schema.new_schema(meta=schema_constants.OBJECT).eval()
    holder = from_py({'meta': msg}, schema=holder_schema)
    testing.assert_equivalent(holder, holder_schema.new(meta=expected))

  def test_item_id(self):
    with self.subTest('list'):
      l1 = from_py([1, 2, 3], itemid=kde.uuid_for_list('1').eval())
      l2 = from_py([1, 2, 3], itemid=kde.uuid_for_list('1').eval())
      testing.assert_equivalent(l1, l2)
      testing.assert_equal(
          l1.no_bag().get_itemid(), kde.uuid_for_list('1').eval()
      )

      l3 = from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_list('1').eval(),
      )
      l4 = from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_list('1').eval(),
      )
      testing.assert_equivalent(l3, l4)
      testing.assert_equal(
          l3.no_bag().get_itemid(), kde.uuid_for_list('1').eval()
      )
      self.assertNotEqual(l3[:].S[0].fingerprint, l3[:].S[1].fingerprint)

      l5 = from_py(
          [{'a': 1, 'b': 2}, {'c': 3, 'd': 4}],
          itemid=kde.uuid_for_list(a=ds('1')).eval(),
      )
      l6 = from_py(
          [{'a': 1, 'b': 2}, {'c': 3, 'd': 4}],
          itemid=kde.uuid_for_list(a=ds('1')).eval(),
      )
      testing.assert_equivalent(l5, l6)
      testing.assert_equal(
          l5.no_bag().get_itemid(), kde.uuid_for_list(a=ds('1')).eval()
      )
      self.assertNotEqual(l5[:].S[0].fingerprint, l5[:].S[1].fingerprint)

    with self.subTest('list_auto_schema'):
      l = [1, 2, 3]
      for _ in range(2):
        l = [copy.deepcopy(l), copy.deepcopy(l), copy.deepcopy(l)]
      from_py(l, itemid=kde.uuid_for_list('itemid').eval(), schema=None)

    with self.subTest('dict'):
      d1 = from_py({'a': 1, 'b': 2}, itemid=kde.uuid_for_dict('1').eval())
      d2 = from_py({'a': 1, 'b': 2}, itemid=kde.uuid_for_dict('1').eval())
      testing.assert_equivalent(d1, d2)
      testing.assert_equal(
          d1.no_bag().get_itemid(), kde.uuid_for_dict('1').eval()
      )

      d3 = from_py(
          [{'a': 1, 'b': 2}, [1, 2, 3]],
          itemid=kde.uuid_for_list('1').eval(),
      )
      d4 = from_py(
          [{'a': 1, 'b': 2}, [1, 2, 3]],
          itemid=kde.uuid_for_list('1').eval(),
      )
      testing.assert_equivalent(d3, d4)
      testing.assert_equal(
          d3[1][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
      )
      testing.assert_equal(
          d3.no_bag().get_itemid(), kde.uuid_for_list('1').eval()
      )

      d5 = from_py(
          {'a': [1, 2, 3], 'b': {'x': 'abc'}},
          itemid=kde.uuid_for_dict('1').eval(),
      )
      d6 = from_py(
          {'a': [1, 2, 3], 'b': {'x': 'abc'}},
          itemid=kde.uuid_for_dict('1').eval(),
      )
      testing.assert_equivalent(d5, d6)
      testing.assert_equal(
          d5['a'][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
      )
      testing.assert_equal(
          d5['b']['x'].no_bag(), ds('abc', schema_constants.OBJECT)
      )
      testing.assert_equal(
          d5.no_bag().get_itemid(), kde.uuid_for_dict('1').eval()
      )

    with self.subTest('dict_auto_schema'):
      d = {'a': 1, 'b': 2}
      for _ in range(2):
        d = {'a': copy.deepcopy(d), 'b': copy.deepcopy(d)}
      from_py(d, itemid=kde.uuid_for_dict('itemid').eval(), schema=None)

    with self.subTest('obj'):
      o1 = from_py(
          TestKlass(a=42, b=NestedKlass('abc'), c=b'xyz', x='123'),
          itemid=kde.uuid('1').eval(),
      )
      o2 = from_py(
          TestKlass(a=42, b=NestedKlass('abc'), c=b'xyz', x='123'),
          itemid=kde.uuid('1').eval(),
      )
      testing.assert_equivalent(o1, o2)
      self.assertNotEqual(o1.x.fingerprint, o1.b.x.fingerprint)
      testing.assert_equal(o1.no_bag().get_itemid(), kde.uuid('1').eval())

    with self.subTest('dict_as_obj'):
      o1 = from_py(
          {'a': 1, 'b': 2}, dict_as_obj=True, itemid=kde.uuid('1').eval()
      )
      o2 = from_py(
          {'a': 1, 'b': 2}, dict_as_obj=True, itemid=kde.uuid('1').eval()
      )
      testing.assert_equivalent(o1, o2)
      self.assertNotEqual(o1.a.fingerprint, o1.b.fingerprint)
      testing.assert_equal(o1.no_bag().get_itemid(), kde.uuid('1').eval())

      o3 = from_py(
          [{'a': 1, 'b': 2}, [1, 2, 3]],
          dict_as_obj=True,
          itemid=kde.uuid_for_list('1').eval(),
      )
      o4 = from_py(
          [{'a': 1, 'b': 2}, [1, 2, 3]],
          dict_as_obj=True,
          itemid=kde.uuid_for_list('1').eval(),
      )
      testing.assert_equivalent(o3, o4)
      self.assertNotEqual(o3[:].S[0].fingerprint, o3[:].S[1].fingerprint)

      testing.assert_equal(
          o3[1][:].no_bag(), ds([1, 2, 3], schema_constants.OBJECT)
      )
      testing.assert_equal(
          o3.no_bag().get_itemid(), kde.uuid_for_list('1').eval()
      )

    with self.subTest('nested obj'):
      o1 = from_py(
          {'a': 1, 'b': {'a': 'abc'}},
          dict_as_obj=True,
          itemid=kde.uuid('1').eval(),
      )
      o2 = from_py(
          {'a': 1, 'b': {'a': 'abc'}},
          dict_as_obj=True,
          itemid=kde.uuid('1').eval(),
      )
      testing.assert_equivalent(o1, o2)
      self.assertNotEqual(o1.a.fingerprint, o1.b.a.fingerprint)
      testing.assert_equal(o1.no_bag().get_itemid(), kde.uuid('1').eval())
      self.assertFalse(o1.b.is_dict())

    with self.subTest('attr_name child itemid'):
      parent_itemid = kde.uuid('1').eval()
      child_itemid = _get_child_entity_item_id(
          parent_itemid, a=ds(0, schema_constants.INT64)
      )
      obj = from_py(
          {'a': {'b': '1'}},
          schema=kde.uu_schema(
              a=kde.uu_schema(b=schema_constants.STRING)
          ).eval(),
          itemid=parent_itemid,
      )
      testing.assert_equal(obj.no_bag().get_itemid(), parent_itemid)
      testing.assert_equal(obj.a.no_bag().get_itemid(), child_itemid)

    with self.subTest('dict_value_index child itemid'):
      parent_itemid = kde.uuid('1').eval()
      child_itemid = _get_child_entity_item_id(
          parent_itemid, a=ds(0, schema_constants.INT64)
      )

      child_dict_itemid = _get_child_dict_item_id(
          child_itemid,
          b=ds(0, schema_constants.INT64),
      )

      child_list_itemid = _get_child_list_item_id(
          child_dict_itemid,
          dict_value_index=ds([0, 1], schema_constants.INT64),
      )
      obj = from_py(
          {'a': {'b': {'1': [1, 2, 3], '2': [4, 5]}}},
          schema=kde.uu_schema(
              a=kde.uu_schema(
                  b=kde.dict_schema(
                      schema_constants.STRING,
                      kde.list_schema(schema_constants.INT32),
                  )
              )
          ).eval(),
          itemid=parent_itemid,
      )
      testing.assert_equal(obj.no_bag().get_itemid(), parent_itemid)
      testing.assert_equal(obj.a.no_bag().get_itemid(), child_itemid)
      testing.assert_equal(
          obj.a.b[ds(['1', '2'])].no_bag().get_itemid(), child_list_itemid
      )

    with self.subTest('dict_key_index child itemid'):
      parent_itemid = kde.uuid_for_dict('1').eval()

      child_keys_itemid = kde.uuid(
          '__from_py_child__',
          parent=parent_itemid,
          dict_key_index=ds([0, 1], schema_constants.INT64),
      ).eval()
      key1 = NestedKlass('1')
      key2 = NestedKlass('2')
      obj = from_py(
          {key1: [1, 2, 3], key2: [4, 5]},
          itemid=parent_itemid,
      )
      testing.assert_equal(obj.no_bag().get_itemid(), parent_itemid)
      testing.assert_dicts_keys_equal(
          obj,
          kd.schema.unsafe_with_schema(
              child_keys_itemid, schema_constants.OBJECT
          ),
      )

    with self.subTest('list_item_index child itemid'):
      parent_itemid = kde.uuid_for_list('1').eval()
      child_list_itemid = _get_child_list_item_id(
          parent_itemid,
          list_item_index=ds([0, 1], schema_constants.INT64),
      )

      obj = from_py(
          [[1, 2, 3], [4, 5, 6]],
          itemid=parent_itemid,
          from_dim=0,
      )
      testing.assert_equal(obj.no_bag().get_itemid(), parent_itemid)
      testing.assert_equal(obj[:].no_bag().get_itemid(), child_list_itemid)

    with self.subTest('list_with_from_dim'):
      l1 = from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_list(a=ds(['1', '2'])).eval(),
          from_dim=1,
      )
      l2 = from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_list(a=ds(['1', '2'])).eval(),
          from_dim=1,
      )
      testing.assert_equivalent(l1, l2)
      testing.assert_equal(
          l1.no_bag().get_itemid(), kde.uuid_for_list(a=ds(['1', '2'])).eval()
      )

    with self.subTest('dict_with_from_dim'):
      d1 = from_py(
          [{'a': 1, 'b': 2}, {'c': 3, 'd': 4}],
          itemid=kde.uuid_for_dict(a=ds(['1', '2'])).eval(),
          from_dim=1,
      )
      d2 = from_py(
          [{'a': 1, 'b': 2}, {'c': 3, 'd': 4}],
          itemid=kde.uuid_for_dict(a=ds(['1', '2'])).eval(),
          from_dim=1,
      )
      testing.assert_equivalent(d1, d2)
      testing.assert_equal(
          d1.no_bag().get_itemid(), kde.uuid_for_dict(a=ds(['1', '2'])).eval()
      )

    with self.subTest('itemid caching'):
      d = {'a': 42}
      l1 = from_py([d, d], itemid=kde.uuid_for_list('1').eval())
      self.assertNotEqual(l1[:].S[0].fingerprint, l1[:].S[1].fingerprint)

      d1 = from_py({'a': d, 'b': d}, itemid=kde.uuid_for_dict('1').eval())
      self.assertNotEqual(d1['a'].fingerprint, d1['b'].fingerprint)

    with self.subTest('proto'):
      parent_itemid = kde.uuid_for_list('1').eval()
      child_entity_itemid = _get_child_entity_item_id(
          parent_itemid,
          list_item_index=ds(0, schema_constants.INT64),
      )

      p = _create_test_proto()
      x = from_py([p], itemid=parent_itemid)
      self.assertEqual(x.get_itemid(), parent_itemid)
      testing.assert_equal(x[:].S[0].no_bag().get_itemid(), child_entity_itemid)
      y = proto_conversions.from_proto(p, itemid=child_entity_itemid)
      self.assertEqual(x[:].S[0].get_itemid(), y.get_itemid())

  def test_item_id_errors(self):
    with self.assertRaisesRegex(
        ValueError, 'ITEMID schema requires DataSlice to hold object ids'
    ):
      from_py([1, 2], itemid=ds(42))
    with self.assertRaisesRegex(
        ValueError,
        r'the shape of `itemid` JaggedShape\(1\) is different from the shape of'
        r' the resulting DataSlice: JaggedShape\(2\)',
    ):
      from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_list(a=ds(['1'])).eval(),
          from_dim=1,
      )

    with self.assertRaisesRegex(
        ValueError,
        r'the shape of `itemid` JaggedShape\(\) is different from the shape of'
        r' the resulting DataSlice: JaggedShape\(2\)',
    ):
      from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_list(a=ds('1')).eval(),
          from_dim=1,
      )
    with self.assertRaisesRegex(
        ValueError,
        r'the shape of `itemid` JaggedShape\(3\) is different from the shape of'
        r' the resulting DataSlice: JaggedShape\(2, \[2, 1\]\)',
    ):
      from_py(
          [[[1, 2], [3]], [[4]]],
          itemid=kde.uuid_for_list(a=ds(['1', '2', '3'])).eval(),
          from_dim=2,
      )
    for bad_itemid in [
        ds([], schema_constants.ITEMID),
        kde.uuid_for_list(a=ds(['1'])).eval(),
        kde.uuid_for_list(a=ds(['1', '2'])).eval(),
    ]:
      with self.assertRaisesRegex(
          ValueError,
          r'the shape of `itemid` JaggedShape\(.*\) is different from the shape'
          r' of the resulting DataSlice: JaggedShape\(\)',
      ):
        from_py([1, 2], itemid=bad_itemid)
      with self.assertRaisesRegex(
          ValueError,
          r'the shape of `itemid` JaggedShape\(.*\) is different from the shape'
          r' of the resulting DataSlice: JaggedShape\(\)',
      ):
        from_py([1, 2], schema=schema_constants.OBJECT, itemid=bad_itemid)
    with self.assertRaisesRegex(
        ValueError, 'itemid argument to list creation, requires List ItemIds'
    ):
      from_py(
          [[1, 2], [3]],
          itemid=kde.uuid_for_dict(a=ds('1')).eval(),
      )

    with self.assertRaisesRegex(
        ValueError, 'itemid argument to dict creation, requires Dict ItemIds'
    ):
      from_py(
          {'a': 1, 'b': 2},
          itemid=kde.uuid(a=ds('1')).eval(),
      )

  def test_deep_dict_with_repetitions(self):
    py_d = {'abc': 42, 'def': 64}
    schema = kde.dict_schema(
        schema_constants.STRING, schema_constants.INT32
    ).eval()
    for _ in range(2):
      py_d = {12: py_d, 42: py_d}
      schema = kde.dict_schema(schema_constants.INT32, schema).eval()

    with self.subTest('no schema'):
      d = from_py(py_d)
      testing.assert_dicts_keys_equal(d, ds([12, 42], schema_constants.OBJECT))
      d1 = d[12]
      d2 = d[42]
      testing.assert_dicts_keys_equal(d1, ds([12, 42], schema_constants.OBJECT))
      testing.assert_dicts_keys_equal(d2, ds([12, 42], schema_constants.OBJECT))
      d11 = d1[12]
      d12 = d1[12]
      d21 = d2[42]
      d22 = d2[42]
      testing.assert_dicts_keys_equal(
          d11, ds(['abc', 'def'], schema_constants.OBJECT)
      )
      testing.assert_dicts_keys_equal(
          d12, ds(['abc', 'def'], schema_constants.OBJECT)
      )
      testing.assert_dicts_keys_equal(
          d21, ds(['abc', 'def'], schema_constants.OBJECT)
      )
      testing.assert_dicts_keys_equal(
          d22, ds(['abc', 'def'], schema_constants.OBJECT)
      )

    with self.subTest('with schema'):
      d = from_py(py_d, schema=schema)
      testing.assert_dicts_keys_equal(d, ds([12, 42]))
      d1 = d[12]
      d2 = d[42]
      testing.assert_dicts_keys_equal(d1, ds([12, 42]))
      testing.assert_dicts_keys_equal(d2, ds([12, 42]))
      d11 = d1[12]
      d12 = d1[12]
      d21 = d2[42]
      d22 = d2[42]
      testing.assert_dicts_keys_equal(d11, ds(['abc', 'def']))
      testing.assert_dicts_keys_equal(d12, ds(['abc', 'def']))
      testing.assert_dicts_keys_equal(d21, ds(['abc', 'def']))
      testing.assert_dicts_keys_equal(d22, ds(['abc', 'def']))

  @parameterized.named_parameters([
      (
          'dict',
          {
              'input_obj': _get_recursive_dict(),
              'schema': _get_deep_dict_schema(),
              'itemid': kde.uuid_for_dict('dict').eval(),
          },
      ),
      (
          'list',
          {
              'input_obj': _get_recursive_list(),
              'schema': _get_deep_list_schema(),
              'itemid': kde.uuid_for_list('list').eval(),
          },
      ),
      (
          'object',
          {
              'input_obj': _get_recursive_dict(),
              'schema': _get_deep_obj_schema(),
              'itemid': kde.uuid('obj').eval(),
          },
      ),
  ])
  def test_deep_error(self, params):
    input_obj = params['input_obj']
    schema = params['schema']
    itemid = params['itemid']
    with self.assertRaisesRegex(ValueError, 'recursive .* cannot be converted'):
      from_py(input_obj)
    with self.assertRaisesRegex(ValueError, 'recursive .* cannot be converted'):
      from_py(input_obj, schema=schema)
    with self.assertRaisesRegex(ValueError, 'recursive .* cannot be converted'):
      from_py(input_obj, itemid=itemid)

  def test_deep_list_with_repetitions(self):
    py_l = [1, 2, 3]
    schema = kde.list_schema(schema_constants.INT32).eval()
    for _ in range(2):
      py_l = [py_l, py_l]
      schema = kde.list_schema(schema).eval()

    testing.assert_equal(
        from_py(py_l)[:][:][:].no_bag(),
        ds(
            [[[1, 2, 3], [1, 2, 3]], [[1, 2, 3], [1, 2, 3]]],
            schema_constants.OBJECT,
        ),
    )

    testing.assert_equal(
        from_py(py_l, schema=schema)[:][:][:].no_bag(),
        ds([[[1, 2, 3], [1, 2, 3]], [[1, 2, 3], [1, 2, 3]]]),
    )

  def test_deep_object_repetitions(self):
    py_d = {'abc': 42}
    schema = kde.uu_schema(abc=schema_constants.INT32).eval()
    for _ in range(2):
      py_d = {'x': py_d, 'y': py_d}
      schema = kde.uu_schema(x=schema, y=schema).eval()

    obj = from_py(py_d, dict_as_obj=True)
    testing.assert_equal(obj.x.x.abc.no_bag(), ds(42, schema_constants.OBJECT))
    testing.assert_equal(obj.x.y.abc.no_bag(), ds(42, schema_constants.OBJECT))
    testing.assert_equal(obj.y.x.abc.no_bag(), ds(42, schema_constants.OBJECT))
    testing.assert_equal(obj.y.y.abc.no_bag(), ds(42, schema_constants.OBJECT))

    entity = from_py(py_d, dict_as_obj=True, schema=None)
    testing.assert_equal(entity.x.x.abc.no_bag(), ds(42))
    testing.assert_equal(entity.x.y.abc.no_bag(), ds(42))
    testing.assert_equal(entity.y.x.abc.no_bag(), ds(42))
    testing.assert_equal(entity.y.y.abc.no_bag(), ds(42))

    entity = from_py(py_d, dict_as_obj=True, schema=schema)
    testing.assert_equal(entity.x.x.abc.no_bag(), ds(42))
    testing.assert_equal(entity.x.y.abc.no_bag(), ds(42))
    testing.assert_equal(entity.y.x.abc.no_bag(), ds(42))
    testing.assert_equal(entity.y.y.abc.no_bag(), ds(42))

  def test_mixing_dataclasses_fails_gracefully(self):
    @dataclasses.dataclass
    class Output:
      analysis: str

    with self.assertRaisesRegex(
        ValueError, 'object with unsupported type: str'
    ):
      _ = from_py([Output('foo'), 'str_output'], schema=None)

  @parameterized.parameters(None, schema_constants.OBJECT)
  def test_non_dataclasses_fails_gracefully(self, schema):
    class Output:
      pass

    with self.assertRaisesRegex(
        ValueError, 'object with unsupported type: Output'
    ):
      _ = from_py([Output(), Output()], schema=schema)

  def test_recursive_error_with_schema(self):
    py_l = [1, 2, 3]
    schema = kde.list_schema(schema_constants.INT32).eval()
    bottom_l = py_l
    for _ in range(3):
      py_l = [py_l, py_l]
      schema = kde.list_schema(schema).eval()
    level_1_l = py_l
    py_l = [level_1_l]
    bottom_l.append(level_1_l)  # pyrefly: ignore[bad-argument-type]

    with self.assertRaisesRegex(
        ValueError,
        'could not parse list of primitives / data items on the same level: '
        'object with unsupported type: list',
    ):
      from_py(py_l, schema=schema)

  # TODO: find a way to handle exponential recursion with
  # recursive schema in V2.
  @parameterized.named_parameters([
      (
          'dict',
          {
              'input_obj': _get_recursive_dict(exponential=False),
              'schema': _get_recursive_dict_schema(),
          },
      ),
      (
          'list',
          {
              'input_obj': _get_recursive_list(exponential=False),
              'schema': _get_recursive_list_schema(),
          },
      ),
      (
          'object',
          {
              'input_obj': _get_recursive_obj(),
              'schema': _get_recursive_obj_schema(),
          },
      ),
  ])
  def test_recursive_error_with_recursive_schema(self, params):
    input_obj = params['input_obj']
    schema = params['schema']

    with self.assertRaisesRegex(ValueError, 'recursive .* cannot be converted'):
      from_py(input_obj, schema=schema)

  def test_none_with_recursive_entity_schema(self):
    @dataclasses.dataclass
    class BinaryTree:
      value: int | None = None
      left: Any = None
      right: Any = None

    tree_schema = kde.named_schema('BinaryTree').eval()
    tree_schema = tree_schema.with_attrs(
        value=schema_constants.INT32, left=tree_schema, right=tree_schema
    )
    none_tree = ds(None, schema=tree_schema)
    none_trees = ds([None, None], schema=tree_schema)
    expected_node = fns.new(value=1, left=None, right=None, schema=tree_schema)

    none_res = from_py(None, schema=tree_schema)
    testing.assert_equivalent(none_res, none_tree)
    testing.assert_equivalent(none_res.get_schema(), tree_schema)
    testing.assert_equivalent(
        from_py([None, None], from_dim=1, schema=tree_schema),
        none_trees,
    )
    for name, py_obj in (
        ('dict', {'value': 1, 'left': None, 'right': None}),
        ('dataclass', BinaryTree(value=1)),
    ):
      with self.subTest(name):
        testing.assert_equivalent(
            from_py(py_obj, schema=tree_schema),
            expected_node,
        )

    testing.assert_equivalent(
        from_py([None, BinaryTree(value=1)], from_dim=1, schema=tree_schema),
        ds([None, expected_node]),
    )
    testing.assert_equivalent(
        from_py(
            [None, None],
            from_dim=1,
            schema=tree_schema,
            itemid=kde.uuid(x=ds([1, 2])).eval(),
        ),
        none_trees,
    )
    with self.assertRaisesRegex(ValueError, '`itemid` expected ITEMID schema'):
      from_py([None, None], from_dim=1, schema=tree_schema, itemid=ds([1, 2]))

  def test_no_recursion_detected(self):
    with self.subTest('list'):
      py_l = [1, 2, 3]
      py_l2 = [py_l, [py_l, [py_l, py_l]]]
      _ = from_py(py_l2)
    with self.subTest('dict'):
      py_d = {'a': 1, 'b': 2}
      py_d2 = {'a': py_d, 'b': py_d}
      _ = from_py(py_d2)
    with self.subTest('object'):
      py_d = {'a': 1, 'b': 2}
      py_d2 = {'a': {'b': py_d}, 'b': {'a': py_d}}
      _ = from_py(py_d2, dict_as_obj=True)

    with self.subTest('different levels'):
      x = [1]
      _ = from_py(
          [x, [x], x],
          schema=kde.list_schema(
              kde.list_schema(schema_constants.OBJECT)
          ).eval(),
      )
      _ = from_py(
          [(), [()]],
          schema=kde.list_schema(
              kde.list_schema(schema_constants.OBJECT)
          ).eval(),
      )

  @parameterized.named_parameters(
      (
          'list_subclass',
          lambda: type('MyList', (list,), {})([1, 'a']),
          'list subclass `MyList` is not supported; convert it to `list` first',
      ),
      (
          'named_tuple',
          lambda: NamedTuple('Point', [('x', int), ('y', str)])(1, 'a'),
          (
              'tuple subclass `Point` is not supported; convert it to `tuple`'
              ' (or a `dict` / dataclass for named fields) first'
          ),
      ),
      (
          'collections_namedtuple',
          lambda: collections.namedtuple('LegacyPoint', ['x', 'y'])(1, 'a'),
          (
              'tuple subclass `LegacyPoint` is not supported; convert it to'
              ' `tuple` (or a `dict` / dataclass for named fields) first'
          ),
      ),
      (
          'tuple_subclass',
          lambda: type('MyTuple', (tuple,), {})((1, 'a')),
          (
              'tuple subclass `MyTuple` is not supported; convert it to `tuple`'
              ' (or a `dict` / dataclass for named fields) first'
          ),
      ),
  )
  def test_list_and_tuple_subclasses_unsupported(self, make_val, expected_msg):
    val = make_val()
    list_schema = kde.list_schema(schema_constants.OBJECT).eval()
    pattern = re.escape(expected_msg)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py(val)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py([val])
    with self.assertRaisesRegex(ValueError, pattern):
      from_py([1, val])
    with self.assertRaisesRegex(ValueError, pattern):
      from_py({'a': val})
    with self.assertRaisesRegex(ValueError, pattern):
      from_py(val, schema=None)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py([None, val], schema=None)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py([[1], val], schema=None)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py(val, schema=list_schema)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py(val, from_dim=1)
    with self.assertRaisesRegex(ValueError, pattern):
      from_py([val], from_dim=1)

  def test_namedtuple_with_entity_schema(self):
    class Point(NamedTuple):
      x: int
      y: str

    entity_schema = kde.schema.new_schema(
        x=schema_constants.INT64, y=schema_constants.STRING
    ).eval()
    testing.assert_equivalent(
        from_py(Point(1, 'a'), schema=entity_schema),
        fns.new(x=1, y='a', schema=entity_schema),
    )
    testing.assert_equivalent(
        from_py(
            [Point(1, 'a'), Point(2, 'b')], schema=entity_schema, from_dim=1
        ),
        fns.slice([
            fns.new(x=1, y='a', schema=entity_schema),
            fns.new(x=2, y='b', schema=entity_schema),
        ]),
    )

  def test_arg_errors_schema(self):
    with self.assertRaisesRegex(
        ValueError, r'schema\'s schema must be SCHEMA, got: INT32'
    ):
      from_py([1, 2], schema=ds(42))
    with self.assertRaisesRegex(
        ValueError, r'schema\'s schema must be SCHEMA, got: INT32'
    ):
      from_py([1, 2], schema=ds([42]))

    with self.assertRaisesRegex(
        ValueError, r'schema mismatch: expected an object schema here'
    ):
      from_py([1, 2], schema=schema_constants.SCHEMA)

  def test_arg_errors(self):
    with self.assertRaisesRegex(
        TypeError, 'expecting itemid to be a DataSlice, got int'
    ):
      from_py(
          [1, 2],
          dict_as_obj=False,
          itemid=42,  # pyrefly: ignore[bad-argument-type]
          schema=kde.schema.new_schema().eval(),
          from_dim=0,
      )

    with self.assertRaisesRegex(TypeError, 'incompatible function arguments'):
      from_py([1, 2], from_dim='abc')  # pyrefly: ignore[bad-argument-type]

  def test_from_py_concurrent_container_clear(self):
    def mutator(shared_list):
      time.sleep(0.005)  # Yield to let the main thread enter `from_py(...)`.
      shared_list.clear()
      gc.collect()

    lists = [[{'a': i, 'b': str(i)} for i in range(100)] for _ in range(20_000)]
    t = threading.Thread(target=mutator, args=(lists,))
    t.start()
    try:
      _ = from_py(lists)  # no crash
    finally:
      t.join()

  def test_from_py_concurrent_proto_and_dict_clear(self):
    def mutator(shared_dict):
      time.sleep(0.001)
      shared_dict.clear()
      gc.collect()

    shared_dict = {f'k{i}': f'val_{i}' * 10 for i in range(100)}
    items = [test_pb2.MessageA(some_text=f't{i}') for i in range(5_000)] + [
        shared_dict
    ]
    t = threading.Thread(target=mutator, args=(shared_dict,))
    t.start()
    try:
      _ = from_py(items, from_dim=1, dict_as_obj=True)  # no crash
    finally:
      t.join()

  def test_bulk_data_items_in_object_containers(self):
    bag = object_factories.mutable_bag()
    schema = bag.named_schema('Item', x=schema_constants.INT32)
    items_ds = bag.new(schema=schema, x=ds(list(range(200))))
    py_items = [items_ds.S[i] for i in range(200)]

    obj_ds = from_py(
        [{'id': i, 'item': py_items[i]} for i in range(200)],
        schema=schema_constants.OBJECT,
        from_dim=1,
    )
    self.assertEqual(obj_ds['item'].x.to_py(), list(range(200)))

    # Exercise `groups.objects` bulk path (`dict_as_obj=True`).
    objs_ds = from_py(
        [{'id': i, 'item': py_items[i]} for i in range(200)],
        schema=schema_constants.OBJECT,
        dict_as_obj=True,
        from_dim=1,
    )
    self.assertEqual(objs_ds.item.x.to_py(), list(range(200)))

    # Repeated and mixed with primitives in a single OBJECT list.
    mixed = from_py(
        [py_items[0], 42, None, py_items[0], py_items[1]],
        schema=schema_constants.OBJECT,
    )
    self.assertEqual(mixed[0].x.to_py(), 0)
    self.assertEqual(mixed[1].to_py(), 42)
    self.assertIsNone(mixed[2].to_py())
    self.assertEqual(mixed[3].x.to_py(), 0)
    self.assertEqual(mixed[4].x.to_py(), 1)

    # Same entity with two different struct schemas in one OBJECT container must
    # still raise a schema conflict error when sharing an EmbeddingDataBag.
    schema_alt = bag.named_schema('ItemAlt', x=schema_constants.INT32)
    same_id_other_schema = bag.new(
        itemid=kd.get_itemid(py_items[0]), schema=schema_alt, x=0
    )
    with self.assertRaisesRegex(ValueError, 'existing schema.*differs'):
      from_py(
          [py_items[0], same_id_other_schema],
          schema=schema_constants.OBJECT,
      )

    # Non-DataItem QValues fall back to 1-by-1 conversion and still report the
    # expected error in multi-element OBJECT containers.
    with self.assertRaisesRegex(
        ValueError, 'python object can only contain DataItems'
    ):
      from_py([py_items[0], ds([1, 2])], schema=schema_constants.OBJECT)


if __name__ == '__main__':
  absltest.main()
