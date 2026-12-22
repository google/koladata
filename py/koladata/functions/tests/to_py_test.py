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
import dataclasses
import gc
import math
import sys
import types as _py_types
import typing
from typing import Any, Optional

from absl.testing import absltest
from absl.testing import parameterized
from arolla import arolla
from koladata.functions import functions as fns
from koladata.functions import object_factories
from koladata.functions import py_conversions
from koladata.operators import kde_operators
from koladata.testing import testing
from koladata.types import data_slice
from koladata.types import mask_constants
from koladata.types import schema_constants

kde = kde_operators.kde
kd = kde_operators.kd
ds = data_slice.DataSlice.from_vals


def mutable_obj():
  return object_factories.mutable_bag().obj()


def _default_obj(**attrs):
  """Returns an object equal to what `to_py` creates without output_class."""
  return _py_types.SimpleNamespace(**attrs)


class _CustomObj:
  """Custom class distinct from SimpleNamespace."""

  def __init__(self, **kwargs):
    self.__dict__.update(kwargs)

  def __eq__(self, other):
    return type(self) is type(other) and self.__dict__ == other.__dict__

  def __repr__(self):
    return f'_CustomObj({self.__dict__!r})'


@dataclasses.dataclass(frozen=True)
class Obj1:
  a: int = 123
  b: str = 'abc'


@dataclasses.dataclass
class A:
  y: int


@dataclasses.dataclass
class B:
  x: int


@dataclasses.dataclass
class C:
  a: A
  b: B


class ToPyTest(parameterized.TestCase):

  def test_empty_slice(self):
    self.assertEqual(py_conversions.to_py(ds([])), [])

  def test_multi_dimensional_slice(self):
    self.assertEqual(
        py_conversions.to_py(
            ds([
                [fns.list([1, 2]), fns.list([3, 4])],
                [fns.list([5, 6]), fns.list([7, 8])],
            ]),
        ),
        [[[1, 2], [3, 4]], [[5, 6], [7, 8]]],
    )

  def test_list(self):
    root = mutable_obj()
    root.none_list_value = []
    root.none_list_value.append(None)
    with self.assertRaisesRegex(
        ValueError, 'the schema for list items is incompatible'
    ):
      root.none_list_value.append(1)

    root.list_value = fns.list()
    root.list_value.append(1)
    root.list_value.append(2)
    nested_values = ds([[1, 2], [3, 4, 5]])
    root.nested_list = fns.implode(fns.implode(nested_values))
    root.empty_list = []

    expected = _py_types.SimpleNamespace(
        list_value=[1, 2],
        nested_list=[[1, 2], [3, 4, 5]],
        empty_list=[],
        none_list_value=[None],
    )

    py_obj = py_conversions.to_py(root, max_depth=4)

    self.assertEqual(expected, py_obj)
    self.assertEqual(py_obj, expected)

  def test_schema_in_metadata(self):
    foo_schema = kde.schema.new_schema(bar=schema_constants.STRING)
    foo_schema = kde.core.with_metadata(
        foo_schema, bar=kde.schema.named_schema('bar')
    )
    foo = kde.new(schema=foo_schema, bar=kde.slice(['a']))
    res = py_conversions.to_pytree(foo.eval())
    self.assertEqual(res, [{'bar': 'a'}])

  def test_list_object_ownership(self):
    entity = fns.new(a=1, b='x')
    lst = fns.list([entity, entity, entity]).to_py()
    gc.collect()
    # Check that list elements references are still valid.
    self.assertEqual(lst[0], lst[1])
    self.assertEqual(lst[0], lst[2])
    self.assertEqual(lst[1], lst[2])

  def test_same_list(self):
    lst = fns.list([1, 2, 3])
    obj = fns.obj(a=lst, b=lst)
    res = obj.to_py(obj_as_dict=True)
    self.assertEqual(res, {'a': [1, 2, 3], 'b': [1, 2, 3]})
    self.assertEqual(id(res['a']), id(res['b']))
    res = py_conversions.to_py(obj)
    self.assertEqual(id(res.a), id(res.b))

  def test_same_objects_are_cached(self):
    obj = fns.obj(x=123)
    lst = fns.list([1, 2, 3])
    d = fns.dict({'a': 1, 'b': 2})
    primitive = 'abc'
    obj = fns.obj(
        o1=obj, o2=obj, l1=lst, l2=lst, d1=d, d2=d, p1=primitive, p2=primitive
    )
    res = py_conversions.to_py(obj)
    self.assertEqual(id(res.o1), id(res.o2))
    self.assertEqual(id(res.l1), id(res.l2))
    self.assertEqual(id(res.d1), id(res.d2))
    self.assertNotEqual(id(res.p1), id(res.p2))

  @parameterized.named_parameters(
      ('other_class', False),
      ('same_class', True),
  )
  def test_dict(self, pass_class):
    root = mutable_obj()
    root.dict_value = fns.dict()
    root.dict_value['key_1'] = 'value_1'
    root.dict_value['key_2'] = 'value_2'
    root.empty_dict = {}

    @dataclasses.dataclass
    class Obj:
      dict_value: Optional[dict[str, str]] = None
      empty_dict: Optional[dict[str, str]] = None

    expected_cls = Obj if pass_class else _py_types.SimpleNamespace
    expected = expected_cls(
        dict_value={'key_1': 'value_1', 'key_2': 'value_2'},
        empty_dict={},
    )

    output_class = Obj if pass_class else None

    py_obj = py_conversions.to_py(root, max_depth=-1, output_class=output_class)

    self.assertEqual(expected, py_obj)
    self.assertEqual(py_obj, expected)

  def test_output_class(self):
    @dataclasses.dataclass
    class Obj2:
      o1: Obj1
      o2: Obj1
      i: int

    root = fns.new(
        o1=fns.obj(a=1, b='x'), o2=fns.obj(a=2, b='y'), i=fns.int64(3)
    )

    o1 = Obj1(a=1, b='x')
    o2 = Obj1(a=2, b='y')
    root_obj = Obj2(o1=o1, o2=o2, i=3)

    converted = py_conversions.to_py(root, output_class=Obj2)
    self.assertEqual(root_obj, converted)

  def test_output_class_missing_entities_ignored(self):
    @dataclasses.dataclass
    class Obj2:
      o1: Obj1
      o2: Obj1
      i: int

    root = fns.new(
        o1=fns.obj(a=1, b='x'),
        o2=fns.obj(a=2, b='y'),
        extra_entity=fns.new(text='abc'),
        extra_object=fns.obj(text='abc'),
        extra_list=fns.list([1, 2, 3]),
        extra_dict=fns.dict({'a': 1, 'b': 2}),
        i=fns.int64(3),
    )

    o1 = Obj1(a=1, b='x')
    o2 = Obj1(a=2, b='y')
    root_obj = Obj2(o1=o1, o2=o2, i=3)
    converted = py_conversions.to_py(root, output_class=Obj2)
    self.assertEqual(converted, root_obj)

  def test_output_class_with_any_field(self):
    @dataclasses.dataclass
    class ObjWithAny:
      data_entity: Any
      data_obj: Any
      items: list[Any]
      mapping: dict[str, Any]

    root = fns.new(
        data_entity=fns.new(a=1, b='x'),
        data_obj=fns.obj(a=2, b='y'),
        items=[fns.obj(c=2), fns.obj(c=3)],
        mapping=fns.dict({'k': fns.obj(e=4)}),
    )

    converted = py_conversions.to_py(root, output_class=ObjWithAny)
    self.assertIsInstance(converted, ObjWithAny)
    self.assertEqual(converted.data_entity.a, 1)
    self.assertEqual(converted.data_entity.b, 'x')
    self.assertEqual(converted.data_obj.a, 2)
    self.assertEqual(converted.data_obj.b, 'y')
    self.assertEqual(converted.items[0].c, 2)
    self.assertEqual(converted.items[1].c, 3)
    self.assertEqual(converted.mapping['k'].e, 4)

  def test_output_class_any_field_dict_with_itemid_keys(self):
    @dataclasses.dataclass
    class ObjWithAnyDict:
      untyped_dict: Any
      any_key_dict: dict[Any, str]

    k1 = fns.obj(a=1, b='x').get_itemid()
    k2 = fns.new(a=2, b='y').get_itemid()
    root = fns.new(
        untyped_dict=fns.dict(k1, 'v1'),
        any_key_dict=fns.dict(k2, 'v2'),
    )

    converted = py_conversions.to_py(root, output_class=ObjWithAnyDict)
    self.assertEqual(converted.untyped_dict, {k1.no_bag(): 'v1'})
    self.assertEqual(converted.any_key_dict, {k2.no_bag(): 'v2'})

  def test_output_class_any_field_special_values(self):
    @dataclasses.dataclass
    class ObjWithAnySpecials:
      mask_val: Any
      dtype_val: Any
      expr_val: Any
      itemid_val: Any

    quote = arolla.quote(arolla.L.x)
    itemid = fns.new(x=1).get_itemid()
    root = fns.new(
        mask_val=mask_constants.present,
        dtype_val=schema_constants.INT32,
        expr_val=ds(quote),
        itemid_val=itemid,
    )

    converted = py_conversions.to_py(root, output_class=ObjWithAnySpecials)
    testing.assert_equal(converted.mask_val, mask_constants.present)
    testing.assert_equal(converted.dtype_val, schema_constants.INT32)
    testing.assert_equal(converted.expr_val, quote)
    testing.assert_equal(converted.itemid_val, itemid.no_bag())

  @parameterized.parameters(None, Any | None, Optional[Any])
  def test_output_class_optional_any_at_root(self, cls):
    quote = arolla.quote(arolla.L.x)
    self.assertIsNone(py_conversions.to_py(fns.item(None), output_class=cls))
    self.assertEqual(py_conversions.to_py(fns.obj(a=1), output_class=cls).a, 1)
    testing.assert_equal(
        py_conversions.to_py(mask_constants.present, output_class=cls),
        mask_constants.present,
    )
    testing.assert_equal(
        py_conversions.to_py(schema_constants.INT32, output_class=cls),
        schema_constants.INT32,
    )
    testing.assert_equal(
        py_conversions.to_py(ds(quote), output_class=cls), quote
    )
    itemid = fns.new(x=1).get_itemid()
    testing.assert_equal(
        py_conversions.to_py(itemid, output_class=cls), itemid.no_bag()
    )
    k = fns.obj(a=1).get_itemid()
    self.assertEqual(
        py_conversions.to_py(fns.dict(k, 'v'), output_class=cls),
        {k.no_bag(): 'v'},
    )
    no_bag_obj = fns.obj(a=1).no_bag()
    testing.assert_equal(
        py_conversions.to_py(no_bag_obj, output_class=cls), no_bag_obj
    )
    nested = fns.obj(a=fns.obj(b=1))
    self.assertIsInstance(
        py_conversions.to_py(nested, max_depth=1, output_class=cls).a,
        data_slice.DataSlice,
    )
    self.assertEqual(
        py_conversions.to_py(nested, obj_as_dict=True, output_class=cls),
        {'a': {'b': 1}},
    )

  def test_output_class_empty_entity(self):
    @dataclasses.dataclass
    class SomeClass:
      y: int | None = None

    converted = py_conversions.to_py(fns.new(), output_class=SomeClass)
    self.assertEqual(converted, SomeClass(y=None))

  def test_same_koda_object_mapped_to_different_python_classes_fails(self):

    a = fns.new(x=1, y=2)

    with self.assertRaisesRegex(
        ValueError, 'same object is reached with different classes: . and .'
    ):
      _ = py_conversions.to_py(fns.new(a=a, b=a), output_class=C)

  def test_output_class_primitive_types_in_dataclass(self):
    @dataclasses.dataclass
    class Obj:
      x1: int
      x2: int
      y: float

    root = fns.obj(x1=123, x2=456, y='abc')
    with self.assertRaisesRegex(
        ValueError, 'value is text, but requested output class is not str'
    ):
      _ = py_conversions.to_py(root, output_class=Obj)

    converted = py_conversions.to_py(
        fns.obj(x1=123, x2=fns.int64(456), y=3.0), output_class=Obj
    )
    self.assertAlmostEqual(converted, Obj(x1=123, x2=456, y=3.0))

  def test_output_class_optional(self):
    @dataclasses.dataclass
    class ObjWithOptional:
      o1: Optional[Obj1]
      o2: Obj1 | None

    root = fns.obj(o1=fns.obj(a=1, b='x'), o2=fns.obj(a=1, b='x'))

    o1 = Obj1(a=1, b='x')
    root_obj = ObjWithOptional(o1=o1, o2=o1)

    converted = py_conversions.to_py(root, output_class=ObjWithOptional)

    self.assertEqual(converted, root_obj)

  def test_output_class_missing_data_raises(self):
    @dataclasses.dataclass
    class ObjTwoAttrs:
      a: int
      b: int

    o = fns.obj(a=fns.int32(None))
    with self.assertRaisesRegex(
        ValueError, 'field cannot have missing values: a'
    ):
      _ = py_conversions.to_py(o, output_class=ObjTwoAttrs)

    with self.assertRaisesRegex(
        TypeError, "missing 1 required positional argument: 'b'"
    ):
      _ = py_conversions.to_py(fns.obj(a=123), output_class=ObjTwoAttrs)

  def test_output_class_missing_data_works_with_optional(self):
    @dataclasses.dataclass
    class ObjWithOptional:
      a: int | None

    o = fns.obj(a=fns.int32(None))
    x = py_conversions.to_py(o, output_class=ObjWithOptional)
    self.assertEqual(x, ObjWithOptional(a=None))

  def test_output_class_default_value(self):
    @dataclasses.dataclass
    class ObjWithDefaultValue:
      x: int
      y: str = 'y'

    @dataclasses.dataclass
    class ObjWithDefaultValue2:
      x: int = 1

    root = fns.obj(
        x=1,
    )
    expected = ObjWithDefaultValue(x=1, y='y')

    converted = py_conversions.to_py(root, output_class=ObjWithDefaultValue)
    self.assertIs(converted.__class__, expected.__class__)
    self.assertEqual(expected, converted)

    with self.assertRaisesRegex(
        ValueError, 'field cannot have missing values: x'
    ):
      _ = py_conversions.to_py(
          fns.new(x=None), output_class=ObjWithDefaultValue2
      )
    with self.assertRaisesRegex(
        ValueError, 'field cannot have missing values: x'
    ):
      _ = py_conversions.to_py(
          fns.new(x=fns.int32(None)), output_class=ObjWithDefaultValue2
      )

  def test_output_class_union_not_supported(self):
    @dataclasses.dataclass
    class ObjWithUnion:
      o1: Obj1 | int

    root = fns.obj(o1=fns.obj(a=1, b='x'))

    with self.assertRaisesRegex(
        ValueError,
        'only unions `SomeType | None` are supported ; got instead:'
        ' __main__.Obj1 | int',
    ):
      _ = py_conversions.to_py(root, output_class=ObjWithUnion)

  def test_output_class_list(self):

    obj = fns.obj(a=1, b='x')
    root = fns.obj(obj_list=fns.list([obj, obj]))

    o1 = Obj1(a=1, b='x')

    @dataclasses.dataclass
    class ObjWithList:
      obj_list: list[Obj1]

    root_obj = ObjWithList(obj_list=[o1, o1])

    converted = py_conversions.to_py(
        root, max_depth=4, output_class=ObjWithList
    )
    self.assertIs(converted.__class__, root_obj.__class__)
    self.assertIs(converted.obj_list[0].__class__, o1.__class__)

    self.assertEqual(converted, root_obj)
    self.assertEqual(root_obj, converted)

  def test_output_class_dict_values(self):

    obj = fns.obj(a=1, b='x')
    root = fns.obj(
        obj_dict_values=fns.dict({'c': obj, 'd': obj}),
    )

    o1 = Obj1(a=1, b='x')

    @dataclasses.dataclass
    class ObjWithDict:
      obj_dict_values: dict[str, Obj1]

    root_obj = ObjWithDict(obj_dict_values={'c': o1, 'd': o1})

    converted = py_conversions.to_py(
        root, max_depth=5, output_class=ObjWithDict
    )
    self.assertIs(converted.__class__, root_obj.__class__)
    self.assertIs(converted.obj_dict_values['c'].__class__, o1.__class__)

    self.assertEqual(converted, root_obj)
    self.assertEqual(root_obj, converted)

  def test_output_class_dict_with_entity_keys_fails(self):
    @dataclasses.dataclass
    class ObjWithDict:
      obj_dict_keys: dict[Obj1, str]

    for name, key in (
        ('object', fns.obj(a=1, b='x')),
        ('entity', fns.new(a=1, b='x')),
    ):
      with self.subTest(name):
        root = fns.obj(obj_dict_keys=fns.dict(key, 'c'))
        with self.assertRaisesRegex(
            ValueError,
            'dict keys cannot be entities, lists, dicts, or schemas in to_py'
            ' conversion',
        ):
          _ = py_conversions.to_py(root, output_class=ObjWithDict)

  def test_output_class_dict_with_itemid_keys(self):
    k = fns.new(a=1, b='x').get_itemid()
    d = fns.dict(k, 'c')
    self.assertEqual(
        py_conversions.to_py(d, output_class=dict[Any, str]),
        {k.no_bag(): 'c'},
    )
    self.assertEqual(
        py_conversions.to_py(d, output_class=dict),
        {k.no_bag(): 'c'},
    )
    with self.assertRaisesRegex(
        ValueError, 'itemid is only supported with Any output type'
    ):
      _ = py_conversions.to_py(d, output_class=dict[int, str])
    with self.assertRaisesRegex(
        ValueError, 'itemid is only supported with Any output type'
    ):
      _ = py_conversions.to_py(d, output_class=dict[Obj1, str])
    with self.assertRaisesRegex(
        ValueError,
        'dict keys must be strings when converting dict to dataclass',
    ):
      _ = py_conversions.to_py(d, output_class=Obj1)

  def test_output_class_for_dict_properly_checked(self):
    data = {'a': 1, 'b': '2'}
    root = fns.dict(data)

    expected = Obj1(a=1, b='2')
    res = py_conversions.to_py(root, output_class=Obj1)
    self.assertEqual(res, expected)

    res = py_conversions.to_py(root, output_class=Any)
    self.assertEqual(res, data)

    res = py_conversions.to_py(root, output_class=dict[str, Any])
    self.assertEqual(res, data)

    with self.assertRaisesRegex(
        ValueError,
        'keys must be strings when converting dict to dataclass',
    ):
      _ = py_conversions.to_py(fns.dict({1: 2}), output_class=Obj1)

    with self.assertRaisesRegex(
        ValueError,
        'keys must be strings when converting dict to dataclass',
    ):
      _ = py_conversions.to_py(
          ds([
              fns.dict(
                  {'a': 1},
                  key_schema=schema_constants.OBJECT,
                  value_schema=schema_constants.INT32,
              ),
              fns.dict(
                  {1: 2},
                  key_schema=schema_constants.OBJECT,
                  value_schema=schema_constants.INT32,
              ),
          ]),
          output_class=Obj1,
      )

    with self.assertRaisesRegex(
        ValueError,
        'value is a dict, but requested output class is int',
    ):
      _ = py_conversions.to_py(root, output_class=int)

    # Test type mismatch error. Obj1 expects b to be str, but we pass int.
    root_invalid = fns.dict({'a': 1, 'b': 2})
    with self.assertRaisesRegex(
        ValueError,
        'value is int32, but requested output class is not int',
    ):
      _ = py_conversions.to_py(root_invalid, output_class=Obj1)

  def test_output_class_dict_as_obj(self):
    root = py_conversions.from_py(
        {'a': 1, 'b': 'x', 'c': {'a': 1, 'b': 'x'}, 'd': {'e': 1}}
    )

    @dataclasses.dataclass
    class ObjWithDict:
      a: int
      b: str
      c: Obj1
      d: _py_types.SimpleNamespace

    root_obj = ObjWithDict(
        a=1, b='x', c=Obj1(a=1, b='x'), d=_py_types.SimpleNamespace(e=1)
    )

    converted = py_conversions.to_py(
        root, max_depth=5, output_class=ObjWithDict
    )
    self.assertEqual(converted, root_obj)

  def test_output_class_shallow(self):

    root = fns.obj(a=1, b='x')

    root_obj = Obj1(a=1, b='x')

    converted = py_conversions.to_py(root, output_class=Obj1)
    self.assertIs(converted.__class__, root_obj.__class__)

  def test_output_class_in_slice(self):

    root = fns.slice([fns.obj(a=1, b='x'), fns.obj(a=2, b='y')])

    converted = py_conversions.to_py(root, output_class=Obj1)
    self.assertEqual(converted, [Obj1(a=1, b='x'), Obj1(a=2, b='y')])

  def test_same_obj_in_slice(self):
    o1 = fns.obj(a=1, b='x')

    root = fns.slice([o1, o1])

    root_obj = Obj1(a=1, b='x')

    converted = py_conversions.to_py(root, output_class=Obj1)
    self.assertEqual(converted, [root_obj, root_obj])

  def test_output_class_primitive(self):
    converted = py_conversions.to_py(fns.float32(3.14), output_class=float)
    self.assertAlmostEqual(converted, 3.14, places=2)

    converted = py_conversions.to_py(fns.float64(3.14), output_class=float)
    self.assertAlmostEqual(converted, 3.14, places=2)

    converted = py_conversions.to_py(
        fns.item(3.14, schema=schema_constants.OBJECT), output_class=float
    )
    self.assertAlmostEqual(converted, 3.14, places=2)

    with self.assertRaisesRegex(
        ValueError, 'value is float, but requested output class is not float'
    ):
      _ = py_conversions.to_py(fns.float32(3.14), output_class=str)

    with self.assertRaisesRegex(
        ValueError, 'value is float, but requested output class is not float'
    ):
      _ = py_conversions.to_py(fns.float32(3.14), output_class=int)

    with self.assertRaisesRegex(
        ValueError, 'value is int32, but requested output class is not int'
    ):
      _ = py_conversions.to_py(fns.int32(3), output_class=float)

    with self.assertRaisesRegex(
        ValueError,
        'value is missing, but requested output class is not optional',
    ):
      _ = py_conversions.to_py(ds(None), output_class=int)

    res = py_conversions.to_py(fns.item(None), output_class=int | None)
    self.assertIsNone(res)

    with self.assertRaisesRegex(
        ValueError, 'value is bool, but requested output class is not bool'
    ):
      _ = py_conversions.to_py(fns.bool(True), output_class=int)

  def test_output_class_primitive_float_with_any(self):
    converted = py_conversions.to_py(fns.float32(3.14), output_class=Any)
    self.assertAlmostEqual(converted, 3.14, places=2)

    converted = py_conversions.to_py(fns.float64(3.14), output_class=Any)
    self.assertAlmostEqual(converted, 3.14, places=2)

    converted = py_conversions.to_py(
        fns.item(3.14, schema=schema_constants.OBJECT), output_class=Any
    )
    self.assertAlmostEqual(converted, 3.14, places=2)

  @parameterized.parameters(
      (fns.int32(3), 3),
      (fns.int64(3), 3),
      (fns.str('abc'), 'abc'),
      (fns.bytes(b'abc'), b'abc'),
      (fns.bool(True), True),
  )
  def test_output_class_primitive_with_any(self, input_type, expected_res):
    converted = py_conversions.to_py(input_type, output_class=Any)
    self.assertEqual(converted, expected_res)

    converted = py_conversions.to_py(fns.float64(3.14), output_class=Any)
    self.assertAlmostEqual(converted, 3.14, places=2)

    converted = py_conversions.to_py(
        fns.item(3.14, schema=schema_constants.OBJECT), output_class=Any
    )
    self.assertAlmostEqual(converted, 3.14, places=2)

  def test_sparse_slice_with_output_class(self):
    s = ds([1, 2, None, 3, None])
    self.assertEqual(s.to_py(output_class=int | None), [1, 2, None, 3, None])
    with self.assertRaisesRegex(
        ValueError,
        'value is missing, but requested output class is not optional',
    ):
      _ = py_conversions.to_py(s, output_class=int)

  def test_sparse_list_with_output_class(self):
    s = fns.list([1, 2, None, 3, None])
    self.assertEqual(
        s.to_py(output_class=list[int | None]), [1, 2, None, 3, None]
    )
    with self.assertRaisesRegex(
        ValueError,
        'value is missing, but requested output class is not optional',
    ):
      _ = py_conversions.to_py(s, output_class=list[int])

  def test_sparse_tuple_with_output_class(self):
    s = fns.list([1, 2, None, 3, None])
    self.assertEqual(
        s.to_py(output_class=tuple[int | None, ...]), (1, 2, None, 3, None)
    )
    with self.assertRaisesRegex(
        ValueError,
        'value is missing, but requested output class is not optional',
    ):
      _ = py_conversions.to_py(s, output_class=tuple[int, ...])

  def test_sparse_dict_with_output_class(self):
    s = fns.dict({'a': 1, 'b': 2, 'c': None, None: 3})
    self.assertEqual(
        s.to_py(output_class=dict[str | None, int | None]),
        {'a': 1, 'b': 2, 'c': None},
    )
    with self.assertRaisesRegex(
        ValueError,
        'value is missing, but requested output class is not optional',
    ):
      _ = py_conversions.to_py(s, output_class=dict[str, int])

  def test_sparse_obj_with_output_class(self):
    s = fns.obj(x=[1, 2, None, 3, None])

    @dataclasses.dataclass
    class SparseObj:
      x: list[int | None]

    @dataclasses.dataclass
    class DenseObj:
      x: list[int]

    self.assertEqual(
        s.to_py(output_class=SparseObj), SparseObj(x=[1, 2, None, 3, None])
    )
    with self.assertRaisesRegex(
        ValueError,
        'value is missing, but requested output class is not optional',
    ):
      _ = py_conversions.to_py(s, output_class=DenseObj)

  def test_sparse_obj_with_output_class_simple_namespace(self):
    s = fns.obj(x=[1, 2, None, 3, None])

    self.assertEqual(
        s.to_py(output_class=_py_types.SimpleNamespace),
        _py_types.SimpleNamespace(x=[1, 2, None, 3, None]),
    )

  def test_output_class_list_with_primitive(self):
    root = fns.list([1, 2, 3])

    converted = py_conversions.to_py(root, output_class=list[int])
    self.assertEqual(converted, [1, 2, 3])
    self.assertIs(converted.__class__, list)

    converted = py_conversions.to_py(root, output_class=tuple[int, ...])
    self.assertEqual(converted, (1, 2, 3))
    self.assertIs(converted.__class__, tuple)

    with self.assertRaisesRegex(
        ValueError, 'value is int32, but requested output class is not int'
    ):
      _ = py_conversions.to_py(root, output_class=list[str])
    with self.assertRaisesRegex(
        ValueError, 'value is a list, but requested output class is int'
    ):
      _ = py_conversions.to_py(root, output_class=int)

    with self.assertRaisesRegex(
        ValueError,
        r'value is a list, but requested output class is dict\[int, str\]',
    ):
      _ = py_conversions.to_py(root, output_class=dict[int, str])

    with self.assertRaisesRegex(
        ValueError,
        'value is a list, but requested output class is SimpleNamespace',
    ):
      _ = py_conversions.to_py(root, output_class=_py_types.SimpleNamespace)

    with self.assertRaisesRegex(
        ValueError, 'value is a list, but requested output class is .*Obj1'
    ):
      _ = py_conversions.to_py(root, output_class=Obj1)

  def test_output_class_incompatible_with_container_fails(self):
    @dataclasses.dataclass
    class Inner:
      x: int = 0

    list_value = fns.list([1])
    dict_value = fns.dict({'k': 1})
    obj_value = fns.new(x=1)
    for name, value, cls, expected_error in (
        (
            'list_to_dataclass',
            list_value,
            Inner,
            'value is a list, but requested output class is Inner; '
            + r'expected a sequence class, e.g. list\[T\] or tuple\[T, ...\]',
        ),
        (
            'list_to_namespace',
            list_value,
            _py_types.SimpleNamespace,
            'value is a list, but requested output class is SimpleNamespace; '
            + 'expected a sequence class',
        ),
        (
            'list_to_dict',
            list_value,
            dict[str, int],
            r'value is a list, but requested output class is dict\[str, int\]',
        ),
        (
            'list_to_set',
            list_value,
            set[int],
            r'value is a list, but requested output class is set\[int\]',
        ),
        (
            'dict_to_list',
            dict_value,
            list[int],
            r'value is a dict, but requested output class is list\[int\]; '
            + 'expected a dataclass, SimpleNamespace or dict',
        ),
        (
            'object_to_list',
            obj_value,
            list[int],
            r'value is an entity, but requested output class is list\[int\]',
        ),
        (
            'object_to_bytes',
            obj_value,
            bytes,
            'value is an entity, but requested output class is bytes',
        ),
        (
            'object_with_object_schema_to_int',
            fns.obj(x=1),
            int,
            'value is an entity, but requested output class is int',
        ),
        (
            'empty_entity_to_int',
            fns.new(),
            int,
            'value is an entity, but requested output class is int',
        ),
        (
            'empty_object_to_int',
            fns.obj(),
            int,
            'value is an entity, but requested output class is int',
        ),
        (
            'dict_with_entity_child_to_int',
            fns.dict({'a': fns.new()}),
            int,
            'value is a dict, but requested output class is int',
        ),
        (
            'list_to_int',
            list_value,
            int,
            'value is a list, but requested output class is int',
        ),
        (
            'dict_to_optional_str',
            dict_value,
            str | None,
            'value is a dict, but requested output class is str',
        ),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(fns.list([value]), output_class=list[cls])
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(
              fns.dict({'k': value}), output_class=dict[str, cls]
          )
        with_field = dataclasses.make_dataclass('WithField', [('a', cls)])
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(fns.new(a=value), output_class=with_field)

  def test_output_class_bare_containers(self):
    @dataclasses.dataclass
    class Obj:
      a: list  # pylint: disable=g-bare-generic
      b: tuple  # pylint: disable=g-bare-generic
      c: dict  # pylint: disable=g-bare-generic

    inner = fns.new(x=1)
    root = fns.new(
        a=fns.list([inner]), b=fns.list([1, 2]), c=fns.dict({'k': inner})
    )
    default_inner = py_conversions.to_py(inner)
    self.assertEqual(
        py_conversions.to_py(root, output_class=Obj),
        Obj(a=[default_inner], b=(1, 2), c={'k': default_inner}),
    )
    self.assertEqual(
        py_conversions.to_py(fns.list([1, 'a']), output_class=list), [1, 'a']
    )
    self.assertEqual(
        py_conversions.to_py(fns.list([1, 'a']), output_class=tuple), (1, 'a')
    )
    self.assertEqual(
        py_conversions.to_py(fns.dict({'k': 1}), output_class=dict), {'k': 1}
    )
    with self.assertRaisesRegex(
        ValueError, 'value is a dict, but requested output class is list'
    ):
      _ = py_conversions.to_py(fns.dict({'k': 1}), output_class=list)

  def test_output_class_bare_containers_with_entities(self):
    inner = fns.new(x=1)
    default_inner = py_conversions.to_py(inner)
    self.assertEqual(
        py_conversions.to_py(fns.list([inner]), output_class=tuple),
        (default_inner,),
    )
    self.assertEqual(py_conversions.to_py(inner, output_class=dict), {'x': 1})

  def test_output_class_unparameterized_typing_aliases_fail(self):
    # Only bare `list`, `tuple` and `dict` are supported.
    for name, cls in (
        ('typing.List', typing.List),  # pylint: disable=g-bare-generic
        ('typing.Tuple', typing.Tuple),  # pylint: disable=g-bare-generic
        ('tuple[()]', tuple[()]),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError, 'expected list/tuple/Sequence; got instead'
        ):
          _ = py_conversions.to_py(fns.list([1, 2]), output_class=cls)
    with self.assertRaisesRegex(
        ValueError,
        r'value is a dict, but requested output class is typing\.Dict;'
        ' expected a dataclass, SimpleNamespace or dict',
    ):
      _ = py_conversions.to_py(
          fns.dict({'k': 1}),
          output_class=typing.Dict,  # pylint: disable=g-bare-generic
      )

  def test_output_class_dict_with_primitive(self):
    root = fns.dict({'a': 1, 'b': 2})
    converted = py_conversions.to_py(root, output_class=dict[str, int])
    self.assertEqual(converted, {'a': 1, 'b': 2})
    self.assertIs(converted.__class__, dict)

    converted = py_conversions.to_py(
        root, output_class=_py_types.SimpleNamespace
    )
    self.assertEqual(converted, _py_types.SimpleNamespace(a=1, b=2))
    self.assertIs(converted.__class__, _py_types.SimpleNamespace)

    with self.assertRaisesRegex(
        ValueError, r'value is a dict, but requested output class is list.int.'
    ):
      _ = py_conversions.to_py(root, output_class=list[int])

  def test_output_class_dict_fails_with_non_dict(self):
    with self.assertRaisesRegex(
        ValueError, 'value is a dict, but requested output class is list.int.'
    ):
      _ = py_conversions.to_py(fns.dict(), output_class=list[int])

  def test_output_class_extra_data_is_dropped(self):
    @dataclasses.dataclass
    class Obj:
      a: int
      b: str

    result = py_conversions.to_py(
        fns.obj(a=1, b='x', c=2, d=None, e=fns.obj(z=1)),
        output_class=Obj,
    )
    self.assertEqual(result, Obj(a=1, b='x'))

  def test_output_class_too_many_args_works_with_missing(self):
    @dataclasses.dataclass
    class Obj:
      a: int
      b: str

    x = py_conversions.to_py(
        fns.new(a=1, b='x', c=1.0),
        output_class=Obj,
    )
    self.assertEqual(x, Obj(a=1, b='x'))

  def test_output_class_too_few_args(self):
    @dataclasses.dataclass
    class Obj:
      a: int
      b: str
      c: float

    with self.assertRaisesRegex(
        TypeError, "missing 1 required positional argument: 'c'"
    ):
      _ = py_conversions.to_py(
          fns.obj(a=1, b='x'),
          output_class=Obj,
      )

  def test_output_class_too_few_args_works_with_default_value(self):
    @dataclasses.dataclass
    class Obj:
      a: int
      b: str
      c: float = 3.14

    x = py_conversions.to_py(
        fns.obj(a=1, b='x'),
        output_class=Obj,
    )
    self.assertEqual(x, Obj(a=1, b='x'))

  def test_output_class_unsupported_type(self):
    class Obj:
      a: Obj1

    with self.assertRaisesRegex(
        ValueError,
        'value is an entity, but requested output class is Obj; '
        'expected a dataclass, SimpleNamespace or dict',
    ):
      _ = py_conversions.to_py(
          fns.obj(a=fns.obj(a=1)),
          output_class=Obj,
      )

  def test_output_class_simple_namespace_in_dataclass(self):
    @dataclasses.dataclass
    class Obj:
      a: int
      b: str
      c: _py_types.SimpleNamespace

    root = fns.obj(a=1, b='x', c=fns.obj(d=2, e='y', f=fns.obj(g=3, h='z')))
    # SimpleNamespace is not applied recursively.
    output_obj = Obj(
        a=1,
        b='x',
        c=_py_types.SimpleNamespace(d=2, e='y', f=_default_obj(g=3, h='z')),
    )
    converted = py_conversions.to_py(
        root, max_depth=5, output_class=output_obj.__class__
    )
    self.assertEqual(converted, output_obj)

  def test_output_class_simple_namespace_in_simple_namespace(self):

    # SimpleNamespace is not applied recursively: nested structures are
    # converted as if no output class is specified.
    root = fns.obj(a=1, b='x', c=fns.obj(d=2, e='y', f=fns.obj(g=3, h='z')))
    output_object = _py_types.SimpleNamespace(
        a=1,
        b='x',
        c=_default_obj(d=2, e='y', f=_default_obj(g=3, h='z')),
    )
    converted = py_conversions.to_py(
        root, max_depth=5, output_class=output_object.__class__
    )
    self.assertEqual(converted, output_object)

  def test_output_class_simple_namespace_with_list(self):
    root = fns.obj(l=fns.list([fns.obj(g=3, h='z')]))
    converted = py_conversions.to_py(
        root, max_depth=5, output_class=_py_types.SimpleNamespace
    )
    self.assertEqual(
        converted, _py_types.SimpleNamespace(l=[_default_obj(g=3, h='z')])
    )

  def test_output_class_simple_namespace_with_dict(self):
    root = fns.obj(d=fns.dict({'a': fns.obj(g=3, h='z')}))
    converted = py_conversions.to_py(
        root, max_depth=5, output_class=_py_types.SimpleNamespace
    )
    self.assertEqual(
        converted,
        _py_types.SimpleNamespace(d={'a': _default_obj(g=3, h='z')}),
    )

  def test_output_class_simple_namespace_for_dict(self):
    root = fns.dict({'a': fns.dict({'b': 1})})
    converted = py_conversions.to_py(
        root, max_depth=5, output_class=_py_types.SimpleNamespace
    )
    self.assertEqual(converted, _py_types.SimpleNamespace(a={'b': 1}))

  def test_output_class_any_order_dependent(self):
    class_a = dataclasses.make_dataclass('A', [])
    class_b = dataclasses.make_dataclass(
        'B', [('x', list[class_a]), ('y', list[Any])]
    )
    class_c = dataclasses.make_dataclass(
        'C', [('x', list[Any]), ('y', list[class_a])]
    )

    o = fns.obj()
    o = fns.obj(x=[o], y=[o])

    with self.assertRaisesRegex(
        ValueError,
        'same object is reached with different classes',
    ):
      _ = o.to_py(output_class=class_b)

    with self.assertRaisesRegex(
        ValueError,
        'same object is reached with different classes',
    ):
      _ = o.to_py(output_class=class_c)

  def test_output_class_primitive_for_root_container_fails(self):
    with self.assertRaisesRegex(
        ValueError, 'value is an entity, but requested output class is int'
    ):
      _ = py_conversions.to_py(fns.new(), output_class=int)
    with self.assertRaisesRegex(
        ValueError, 'value is a dict, but requested output class is str'
    ):
      _ = py_conversions.to_py(
          fns.slice([fns.dict({'a': 1})]), output_class=str | None
      )

  def test_output_class_fails_with_object_id(self):
    with self.assertRaisesRegex(
        ValueError, 'object_id is not supported with output_primitive_type'
    ):
      _ = py_conversions.to_py(fns.new().no_bag(), output_class=int)

  @parameterized.named_parameters(
      dict(testcase_name='_Any', output_class=Any),
      dict(testcase_name='list[Any]', output_class=list[Any]),
      dict(testcase_name='_None', output_class=None),
  )
  def test_output_class_any_with_primitive_list(self, output_class):
    root = fns.list([1, 2, 3])
    converted = py_conversions.to_py(root, output_class=output_class)
    self.assertEqual(converted, [1, 2, 3])
    self.assertIs(converted.__class__, list)

  def test_output_class_any_with_complex_object(self):
    @dataclasses.dataclass
    class Obj2:
      o1: Any
      o2: Obj1
      list1: list[Any]
      list2: Any
      dict1: dict[str, Any]
      dict2: Any
      i: int

    koda_obj_1 = lambda: fns.obj(a=1, b='x')
    koda_obj_2 = lambda: fns.obj(a=2, b='y')
    koda_list = lambda: fns.list([koda_obj_1(), koda_obj_2()])
    koda_dict = lambda: fns.dict({'a': koda_obj_1(), 'b': koda_obj_2()})
    root = fns.new(
        o1=koda_obj_1(),
        o2=koda_obj_2(),
        list1=koda_list(),
        list2=koda_list(),
        dict1=koda_dict(),
        dict2=koda_dict(),
        i=fns.int64(3),
    )

    o1_any = _py_types.SimpleNamespace(a=1, b='x')
    o2_any = _py_types.SimpleNamespace(a=2, b='y')
    o2 = Obj1(a=2, b='y')
    l = [o1_any, o2_any]
    d = {'a': o1_any, 'b': o2_any}
    root_obj = Obj2(o1=o1_any, o2=o2, i=3, list1=l, list2=l, dict1=d, dict2=d)
    converted = py_conversions.to_py(root, output_class=Obj2)
    self.assertEqual(converted, root_obj)

  def test_to_py_ignored_nested_object(self):
    @dataclasses.dataclass
    class Target:
      text: str

    inner = fns.obj(a=1)
    docs = fns.list([inner])
    root = fns.new(text='hello', docs=docs)

    converted = py_conversions.to_py(root, output_class=Target)
    self.assertEqual(converted.text, 'hello')
    self.assertFalse(hasattr(converted, 'docs'))

  def test_to_py_untyped_cache_pollution(self):
    @dataclasses.dataclass
    class TargetClass:
      list_of_any: list[Any]
      direct_obj: Obj1

    koda_obj = fns.obj(a=1, b='x')
    koda_obj_2 = fns.obj(a=2, b='y')
    koda_list = fns.list([koda_obj, koda_obj])
    root = fns.new(
        list_of_any=koda_list,
        direct_obj=koda_obj_2,
    )

    o1 = _py_types.SimpleNamespace(a=1, b='x')
    o2 = Obj1(a=2, b='y')
    expected = TargetClass(list_of_any=[o1, o1], direct_obj=o2)
    converted = py_conversions.to_py(root, output_class=TargetClass)
    self.assertEqual(converted, expected)

  @parameterized.named_parameters(
      dict(testcase_name='_Any', output_class=Any),
      dict(testcase_name='dict[Any, Any]', output_class=dict[Any, Any]),
      dict(testcase_name='_None', output_class=None),
  )
  def test_output_class_any_with_primitive_dict(self, output_class):
    root = fns.dict({1: 2, 3: 4})
    converted = py_conversions.to_py(root, output_class=output_class)
    self.assertEqual(converted, {1: 2, 3: 4})
    self.assertIs(converted.__class__, dict)

  def test_output_class_any_type_fails_if_not_specified(self):
    @dataclasses.dataclass
    class Obj:
      a: int
      b: str
      c: Any

    with self.assertRaisesRegex(
        TypeError, "missing 1 required positional argument: 'c'"
    ):
      _ = py_conversions.to_py(fns.obj(a=1, b='x'), output_class=Obj)

  def test_sparse_obj_with_output_class_with_any(self):
    s = fns.obj(x=[1, 2, None, 3, None])

    @dataclasses.dataclass
    class SparseObj:
      x: list[Any]

    self.assertEqual(
        s.to_py(output_class=SparseObj), SparseObj(x=[1, 2, None, 3, None])
    )

  def test_output_class_missing_data_works_with_any(self):
    @dataclasses.dataclass
    class ObjTwoAttrs:
      a: Any
      b: int

    o = fns.obj(a=fns.int32(None), b=1)
    res = py_conversions.to_py(o, output_class=ObjTwoAttrs)
    self.assertEqual(res, ObjTwoAttrs(a=None, b=1))

  def test_dict_with_unsupported_keys_fails(self):
    schema = kde.schema.new_schema(a=schema_constants.INT32).eval()
    expected_error = (
        'dict keys cannot be entities, lists, dicts, or schemas in to_py'
        ' conversion'
    )
    for name, d in (
        ('entity_schema', fns.dict(fns.new(a=1, schema=schema), 1)),
        ('list_schema', fns.dict(fns.list([1, 2]), 1)),
        ('dict_schema', fns.dict(fns.dict({'c': 3}), 1)),
        ('nofollow_schema', fns.dict(kd.nofollow(fns.new(a=1)), 1)),
        ('schema_object', fns.dict(schema, 1)),
        ('schema_dtype', fns.dict(schema_constants.INT32, 1)),
        ('object_entity', fns.dict(fns.obj(a=1), 1)),
        (
            'object_mixed_with_primitive',
            fns.dict(
                ds([1, fns.obj(a=1)]),
                ds(['a', 'b']),
                key_schema=schema_constants.OBJECT,
            ),
        ),
        (
            'object_list',
            fns.dict(fns.list([1, 2]), 1, key_schema=schema_constants.OBJECT),
        ),
        (
            'object_dict',
            fns.dict(fns.dict({'c': 3}), 1, key_schema=schema_constants.OBJECT),
        ),
        (
            'object_dtype',
            fns.dict(
                kd.schema.cast_to(
                    schema_constants.INT32, schema_constants.OBJECT
                ),
                1,
            ),
        ),
        (
            'object_mixed_dtype_with_primitive',
            fns.dict(
                ds([
                    1,
                    kd.schema.cast_to(
                        schema_constants.INT32, schema_constants.OBJECT
                    ),
                ]),
                ds(['a', 'b']),
            ),
        ),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(d, max_depth=-1)
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(d, max_depth=1)
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(d, obj_as_dict=True)
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(d, output_class=Any)
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(d, output_class=dict[Any, Any])

    # Unconverted (max_depth=0) or pruned by output_class does not fail.
    d = fns.dict(fns.new(a=1), 1)
    testing.assert_equal(py_conversions.to_py(d, max_depth=0), d)
    self.assertEqual(
        py_conversions.to_py(fns.new(y=1, d=d), output_class=A), A(y=1)
    )
    # Empty dict with entity key schema converts to {}.
    self.assertEqual(
        py_conversions.to_py(
            fns.dict(key_schema=schema, value_schema=schema_constants.INT32)
        ),
        {},
    )

  def test_dict_with_itemid_keys(self):
    e = fns.new(a=1)
    lst = fns.list([1, 2])
    d_item = fns.dict({'c': 3})
    keys = ds([e.get_itemid(), lst.get_itemid(), d_item.get_itemid()])
    d = fns.dict(keys, ds([1, 2, 3]))
    expected = {
        e.get_itemid().no_bag(): 1,
        lst.get_itemid().no_bag(): 2,
        d_item.get_itemid().no_bag(): 3,
    }
    self.assertEqual(py_conversions.to_py(d), expected)
    self.assertEqual(py_conversions.to_py(d, max_depth=-1), expected)
    self.assertEqual(py_conversions.to_py(d, max_depth=1), expected)
    self.assertEqual(py_conversions.to_py(d, obj_as_dict=True), expected)
    self.assertEqual(py_conversions.to_py(fns.obj(d)), expected)
    testing.assert_equal(py_conversions.to_py(d, max_depth=0), d)

    # Same ObjectId used both as ITEMID key and as entity value.
    d_same_id = fns.dict(e.get_itemid(), e)
    self.assertEqual(
        py_conversions.to_py(d_same_id, max_depth=-1),
        {e.get_itemid().no_bag(): _default_obj(a=1)},
    )
    res_depth1 = py_conversions.to_py(d_same_id, max_depth=1)
    self.assertEqual(list(res_depth1.keys()), [e.get_itemid().no_bag()])
    testing.assert_equal(
        res_depth1[e.get_itemid().no_bag()], d_same_id[e.get_itemid()]
    )

  def test_dict_with_mixed_primitive_object_keys(self):
    d = fns.dict(
        ds([1, 'a', mask_constants.present]),
        ds([10, 20, 30]),
        key_schema=schema_constants.OBJECT,
    )
    self.assertEqual(
        py_conversions.to_py(d),
        {1: 10, 'a': 20, mask_constants.present: 30},
    )

  def test_dict_with_zero_code_key(self):
    root = fns.obj(**{'a\0b': 1})
    py_obj = py_conversions.to_py(root, obj_as_dict=True)
    self.assertEqual(py_obj['a\0b'], 1)

    root = fns.dict({'a\0b': 1})
    py_obj = py_conversions.to_py(root, obj_as_dict=True)
    self.assertEqual(py_obj['a\0b'], 1)

  def test_list_obj(self):
    self.assertEqual(py_conversions.to_py(fns.obj(fns.list([1, 2]))), [1, 2])

  def test_object_list_reachable_as_entity(self):
    db = object_factories.mutable_bag()
    lst = db.list([10, 20, 30])
    parent = db.new(lst=lst)

    o = ds([parent.embed_schema(), lst.embed_schema()])

    self.assertEqual(
        py_conversions.to_py(o),
        [_py_types.SimpleNamespace(lst=[10, 20, 30]), [10, 20, 30]],
    )

  def test_dict_obj(self):
    self.assertEqual(py_conversions.to_py(fns.obj(fns.dict({1: 2}))), {1: 2})

  def test_fallbacks(self):
    x = fns.new(x=1)
    fallback_bag = object_factories.mutable_bag()
    fallback_bag[x].set_attr('y', 'abc')
    x = x.enriched(fallback_bag)
    self.assertEqual(
        py_conversions.to_py(x, obj_as_dict=True), {'x': 1, 'y': 'abc'}
    )

    self.assertEqual(
        py_conversions.to_py(x, obj_as_dict=False),
        _py_types.SimpleNamespace(x=1, y='abc'),
    )

  def test_self_reference_object(self):
    with self.subTest('in_attribute'):
      root = mutable_obj()
      root.x = fns.obj()
      root.x.y = root
      py_obj = py_conversions.to_py(root)
      self.assertEqual(id(py_obj.x.y), id(py_obj))
      py_obj = py_conversions.to_py(root, obj_as_dict=True)
      self.assertEqual(id(py_obj['x']['y']), id(py_obj))

    with self.subTest('in_dict'):
      root = mutable_obj()
      root.x = fns.dict({'y': root})
      py_obj = py_conversions.to_py(root)
      self.assertEqual(id(py_obj.x['y']), id(py_obj))
      py_obj = py_conversions.to_py(root, obj_as_dict=True)
      self.assertEqual(id(py_obj['x']['y']), id(py_obj))

    with self.subTest('in_list'):
      root = mutable_obj()
      root.a = fns.list([root])
      py_obj = py_conversions.to_py(root)
      self.assertEqual(id(py_obj.a[0]), id(py_obj))
      py_obj = py_conversions.to_py(root, obj_as_dict=True)
      self.assertEqual(id(py_obj['a'][0]), id(py_obj))

  def test_self_reference_dict(self):
    with self.subTest('in_attribute'):
      root = fns.dict().fork_bag()
      root['a'] = fns.obj(b=root)
      py_obj = py_conversions.to_py(root)
      self.assertEqual(id(py_obj['a'].b), id(py_obj))
      py_obj = py_conversions.to_py(root, obj_as_dict=True)
      self.assertEqual(id(py_obj['a']['b']), id(py_obj))

    with self.subTest('in_list'):
      root = fns.dict().fork_bag()
      root['a'] = fns.list()
      root['a'].append(root)
      py_obj = py_conversions.to_py(root)
      self.assertEqual(id(py_obj['a'][0]), id(py_obj))

    with self.subTest('in_dict'):
      root = fns.dict().fork_bag()
      root['a'] = fns.dict({'b': root})
      py_obj = py_conversions.to_py(root)
      self.assertEqual(id(py_obj['a']['b']), id(py_obj))

  def test_self_reference_list_in_dict(self):
    with self.subTest('in_attribute'):
      x = fns.list().fork_bag()
      x.append(fns.obj(a=x))
      py_obj = py_conversions.to_py(x)
      self.assertEqual(id(py_obj[0].a), id(py_obj))
      py_obj = py_conversions.to_py(x, obj_as_dict=True)
      self.assertEqual(id(py_obj[0]['a']), id(py_obj))

    with self.subTest('in_list'):
      x = fns.list().fork_bag()
      x.append(fns.list([x]))
      py_obj = py_conversions.to_py(x)
      self.assertEqual(id(py_obj[0][0]), id(py_obj))

    with self.subTest('in_dict'):
      x = fns.list().fork_bag()
      x.append(fns.dict({'a': x}))
      py_obj = py_conversions.to_py(x)
      self.assertEqual(id(py_obj[0]['a']), id(py_obj))

  def test_multiple_references(self):
    x = mutable_obj()
    x.foo = [1, 2]
    x.bar = x.foo

    expected = _py_types.SimpleNamespace(foo=[1, 2], bar=[1, 2])

    py_obj = py_conversions.to_py(x)

    self.assertEqual(py_obj, expected)
    self.assertEqual(expected, py_obj)

  def test_recursion_beyond_depth(self):
    x = fns.new().with_attr('__qualname__', '<lambda>')
    y = fns.new(x=x).with_attr('__qualname__', '<lambda>')
    py_obj = fns.list([y]).to_py(max_depth=1)

    self.assertEqual(py_obj, [y])

  def test_slice_without_bag(self):
    s = ds([[1, 2], [3, 4, 5]])
    py_obj = py_conversions.to_py(s)
    expected = [[1, 2], [3, 4, 5]]
    self.assertEqual(expected, py_obj)

  def test_does_not_pollute_bag(self):
    root = mutable_obj()
    root.foo = fns.implode(fns.implode(ds([[1, 2], [3, 4, 5]])))
    old_data_repr = repr(root.get_bag())
    py_conversions.to_py(root.foo[:][:])
    self.assertEqual(old_data_repr, repr(root.get_bag()))

  def test_max_depth(self):
    x = fns.obj(
        a=fns.obj(x=fns.obj(y=123)),
        b=fns.list([12, 13]),
        c=fns.dict({14: 15}),
        d=11,
        e=fns.list([[1, 2], [3, 4]]),
        f=fns.new(g=fns.new(h=17)),
    )

    testing.assert_equal(py_conversions.to_py(x, max_depth=0), x)

    res = py_conversions.to_py(x, max_depth=1)
    testing.assert_equal(res.a, x.a)
    testing.assert_equal(res.b, x.b)
    testing.assert_equal(res.c, x.c)
    self.assertEqual(res.d, 11)
    testing.assert_equal(res.e, x.e)
    testing.assert_equal(res.f, x.f)

    res = py_conversions.to_py(x, max_depth=2)
    testing.assert_equal(res.a.x, x.a.x)
    self.assertEqual(res.b, [12, 13])
    self.assertEqual(res.c, {14: 15})
    self.assertEqual(res.d, 11)
    testing.assert_equal(res.e[0], x.e[0])
    testing.assert_equal(res.e[1], x.e[1])
    self.assertEqual(res.f, _py_types.SimpleNamespace(g=x.f.g))
    testing.assert_equal(res.f.g, x.f.g)

    res = py_conversions.to_py(x, max_depth=2, obj_as_dict=True)
    testing.assert_equal(res['a']['x'], x.a.x)
    self.assertEqual(res['b'], [12, 13])
    self.assertEqual(res['c'], {14: 15})
    self.assertEqual(res['d'], 11)
    testing.assert_equal(res['e'][0], x.e[0])
    testing.assert_equal(res['e'][1], x.e[1])
    testing.assert_equal(res['f']['g'], x.f.g)

    res = py_conversions.to_py(x, max_depth=3)
    self.assertEqual(res.f.g, _py_types.SimpleNamespace(h=17))

    self.assertEqual(
        py_conversions.to_py(x, max_depth=3, obj_as_dict=True),
        {
            'a': {'x': {'y': 123}},
            'b': [12, 13],
            'c': {14: 15},
            'd': 11,
            'e': [[1, 2], [3, 4]],
            'f': {'g': {'h': 17}},
        },
    )

    x3 = py_conversions.to_py(x, max_depth=3)
    x_full = py_conversions.to_py(x, max_depth=-1)
    self.assertEqual(x3, x_full)

    x = ds([[1, 2], [3, 4]])
    self.assertEqual(py_conversions.to_py(x, max_depth=0), [[1, 2], [3, 4]])

  def test_max_depth_on_slice(self):
    o1_level2 = fns.obj(z=1)
    o2_level2 = fns.obj(z=2)

    o1_level1 = fns.obj(y=o1_level2)
    o2_level1 = fns.obj(y=o2_level2)

    o1 = fns.obj(x=o1_level1)
    o2 = fns.obj(x=o2_level1)
    x = ds([o1, o2])

    self.assertEqual(py_conversions.to_py(x, max_depth=0), [o1, o2])

    self.assertEqual(
        py_conversions.to_py(x, max_depth=1),
        [
            _py_types.SimpleNamespace(x=o1_level1),
            _py_types.SimpleNamespace(x=o2_level1),
        ],
    )
    self.assertEqual(
        py_conversions.to_py(x, max_depth=2),
        [
            _py_types.SimpleNamespace(x=_py_types.SimpleNamespace(y=o1_level2)),
            _py_types.SimpleNamespace(x=_py_types.SimpleNamespace(y=o2_level2)),
        ],
    )
    self.assertEqual(
        py_conversions.to_py(x, max_depth=3),
        [
            _py_types.SimpleNamespace(
                x=_py_types.SimpleNamespace(y=_py_types.SimpleNamespace(z=1))
            ),
            _py_types.SimpleNamespace(
                x=_py_types.SimpleNamespace(y=_py_types.SimpleNamespace(z=2))
            ),
        ],
    )

  def test_max_depth_nofollow(self):
    nf_ent = kd.nofollow(fns.new(a=1))
    nf_obj = kd.nofollow(fns.obj(a=1))
    for depth in (0, 1, -1):
      self.assertEqual(
          py_conversions.to_py(nf_ent, max_depth=depth), _default_obj()
      )
      self.assertEqual(
          py_conversions.to_py(nf_obj, max_depth=depth), _default_obj()
      )

    root = fns.new(
        nf=kd.nofollow(fns.new(a=1)),
        reg=fns.new(b=2),
    )
    res_depth1 = py_conversions.to_py(root, max_depth=1)
    self.assertEqual(res_depth1.nf, _default_obj())
    testing.assert_equal(res_depth1.reg, root.reg)
    self.assertEqual(
        py_conversions.to_py(root, max_depth=2),
        _default_obj(nf=_default_obj(), reg=_default_obj(b=2)),
    )

    # NoFollow edge at depth 1 alongside a regular edge to the same entity at
    # depth 2: at max_depth=1, the regular holder is kept as a DataItem while
    # the nofollow edge converts to an empty object; at max_depth=2, `shared`
    # is reached as a leaf through `holder.reg` rather than marked visited by
    # the depth-1 nofollow edge.
    bag = object_factories.mutable_bag()
    shared = bag.new(a=bag.new(b=1))
    root_shared = bag.new(
        nf=kd.nofollow(shared),
        holder=bag.new(reg=shared),
    )
    res_shared_d1 = py_conversions.to_py(root_shared, max_depth=1)
    self.assertEqual(res_shared_d1.nf, _default_obj())
    testing.assert_equal(res_shared_d1.holder, root_shared.holder)

    res_shared_d2 = py_conversions.to_py(root_shared, max_depth=2)
    testing.assert_equal(res_shared_d2.nf, kd.nofollow(shared))
    testing.assert_equal(res_shared_d2.holder.reg, kd.nofollow(shared))

  def test_include_missing_attrs(self):
    p = kde.schema.new_schema(
        x=schema_constants.INT32, y=schema_constants.INT32
    ).eval()
    x = ds([fns.new(x=1, y=2, schema=p), fns.new(x=3, schema=p)])
    self.assertEqual(
        py_conversions.to_py(x, obj_as_dict=True, include_missing_attrs=False),
        [{'x': 1, 'y': 2}, {'x': 3}],
    )

    self.assertEqual(
        py_conversions.to_py(x, obj_as_dict=True, include_missing_attrs=True),
        [{'x': 1, 'y': 2}, {'x': 3, 'y': None}],
    )

    self.assertEqual(
        py_conversions.to_py(x, include_missing_attrs=False),
        [_default_obj(x=1, y=2), _default_obj(x=3)],
    )
    self.assertEqual(
        py_conversions.to_py(x, include_missing_attrs=True),
        [_default_obj(x=1, y=2), _default_obj(x=3, y=None)],
    )

    # A present attribute whose custom factory returns None is still included.
    obj_with_empty_dict = fns.obj(a=fns.dict(), b=1)
    self.assertEqual(
        py_conversions.to_py(
            obj_with_empty_dict,
            dict_factory=lambda d: d or None,
            obj_factory=dict,
            include_missing_attrs=False,
        ),
        {'a': None, 'b': 1},
    )

  @parameterized.named_parameters(
      ('int', 5),
      ('int list', [1, 2]),
      ('int two-dimensional list', [[1, 2], [3, 4]]),
      ('float', 1.0),
      ('inf', float('inf')),
      ('true', True),
      ('false', False),
      ('none', None),
      ('string', 'abc'),
      ('bytes', b'abc'),
  )
  def test_primitive_data(self, expected):
    self.assertEqual(py_conversions.to_py(ds(expected)), expected)

  def test_nan(self):
    self.assertTrue(math.isnan(py_conversions.to_py(ds(float('nan')))))

    res = py_conversions.to_py(fns.obj(x=float('nan')))
    self.assertTrue(math.isnan(res.x))

    res = py_conversions.to_py(fns.new(x=float('nan')))
    self.assertTrue(math.isnan(res.x))

    res = py_conversions.to_py(fns.obj(x=float('nan')), obj_as_dict=True)
    self.assertTrue(math.isnan(res['x']))

    res = py_conversions.to_py(fns.list([float('nan')]))
    self.assertTrue(math.isnan(res[0]))

    res = py_conversions.to_py(fns.dict({1: float('nan')}))
    self.assertTrue(math.isnan(res[1]))

  def test_empty_object(self):
    x = fns.obj()
    self.assertEqual(py_conversions.to_py(x), _py_types.SimpleNamespace())
    self.assertEqual(py_conversions.to_py(x, obj_as_dict=True), {})

  def test_empty_entity(self):
    entity = fns.new()
    self.assertEqual(py_conversions.to_py(entity), _py_types.SimpleNamespace())
    self.assertEqual(py_conversions.to_py(entity, obj_as_dict=True), {})

  def test_list_and_dict_without_container_schema_in_bag_fail(self):
    # The bag has the items of the outer list, but it knows nothing about the
    # inner list / dict: neither their content nor that their schemas are
    # list / dict schemas.
    for name, inner in (
        ('a list', fns.list([1, 2, 3])),
        ('a dict', fns.dict({'a': 1})),
    ):
      with self.subTest(name):
        outer = fns.list([inner])
        minimal_bag = (
            outer[:]
            .no_bag()
            .implode(itemid=outer.get_itemid())
            .extract_update()
        )
        x = outer.with_bag(minimal_bag)
        expected_error = (
            f'is {name}, but its schema .* is an entity schema; probably, '
            'the DataBag does not contain the full schema'
        )
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(x)
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(x, obj_as_dict=True)
        with self.assertRaisesRegex(ValueError, expected_error):
          _ = py_conversions.to_py(x, output_class=list[Any])
        # With the full bag, they are converted as usual.
        self.assertEqual(
            py_conversions.to_py(outer), [py_conversions.to_py(inner)]
        )

  def test_obj_as_dict_with_output_class(self):
    x = fns.list([1, 2])
    with self.assertRaisesRegex(
        ValueError,
        'obj_as_dict cannot be used with output_class',
    ):
      _ = py_conversions.to_py(x, obj_as_dict=True, output_class=list[int])

  def test_named_schema(self):
    x = fns.new(x=123, schema='named_schema')
    res = py_conversions.to_py(x)
    self.assertEqual(res, _py_types.SimpleNamespace(x=123))

  def test_itemid(self):
    entity_id = fns.new(x=1).get_itemid()
    obj_id = fns.obj(x=2).get_itemid()
    list_id = fns.list([1, 2]).get_itemid()
    dict_id = fns.dict({'a': 1}).get_itemid()
    schema_id = (
        kde.schema.new_schema(
            value=schema_constants.OBJECT,
            name=schema_constants.STRING,
        )
        .get_itemid()
        .eval()
    )

    with self.subTest('root_item'):
      testing.assert_equal(py_conversions.to_py(entity_id), entity_id.no_bag())
      testing.assert_equal(
          py_conversions.to_py(entity_id, max_depth=0), entity_id.no_bag()
      )
      testing.assert_equal(
          py_conversions.to_py(entity_id.no_bag()), entity_id.no_bag()
      )
      testing.assert_equal(
          py_conversions.to_py(fns.new(x=entity_id).x), entity_id.no_bag()
      )
      testing.assert_equal(py_conversions.to_py(schema_id), schema_id.no_bag())

    with self.subTest('root_slice'):
      root_with_bag = fns.new(
          x=ds([entity_id, obj_id, None], schema_constants.ITEMID)
      ).x
      self.assertEqual(
          py_conversions.to_py(
              ds([entity_id, obj_id, None], schema_constants.ITEMID)
          ),
          [entity_id.no_bag(), obj_id.no_bag(), None],
      )
      self.assertEqual(
          py_conversions.to_py(root_with_bag),
          [entity_id.no_bag(), obj_id.no_bag(), None],
      )
      testing.assert_equal(
          py_conversions.to_py(root_with_bag)[0], entity_id.no_bag()
      )

    with self.subTest('list'):
      self.assertEqual(
          py_conversions.to_py(
              fns.list(
                  [entity_id, obj_id, list_id, dict_id, None],
                  item_schema=schema_constants.ITEMID,
              )
          ),
          [
              entity_id.no_bag(),
              obj_id.no_bag(),
              list_id.no_bag(),
              dict_id.no_bag(),
              None,
          ],
      )

    with self.subTest('dict_value'):
      self.assertEqual(
          py_conversions.to_py(
              fns.dict({1: entity_id}, value_schema=schema_constants.ITEMID)
          ),
          {1: entity_id.no_bag()},
      )

    with self.subTest('attrs'):
      converted_entity = py_conversions.to_py(fns.new(x=entity_id))
      self.assertEqual(converted_entity, _default_obj(x=entity_id.no_bag()))
      testing.assert_equal(converted_entity.x, entity_id.no_bag())
      self.assertEqual(
          py_conversions.to_py(fns.obj(x=entity_id)),
          _default_obj(x=entity_id.no_bag()),
      )
      self.assertEqual(
          py_conversions.to_py(fns.new(x=entity_id), obj_as_dict=True),
          {'x': entity_id.no_bag()},
      )

  def test_same_object_as_itemid_and_entity(self):
    @dataclasses.dataclass
    class Inner:
      x: int

    @dataclasses.dataclass
    class IgnoresItemId:
      b: Inner

    e = fns.new(x=1)
    itemid = e.get_itemid()
    root = fns.obj(a=itemid, b=e)

    converted = py_conversions.to_py(root)
    testing.assert_equal(converted.a, itemid.no_bag())
    self.assertEqual(converted.b, _default_obj(x=1))

    converted_rev = py_conversions.to_py(fns.obj(a=e, b=itemid))
    self.assertEqual(converted_rev.a, _default_obj(x=1))
    testing.assert_equal(converted_rev.b, itemid.no_bag())

    self.assertEqual(
        py_conversions.to_py(root, output_class=IgnoresItemId),
        IgnoresItemId(b=Inner(x=1)),
    )

    # Mixed OBJECT slice where the same attr holds ITEMID, entity, and int.
    mixed = py_conversions.to_py(
        fns.slice([fns.obj(x=itemid), fns.obj(x=e), fns.obj(x=42)])
    )
    testing.assert_equal(mixed[0].x, itemid.no_bag())
    self.assertEqual(mixed[1].x, _default_obj(x=1))
    self.assertEqual(mixed[2].x, 42)

    # Big-allocation OBJECT slice exercising per-item schemas in GetValues.
    bag = object_factories.mutable_bag()
    big_objs = bag.obj(a=ds([1, 2, 3]))
    big_objs.S[0].x = itemid
    big_objs.S[1].x = e
    big_objs.S[2].x = 42
    mixed_big = py_conversions.to_py(big_objs)
    testing.assert_equal(mixed_big[0].x, itemid.no_bag())
    self.assertEqual(mixed_big[1].x, _default_obj(x=1))
    self.assertEqual(mixed_big[2].x, 42)

    # max_depth=1 keeps entity unconverted without colliding with ITEMID.
    root_entity = fns.new(id=itemid, child=e)
    depth1 = py_conversions.to_py(root_entity, max_depth=1)
    testing.assert_equal(depth1.id, itemid.no_bag())
    testing.assert_equal(depth1.child, root_entity.child)

    # Duplicate occurrences of an ITEMID share a single cached DataItem.
    dup = py_conversions.to_py(
        fns.obj(
            a=itemid,
            b=itemid,
            c=fns.list([itemid, itemid], item_schema=schema_constants.ITEMID),
            d=fns.dict(itemid, itemid),
            e=e,
        )
    )
    self.assertIs(dup.a, dup.b)
    self.assertIs(dup.a, dup.c[0])
    self.assertIs(dup.a, dup.c[1])
    key, val = next(iter(dup.d.items()))
    self.assertIs(dup.a, key)
    self.assertIs(dup.a, val)
    self.assertEqual(dup.e, _default_obj(x=1))

  def test_schema_fails(self):
    @dataclasses.dataclass
    class WithX:
      x: Any = None

    s = kde.schema.new_schema(a=schema_constants.INT32).eval()
    for name, x, output_class in (
        ('item', s, A),
        ('slice', ds([s, s]), A),
        ('list_item', fns.list([s]), list[A]),
        ('dict_value', fns.dict({'k': s}), dict[str, A]),
        ('entity_attr', fns.new(x=s), WithX),
        ('object_attr', fns.obj(x=s), WithX),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError, '^schema is not supported in to_py conversion'
        ):
          _ = py_conversions.to_py(x)
        with self.assertRaisesRegex(
            ValueError, '^schema is not supported in to_py conversion'
        ):
          _ = py_conversions.to_py(x, output_class=output_class)

  def test_itemid_with_output_class(self):
    @dataclasses.dataclass
    class HasAnyRef:
      y: int
      ref: Any

    @dataclasses.dataclass
    class HasIntRef:
      ref: int

    @dataclasses.dataclass
    class HasOptionalIntRef:
      ref: int | None

    @dataclasses.dataclass
    class HasObjRef:
      ref: Obj1

    @dataclasses.dataclass
    class HasAnyAndIntRef:
      a: Any
      b: int

    a = fns.new(x=1).get_itemid()
    x = fns.new(y=1, ref=a)
    self.assertEqual(
        py_conversions.to_py(x, output_class=_py_types.SimpleNamespace),
        _py_types.SimpleNamespace(y=1, ref=a.no_bag()),
    )
    self.assertEqual(
        py_conversions.to_py(x, output_class=HasAnyRef),
        HasAnyRef(y=1, ref=a.no_bag()),
    )
    # The ITEMID attribute is filtered out by the output class.
    self.assertEqual(py_conversions.to_py(x, output_class=A), A(y=1))
    self.assertEqual(
        py_conversions.to_py(
            fns.list([a], item_schema=schema_constants.ITEMID),
            output_class=list[Any],
        ),
        [a.no_bag()],
    )
    self.assertEqual(
        py_conversions.to_py(
            fns.list([a], item_schema=schema_constants.ITEMID),
            output_class=tuple[Any, ...],
        ),
        (a.no_bag(),),
    )

    @dataclasses.dataclass
    class Empty:
      pass

    self.assertEqual(
        py_conversions.to_py(
            fns.dict({'ref': a}, value_schema=schema_constants.ITEMID),
            output_class=Empty,
        ),
        Empty(),
    )

    for name, value, output_class in (
        ('root_str', a, str),
        ('root_slice_str', ds([a], schema_constants.ITEMID), str),
        ('root_simplenamespace', a, _py_types.SimpleNamespace),
        (
            'list_int',
            fns.list([a], item_schema=schema_constants.ITEMID),
            list[int],
        ),
        ('dict_key_str', fns.dict(a, 1), dict[str, int]),
        ('dict_value_int', fns.dict('k', a), dict[str, int]),
        ('entity_int_field', fns.new(ref=a), HasIntRef),
        ('entity_obj_field', fns.obj(ref=a), HasObjRef),
        ('dict_to_dataclass_int_field', fns.dict({'ref': a}), HasIntRef),
        (
            'cached_any_then_concrete_int',
            fns.new(a=a, b=a),
            HasAnyAndIntRef,
        ),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError, 'itemid is only supported with Any output type'
        ):
          _ = py_conversions.to_py(value, output_class=output_class)

    with self.assertRaisesRegex(
        ValueError,
        'dict keys must be strings when converting dict to dataclass',
    ):
      _ = py_conversions.to_py(fns.dict(a, 1), output_class=HasIntRef)

    missing_itemid = fns.new(ref=fns.item(None, schema_constants.ITEMID))
    self.assertEqual(
        py_conversions.to_py(missing_itemid, output_class=HasOptionalIntRef),
        HasOptionalIntRef(ref=None),
    )
    with self.assertRaisesRegex(
        ValueError, 'field cannot have missing values: ref'
    ):
      _ = py_conversions.to_py(missing_itemid, output_class=HasIntRef)

  def test_no_bag(self):
    x = fns.list([1, 2]).no_bag()
    testing.assert_equal(py_conversions.to_py(x), x)

  def test_missing(self):
    x = ds(None)
    self.assertIsNone(py_conversions.to_py(x), None)

    x = fns.new(x=1) & None
    self.assertIsNone(py_conversions.to_py(x), None)

    x = fns.obj(x=1) & None
    self.assertIsNone(py_conversions.to_py(x), None)

    x = fns.list([1, 2, 3]) & None
    self.assertIsNone(py_conversions.to_py(x), None)

    x = fns.dict({1: 2}) & None
    self.assertIsNone(py_conversions.to_py(x), None)

    x = fns.new(x=1).get_itemid() & None
    self.assertIsNone(py_conversions.to_py(x), None)

  def test_schema_not_supported(self):
    schema = kde.schema.new_schema(a=schema_constants.STRING).eval()
    with self.assertRaisesRegex(
        ValueError,
        'schema is not supported',
    ):
      _ = schema.to_py()

    with self.assertRaisesRegex(
        ValueError,
        'schema is not supported',
    ):
      _ = ds([schema]).to_py()

    with self.assertRaisesRegex(
        ValueError,
        'schema is not supported',
    ):
      _ = fns.list([schema]).to_py()

    with self.assertRaisesRegex(
        ValueError,
        'schema is not supported',
    ):
      _ = fns.dict({1: schema}).to_py()

    with self.assertRaisesRegex(
        ValueError,
        'schema is not supported',
    ):
      _ = fns.new(a=schema).to_py()

  def test_same_object_different_schemas(self):
    x = fns.new(a=1)
    s2 = kde.schema.new_schema(a=schema_constants.INT32).eval()
    root = fns.new(x1=x, x2=kd.schema.unsafe_with_schema(x, s2))
    with self.assertRaisesRegex(
        ValueError,
        'multiple schemas found for object',
    ):
      _ = py_conversions.to_py(root)

  def test_sorted_attributes_repr(self):
    obj = fns.obj(j=9, i=8, h=7, g=6, f=5, e=4, d=3, c=2, b=1, a=0)
    entity = fns.new(j=9, i=8, h=7, g=6, f=5, e=4, d=3, c=2, b=1, a=0)
    dct = fns.dict({
        'j': 9,
        'i': 8,
        'h': 7,
        'g': 6,
        'f': 5,
        'e': 4,
        'd': 3,
        'c': 2,
        'b': 1,
        'a': 0,
    })
    expected_repr = (
        'namespace(a=0, b=1, c=2, d=3, e=4, f=5, g=6, h=7, i=8, j=9)'
    )
    self.assertEqual(repr(py_conversions.to_py(obj)), expected_repr)
    self.assertEqual(repr(py_conversions.to_py(entity)), expected_repr)
    for x in (obj, entity, dct):
      self.assertEqual(
          repr(py_conversions.to_py(x, output_class=_py_types.SimpleNamespace)),
          expected_repr,
      )

  def test_missing_import(self):
    x = fns.obj(a=1, b='x')
    saved_module = sys.modules.pop(
        'koladata.base.py_conversions.dataclasses_util'
    )
    try:
      with self.assertRaisesRegex(
          ValueError,
          'could not import module'
          ' koladata.base.py_conversions.dataclasses_util',
      ):
        _ = py_conversions.to_py(x, output_class=Obj1)
    finally:
      sys.modules['koladata.base.py_conversions.dataclasses_util'] = (
          saved_module
      )
    self.assertEqual(
        py_conversions.to_py(x, output_class=Obj1), Obj1(a=1, b='x')
    )

  def test_to_py_as_data_item_metadata(self):
    bag = object_factories.mutable_bag()
    doc_schema = bag.named_schema('Doc', url=schema_constants.STRING)
    ref_schema = bag.uu_schema(
        seed='__test_ref__',
        _target=kd.nofollow_schema(doc_schema),
    )
    bag.merge_inplace(kd.metadata(ref_schema, __to_py_as_data_item__=True))

    d0 = bag.new(schema=doc_schema, url='https://a')
    d1 = bag.new(schema=doc_schema, url='https://b')
    r0 = bag.new(schema=ref_schema, _target=kd.nofollow(d0))
    r1 = bag.new(schema=ref_schema, _target=kd.nofollow(d1))

    root = bag.new(
        docs=bag.list([d0, d1]),
        typed_ref=r0,
        obj_list=bag.list(
            [r0, r1, r0, 'tag'], item_schema=schema_constants.OBJECT
        ),
        obj_dict=bag.dict(
            ds(['first']),
            ds([kd.to_object(r0)], schema=schema_constants.OBJECT),
            key_schema=schema_constants.OBJECT,
            value_schema=schema_constants.OBJECT,
        ),
    )

    tree = py_conversions.to_pytree(root, max_depth=-1)
    self.assertEqual(tree['docs'], [{'url': 'https://a'}, {'url': 'https://b'}])
    testing.assert_equal(tree['typed_ref'], r0)
    testing.assert_equal(tree['obj_list'][0], r0)
    testing.assert_equal(tree['obj_list'][1], r1)
    self.assertIs(tree['obj_list'][0], tree['obj_list'][2])
    self.assertEqual(tree['obj_list'][3], 'tag')
    self.assertIs(tree['typed_ref'], tree['obj_dict']['first'])

    # SimpleNamespace mode (`obj_as_dict=False`) keeps flagged items as
    # DataItems as well.
    ns = py_conversions.to_py(root, max_depth=-1)
    testing.assert_equal(ns.typed_ref, r0)
    self.assertIs(ns.typed_ref, ns.obj_list[0])
    self.assertIs(ns.typed_ref, ns.obj_dict['first'])

    # Works with output_class when the same leaf item is reached via both a
    # concretely typed field and an Any container, in either traversal order.
    @dataclasses.dataclass
    class RowTypedFirst:
      a_typed_ref: data_slice.DataSlice
      z_obj_list: list[Any]

    @dataclasses.dataclass
    class RowObjFirst:
      a_obj_list: list[Any]
      z_typed_ref: data_slice.DataSlice

    root_typed_first = bag.new(
        a_typed_ref=r0,
        z_obj_list=bag.list([r0, r1], item_schema=schema_constants.OBJECT),
    )
    row_tf = py_conversions.to_py(
        root_typed_first, max_depth=-1, output_class=RowTypedFirst
    )
    testing.assert_equal(row_tf.a_typed_ref, r0)
    self.assertIs(row_tf.a_typed_ref, row_tf.z_obj_list[0])

    root_obj_first = bag.new(
        a_obj_list=bag.list([r0, r1], item_schema=schema_constants.OBJECT),
        z_typed_ref=r0,
    )
    row_of = py_conversions.to_py(
        root_obj_first, max_depth=-1, output_class=RowObjFirst
    )
    testing.assert_equal(row_of.z_typed_ref, r0)
    self.assertIs(row_of.z_typed_ref, row_of.a_obj_list[0])

    # Same flagged item reached via two OBJECT containers with different
    # element annotations.
    @dataclasses.dataclass
    class RowTwoObjLists:
      a_typed_list: list[data_slice.DataSlice]
      z_any_list: list[Any]

    root_two_obj_lists = bag.new(
        a_typed_list=bag.list([r0], item_schema=schema_constants.OBJECT),
        z_any_list=bag.list([r0], item_schema=schema_constants.OBJECT),
    )
    row_tol = py_conversions.to_py(
        root_two_obj_lists, max_depth=-1, output_class=RowTwoObjLists
    )
    testing.assert_equal(row_tol.a_typed_list[0], r0)
    self.assertIs(row_tol.a_typed_list[0], row_tol.z_any_list[0])

  def test_to_py_as_data_item_list_and_dict_schemas(self):
    bag = object_factories.mutable_bag()
    flagged_list_schema = bag.list_schema(schema_constants.INT32)
    flagged_dict_schema = bag.dict_schema(
        schema_constants.STRING, schema_constants.INT32
    )
    bag.merge_inplace(
        kd.metadata(flagged_list_schema, __to_py_as_data_item__=True)
    )
    bag.merge_inplace(
        kd.metadata(flagged_dict_schema, __to_py_as_data_item__=True)
    )

    lst = bag.list([1, 2], schema=flagged_list_schema)
    dct = bag.dict({'k': 10}, schema=flagged_dict_schema)
    root = bag.new(
        typed_list=lst,
        typed_dict=dct,
        obj_list=bag.list([lst, dct], item_schema=schema_constants.OBJECT),
    )

    for obj_as_dict in (False, True):
      with self.subTest(obj_as_dict=obj_as_dict):
        res = py_conversions.to_py(root, max_depth=-1, obj_as_dict=obj_as_dict)
        typed_list = res['typed_list'] if obj_as_dict else res.typed_list
        typed_dict = res['typed_dict'] if obj_as_dict else res.typed_dict
        obj_list = res['obj_list'] if obj_as_dict else res.obj_list

        testing.assert_equal(typed_list, lst)
        testing.assert_equal(typed_dict, dct)
        self.assertIs(typed_list, obj_list[0])
        self.assertIs(typed_dict, obj_list[1])

  def test_to_py_as_data_item_implicit_schema_ignored(self):
    bag = object_factories.mutable_bag()
    o = bag.obj(a=1)
    bag.merge_inplace(
        kd.metadata(o.get_obj_schema(), __to_py_as_data_item__=True)
    )
    self.assertEqual(py_conversions.to_pytree(o, max_depth=-1), {'a': 1})
    self.assertEqual(
        py_conversions.to_pytree(bag.new(x=o), max_depth=-1), {'x': {'a': 1}}
    )

    # Big-allocation implicit schemas are also ignored.
    objs = bag.obj(a=ds([10, 20]))
    bag.merge_inplace(
        kd.metadata(objs.S[0].get_obj_schema(), __to_py_as_data_item__=True)
    )
    self.assertEqual(
        py_conversions.to_pytree(objs, max_depth=-1), [{'a': 10}, {'a': 20}]
    )

  def test_to_py_as_data_item_root_and_non_true_metadata(self):
    bag = object_factories.mutable_bag()
    flagged_schema = bag.named_schema('Flagged', a=schema_constants.INT32)
    bag.merge_inplace(kd.metadata(flagged_schema, __to_py_as_data_item__=True))

    x0 = bag.new(schema=flagged_schema, a=1)
    x1 = bag.new(schema=flagged_schema, a=2)

    # 0D root (with and without output_class) and 1D slice root.
    testing.assert_equal(py_conversions.to_py(x0, max_depth=-1), x0)
    testing.assert_equal(
        py_conversions.to_py(
            x0, max_depth=-1, output_class=data_slice.DataSlice
        ),
        x0,
    )

    res1 = py_conversions.to_py(ds([x0, x1]), max_depth=-1)
    self.assertLen(res1, 2)
    testing.assert_equal(res1[0], x0)
    testing.assert_equal(res1[1], x1)

    obj_slice = ds(
        [kd.to_object(x0), kd.to_object(x1)],
        schema=schema_constants.OBJECT,
    )
    res1_obj = py_conversions.to_py(obj_slice, max_depth=-1)
    self.assertLen(res1_obj, 2)
    testing.assert_equal(res1_obj[0], x0.with_bag(obj_slice.get_bag()))
    testing.assert_equal(res1_obj[1], x1.with_bag(obj_slice.get_bag()))

    # False, non-bool, and unrelated metadata values convert normally.
    for meta in (
        {'__to_py_as_data_item__': False},
        {'__to_py_as_data_item__': 1},
        {'__to_py_as_data_item__': 'true'},
        {'other_attr': 123},
    ):
      with self.subTest(meta=meta):
        s = bag.new_schema(a=schema_constants.INT32)
        bag.merge_inplace(kd.metadata(s, **meta))
        item = bag.new(schema=s, a=7)
        self.assertEqual(py_conversions.to_pytree(item, max_depth=-1), {'a': 7})

  def test_to_py_as_data_item_schema_conflict(self):
    bag = object_factories.mutable_bag()
    s_flagged = bag.named_schema('Flagged', a=schema_constants.INT32)
    s_regular = bag.named_schema('Regular', a=schema_constants.INT32)
    s_flagged_alt = bag.named_schema('FlaggedAlt', a=schema_constants.INT32)
    bag.merge_inplace(kd.metadata(s_flagged, __to_py_as_data_item__=True))
    bag.merge_inplace(kd.metadata(s_flagged_alt, __to_py_as_data_item__=True))

    ent = bag.new(schema=s_flagged, a=1)
    ent_regular = kd.schema.unsafe_with_schema(ent, s_regular)
    obj_ent = bag.new(schema=s_regular, a=2)

    @dataclasses.dataclass
    class RegularDc:
      a: int

    @dataclasses.dataclass
    class ConflictRoot:
      a_regular: RegularDc
      z_flagged: Any

    @dataclasses.dataclass
    class ConflictObjRoot:
      a_regular: RegularDc
      z_obj: list[RegularDc]

    # Flagged first, then unflagged with nested ObjectId child under
    # output_class (caught before traversing children).
    nested_child = bag.new(x=1)
    s_flagged_nested = bag.named_schema(
        'FlaggedNested', child=nested_child.get_schema()
    )
    s_regular_nested = bag.named_schema(
        'RegularNested', child=nested_child.get_schema()
    )
    bag.merge_inplace(
        kd.metadata(s_flagged_nested, __to_py_as_data_item__=True)
    )
    ent_nested = bag.new(schema=s_flagged_nested, child=nested_child)

    @dataclasses.dataclass
    class ChildDc:
      x: int

    @dataclasses.dataclass
    class NestedDc:
      child: ChildDc

    @dataclasses.dataclass
    class ConflictNestedRoot:
      a_flagged: Any
      z_regular: NestedDc

    # Unflagged list/dict with concrete output_class first, then same object
    # via OBJECT whose __schema__ is flagged (caught in VisitList / VisitDict).
    l_flagged = bag.list_schema(schema_constants.INT32)
    l_regular = bag.new_schema(__items__=schema_constants.INT32)
    bag.merge_inplace(kd.metadata(l_flagged, __to_py_as_data_item__=True))
    lst = bag.list([1, 2], schema=l_flagged)

    @dataclasses.dataclass
    class ConflictListObjRoot:
      a_regular: list  # pylint: disable=g-bare-generic
      z_obj: list[list]  # pylint: disable=g-bare-generic

    d_flagged = bag.dict_schema(schema_constants.STRING, schema_constants.INT32)
    d_regular = bag.new_schema(
        __keys__=schema_constants.STRING, __values__=schema_constants.INT32
    )
    bag.merge_inplace(kd.metadata(d_flagged, __to_py_as_data_item__=True))
    dct = bag.dict({'k': 1}, schema=d_flagged)

    @dataclasses.dataclass
    class ConflictDictObjRoot:
      a_regular: dict  # pylint: disable=g-bare-generic
      z_obj: list[dict]  # pylint: disable=g-bare-generic

    root_r_then_f = bag.new(a_regular=ent_regular, z_flagged=ent)
    cases = (
        ('f_then_r', bag.new(a_flagged=ent, z_regular=ent_regular), None),
        ('r_then_f', root_r_then_f, None),
        ('r_then_f_output_class', root_r_then_f, ConflictRoot),
        (
            'r_then_obj_f',
            bag.new(
                a_regular=ent_regular,
                z_obj=bag.list([ent], item_schema=schema_constants.OBJECT),
            ),
            ConflictObjRoot,
        ),
        (
            'obj_conflict',
            bag.new(
                a_flagged=kd.schema.unsafe_with_schema(obj_ent, s_flagged),
                z_obj=bag.list([obj_ent], item_schema=schema_constants.OBJECT),
            ),
            None,
        ),
        (
            'two_flagged',
            bag.new(
                a_flagged=ent,
                z_flagged_alt=kd.schema.unsafe_with_schema(ent, s_flagged_alt),
            ),
            None,
        ),
        (
            'f_then_r_nested',
            bag.new(
                a_flagged=ent_nested,
                z_regular=kd.schema.unsafe_with_schema(
                    ent_nested, s_regular_nested
                ),
            ),
            ConflictNestedRoot,
        ),
        (
            'list_obj_conflict',
            bag.new(
                a_regular=kd.schema.unsafe_with_schema(lst, l_regular),
                z_obj=bag.list([lst], item_schema=schema_constants.OBJECT),
            ),
            ConflictListObjRoot,
        ),
        (
            'dict_obj_conflict',
            bag.new(
                a_regular=kd.schema.unsafe_with_schema(dct, d_regular),
                z_obj=bag.list([dct], item_schema=schema_constants.OBJECT),
            ),
            ConflictDictObjRoot,
        ),
    )
    for name, root, output_class in cases:
      with self.subTest(case=name):
        with self.assertRaisesRegex(
            ValueError, 'multiple schemas found for object'
        ):
          if output_class is None:
            _ = py_conversions.to_pytree(root, max_depth=-1)
          else:
            _ = py_conversions.to_py(
                root, max_depth=-1, output_class=output_class
            )

    # Flagged entity also reached via an ITEMID-typed field converts both
    # without colliding.
    root_itemid = bag.new(a_flagged=ent, z_itemid=ent.get_itemid())
    res_itemid = py_conversions.to_pytree(root_itemid, max_depth=-1)
    testing.assert_equal(res_itemid['a_flagged'], ent)
    testing.assert_equal(res_itemid['z_itemid'], ent.get_itemid().no_bag())

  def test_to_py_as_data_item_max_depth(self):
    bag = object_factories.mutable_bag()
    flagged_schema = bag.named_schema('Flagged', a=schema_constants.INT32)
    bag.merge_inplace(kd.metadata(flagged_schema, __to_py_as_data_item__=True))

    flagged_item = bag.new(schema=flagged_schema, a=1)
    root = bag.new(flagged=flagged_item, regular=bag.new(b=2))

    # At max_depth=2, `flagged` (depth 1) is kept as a DataItem with its bag,
    # while `regular` is converted normally.
    res = py_conversions.to_pytree(root, max_depth=2)
    testing.assert_equal(res['flagged'], flagged_item)
    self.assertEqual(res['regular'], {'b': 2})

  def test_dict_factory_class_and_callable(self):
    d = fns.dict({'outer': fns.dict({1: 'a', 2: 'b'})})
    res = py_conversions.to_py(d, dict_factory=collections.OrderedDict)
    self.assertIs(type(res), collections.OrderedDict)
    self.assertIs(type(res['outer']), collections.OrderedDict)
    self.assertEqual(res, {'outer': {1: 'a', 2: 'b'}})

    res_empty = py_conversions.to_py(
        fns.dict(), dict_factory=collections.OrderedDict
    )
    self.assertIs(type(res_empty), collections.OrderedDict)
    self.assertEqual(res_empty, {})

    # One-phase custom callable.
    simple = fns.dict({'a': 1, 'b': 2})
    self.assertEqual(
        py_conversions.to_py(simple, dict_factory=lambda x: set(x.items())),
        {('a', 1), ('b', 2)},
    )

    # Errors from dict_factory are propagated.
    ns_factory = lambda x: _py_types.SimpleNamespace(**x)
    self.assertEqual(
        py_conversions.to_py(simple, dict_factory=ns_factory),
        _py_types.SimpleNamespace(a=1, b=2),
    )
    with self.assertRaisesRegex(TypeError, 'keywords must be strings'):
      _ = py_conversions.to_py(fns.dict({1: 'a'}), dict_factory=ns_factory)

  def test_dict_factory_self_reference(self):
    root = fns.dict().fork_bag()
    root['self'] = root

    with self.subTest('dict'):
      res = py_conversions.to_py(root, dict_factory=dict)
      self.assertIs(type(res), dict)
      self.assertIs(res['self'], res)

    for name, factory in [
        ('custom_class', collections.OrderedDict),
        ('callable', lambda x: {**x}),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError,
            'circular reference is not supported when converting to an '
            r'immutable type \(such as tuple\), a type with a custom __new__ '
            'or metaclass __call__, or a custom dict_factory/obj_factory',
        ):
          _ = py_conversions.to_py(root, dict_factory=factory)

  def test_obj_factory_class(self):
    root = fns.obj(
        entity=fns.new(x=1, y='abc', empty=fns.new()),
        empty_obj=fns.obj(),
        **{'a.b': 1, '(ext)': fns.obj(c=2)},
    )
    res = py_conversions.to_py(root, max_depth=-1, obj_factory=_CustomObj)
    self.assertEqual(
        res,
        _CustomObj(
            entity=_CustomObj(x=1, y='abc', empty=_CustomObj()),
            empty_obj=_CustomObj(),
            **{'a.b': 1, '(ext)': _CustomObj(c=2)},
        ),
    )

  def test_obj_factory_custom_new_and_callable(self):
    point_cls = collections.namedtuple('Point', ['x', 'y'])
    obj = fns.obj(x=3, y=4)
    res_nt = py_conversions.to_py(obj, obj_factory=point_cls)
    self.assertEqual(res_nt, point_cls(x=3, y=4))

    res_fn = py_conversions.to_py(
        obj, obj_factory=lambda **kw: tuple(sorted(kw.items()))
    )
    self.assertEqual(res_fn, (('x', 3), ('y', 4)))

  def test_obj_factory_self_reference(self):
    root = mutable_obj()
    root.x = fns.obj()
    root.x.y = root
    root.lst = fns.list([root])
    root.dct = fns.dict({'self': root})

    with self.subTest('simple_namespace'):
      res = py_conversions.to_py(
          root, max_depth=-1, obj_factory=_py_types.SimpleNamespace
      )
      self.assertIs(type(res), _py_types.SimpleNamespace)
      self.assertIs(res.x.y, res)
      self.assertIs(res.lst[0], res)
      self.assertIs(res.dct['self'], res)

    with self.subTest('dict'):
      res = py_conversions.to_py(root, max_depth=-1, obj_factory=dict)
      self.assertIs(type(res), dict)
      self.assertIs(res['x']['y'], res)
      self.assertIs(res['lst'][0], res)
      self.assertIs(res['dct']['self'], res)

    for name, factory in [
        ('custom_class', _CustomObj),
        (
            'callable',
            lambda **kw: _py_types.SimpleNamespace(**kw),  # pylint: disable=unnecessary-lambda
        ),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError,
            'circular reference is not supported when converting to an '
            r'immutable type \(such as tuple\), a type with a custom __new__ '
            'or metaclass __call__, or a custom dict_factory/obj_factory',
        ):
          _ = py_conversions.to_py(root, max_depth=-1, obj_factory=factory)

  def test_both_dict_and_obj_factory(self):
    x = fns.obj(obj_attr=fns.obj(a=1), dict_attr=fns.dict({'k': 'v'}))
    res = x.to_py(
        dict_factory=collections.OrderedDict,
        obj_factory=_CustomObj,
    )
    self.assertIs(type(res.dict_attr), collections.OrderedDict)
    self.assertEqual(
        res,
        _CustomObj(
            obj_attr=_CustomObj(a=1),
            dict_attr=collections.OrderedDict({'k': 'v'}),
        ),
    )

  def test_factories_with_output_class(self):
    @dataclasses.dataclass
    class Container:
      typed_obj: A
      typed_dict: dict[str, int]
      any_dict: Any
      any_obj: Any

    c = fns.new(
        typed_obj=fns.new(y=1),
        typed_dict=fns.dict({'a': 1}),
        any_dict=fns.dict({'k': 2}),
        any_obj=fns.new(x=10),
    )
    res = py_conversions.to_py(
        c,
        output_class=Container,
        dict_factory=collections.OrderedDict,
        obj_factory=_CustomObj,
    )
    self.assertEqual(
        res,
        Container(
            typed_obj=A(y=1),
            typed_dict={'a': 1},
            any_dict=collections.OrderedDict({'k': 2}),
            any_obj=_CustomObj(x=10),
        ),
    )
    self.assertIs(type(res.typed_dict), dict)
    self.assertIs(type(res.any_dict), collections.OrderedDict)

  @parameterized.parameters(
      (
          dict(obj_as_dict=True, obj_factory=_py_types.SimpleNamespace),
          ValueError,
          'cannot pass both obj_as_dict and obj_factory',
      ),
      (
          dict(obj_as_dict='false'),
          TypeError,
          'expecting obj_as_dict to be a bool, got str',
      ),
      (
          dict(dict_factory=123),
          TypeError,
          'expecting dict_factory to be callable, got int',
      ),
      (
          dict(obj_factory='not_callable'),
          TypeError,
          'expecting obj_factory to be callable, got str',
      ),
  )
  def test_factory_arg_errors(self, kwargs, exc_type, message_regex):
    x = fns.obj(x=1)
    with self.assertRaisesRegex(exc_type, message_regex):
      _ = py_conversions.to_py(x, **kwargs)


class ToPytreeTest(absltest.TestCase):

  def test_simple(self):
    x = fns.obj(a=fns.obj(a=1), b=fns.list([1, 2, 3]), c=fns.dict({1: 2}))
    self.assertEqual(
        py_conversions.to_pytree(x),
        {'a': {'a': 1}, 'b': [1, 2, 3], 'c': {1: 2}},
    )
    # Check that the attribute order is alphabetical.
    self.assertEqual(list(py_conversions.to_pytree(x).keys()), ['a', 'b', 'c'])

    p = kde.schema.new_schema(
        x=schema_constants.INT32, y=schema_constants.INT32
    ).eval()
    self.assertEqual(
        ds([fns.new(x=1, y=2, schema=p), fns.new(x=3, schema=p)]).to_pytree(
            include_missing_attrs=False
        ),
        [{'x': 1, 'y': 2}, {'x': 3}],
    )


if __name__ == '__main__':
  absltest.main()
