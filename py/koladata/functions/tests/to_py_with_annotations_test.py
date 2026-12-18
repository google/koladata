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

# Tests for to_py with output_class when __future__.annotations are imported.

from __future__ import annotations  # this is needed for the purpose
# of this test.
import collections
import dataclasses
import types as _py_types
from typing import Any, Optional, TypeVar
from absl.testing import absltest
from koladata.functions import functions as fns
from koladata.functions import object_factories
from koladata.functions import py_conversions
from koladata.operators import kde_operators

kde = kde_operators.kde


def mutable_obj():
  return object_factories.mutable_bag().obj()


@dataclasses.dataclass(frozen=True)
class Obj1:
  a: int = 123
  b: str = 'abc'


@dataclasses.dataclass
class RecursiveObj:
  a: int = 123
  b: RecursiveObj | None = None
  c: list[RecursiveObj] = dataclasses.field(default_factory=list)
  d: dict[str, RecursiveObj] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class Recursive:
  itself: Recursive | None = None


@dataclasses.dataclass
class NodeWithTuple:
  children: tuple[NodeWithTuple, ...] = ()


@dataclasses.dataclass
class NodeWithOrderedDict:
  d: collections.OrderedDict[str, NodeWithOrderedDict] = dataclasses.field(
      default_factory=collections.OrderedDict
  )


@dataclasses.dataclass
class RecursiveWithCustomNew:
  itself: RecursiveWithCustomNew | None = None

  def __new__(cls, *args, **kwargs):
    del args, kwargs
    return super().__new__(cls)


class _CustomCallMeta(type):

  def __call__(cls, *args, **kwargs):
    return super().__call__(*args, **kwargs)


@dataclasses.dataclass
class RecursiveWithCustomMeta(metaclass=_CustomCallMeta):
  itself: RecursiveWithCustomMeta | None = None


class ToPyWithAnnotationsTest(absltest.TestCase):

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

  def test_output_class_unsupported_type(self):
    class Obj:
      a: Obj1

    with self.assertRaisesRegex(
        ValueError,
        'value is an entity or a dict, but requested output class is Obj; '
        'expected a dataclass, SimpleNamespace or a dict class',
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
        c=_py_types.SimpleNamespace(
            d=2, e='y', f=_py_types.SimpleNamespace(g=3, h='z')
        ),
    )
    converted = py_conversions.to_py(
        root, max_depth=5, output_class=output_obj.__class__
    )
    self.assertEqual(converted, output_obj)

  def test_recursive_obj_no_output_class(self):
    obj = fns.new(a=123, c=fns.list(), d=fns.dict()).fork_bag()
    obj.b = obj
    obj.c.append(obj)
    obj.d['a'] = obj
    converted = py_conversions.to_py(obj, max_depth=-1)

    self.assertEqual(converted.a, 123)
    self.assertIs(converted, converted.b)
    self.assertIs(converted, converted.c[0])
    self.assertIs(converted, converted.d['a'])

  def test_recursive_obj_with_output_class_simple_namespace_fails(self):
    obj = fns.new(a=123, c=fns.list(), d=fns.dict()).fork_bag()
    obj.b = obj
    obj.c.append(obj)
    obj.d['a'] = obj

    # The root is converted to SimpleNamespace, but it is also reached as an
    # untyped attribute of itself.
    with self.assertRaisesRegex(
        ValueError, 'same object is reached with different classes'
    ):
      _ = py_conversions.to_py(
          obj, max_depth=-1, output_class=_py_types.SimpleNamespace
      )

    with self.assertRaisesRegex(
        ValueError, 'same object is reached with different classes'
    ):
      _ = py_conversions.to_py(
          obj.b, max_depth=-1, output_class=_py_types.SimpleNamespace
      )

  def test_output_class_with_recursive_obj(self):
    x = fns.new().fork_bag()
    x.itself = x

    converted = py_conversions.to_py(x, max_depth=-1, output_class=Recursive)
    self.assertIsInstance(converted, Recursive)
    self.assertIs(converted.itself, converted)

    obj = fns.new(a=123, c=fns.list(), d=fns.dict()).fork_bag()
    obj.b = obj
    obj.c.append(obj)
    obj.d['a'] = obj

    converted_obj = py_conversions.to_py(
        obj, max_depth=-1, output_class=RecursiveObj
    )
    self.assertIsInstance(converted_obj, RecursiveObj)
    self.assertEqual(converted_obj.a, 123)
    self.assertIs(converted_obj.b, converted_obj)
    self.assertIs(converted_obj.c[0], converted_obj)
    self.assertIs(converted_obj.d['a'], converted_obj)

    # list[RecursiveObj] itself is the cycle back-edge (exercises two-phase
    # allocation of a typed list).
    children = fns.list().fork_bag()
    children.append(fns.new(c=children))
    res_list_back_edge = py_conversions.to_py(
        fns.new(c=children), output_class=RecursiveObj
    )
    self.assertIsInstance(res_list_back_edge, RecursiveObj)
    self.assertIs(type(res_list_back_edge.c), list)
    self.assertIs(res_list_back_edge.c[0].c, res_list_back_edge.c)

  def test_output_class_with_recursive_tuple(self):
    node = fns.new(children=fns.list()).fork_bag()
    node.children.append(node)
    res = py_conversions.to_py(node, output_class=NodeWithTuple)
    self.assertIsInstance(res, NodeWithTuple)
    self.assertIs(type(res.children), tuple)
    self.assertIs(res.children[0], res)

  def test_output_class_tuple_referenced_from_its_item_fails(self):
    # A tuple cannot be created before its items, so an item cannot reference
    # it.
    children = fns.list().fork_bag()
    children.append(fns.new(children=children))
    root = fns.new(children=children)
    with self.assertRaisesRegex(
        ValueError,
        'circular reference is not supported when converting to an immutable '
        'type',
    ):
      _ = py_conversions.to_py(root, output_class=NodeWithTuple)

  def test_output_class_with_custom_new_referencing_itself_fails(self):
    # An instance of a class with a custom `__new__` cannot be created before
    # its attributes are converted, so they cannot reference it.
    x = fns.new().fork_bag()
    x.itself = x
    with self.assertRaisesRegex(
        ValueError,
        'circular reference is not supported when converting to an immutable '
        r'type \(such as tuple\) or a type with a custom __new__ or metaclass '
        '__call__',
    ):
      _ = py_conversions.to_py(x, output_class=RecursiveWithCustomNew)
    # Without a cycle, the class is supported.
    res = py_conversions.to_py(
        fns.new(itself=fns.new()), output_class=RecursiveWithCustomNew
    )
    self.assertEqual(
        res, RecursiveWithCustomNew(itself=RecursiveWithCustomNew())
    )

  def test_output_class_with_custom_metaclass_call_referencing_itself_fails(
      self,
  ):
    x = fns.new().fork_bag()
    x.itself = x
    with self.assertRaisesRegex(
        ValueError,
        'circular reference is not supported when converting to an immutable '
        r'type \(such as tuple\) or a type with a custom __new__ or metaclass '
        '__call__',
    ):
      _ = py_conversions.to_py(x, output_class=RecursiveWithCustomMeta)
    res = py_conversions.to_py(
        fns.new(itself=fns.new()), output_class=RecursiveWithCustomMeta
    )
    self.assertEqual(
        res, RecursiveWithCustomMeta(itself=RecursiveWithCustomMeta())
    )

  def test_output_class_with_recursive_dict_subclass(self):
    node = fns.new(d=fns.dict()).fork_bag()
    node.d['node'] = node
    res = py_conversions.to_py(node, output_class=NodeWithOrderedDict)
    self.assertIsInstance(res, NodeWithOrderedDict)
    self.assertIs(type(res.d), collections.OrderedDict)
    self.assertIs(res.d['node'], res)

    # OrderedDict itself is the cycle back-edge (exercises two-phase allocation
    # of the dict subclass).
    d = fns.dict().fork_bag()
    d['node'] = fns.new(d=d)
    res_back_edge = py_conversions.to_py(
        fns.new(d=d), output_class=NodeWithOrderedDict
    )
    self.assertIsInstance(res_back_edge, NodeWithOrderedDict)
    self.assertIs(type(res_back_edge.d), collections.OrderedDict)
    self.assertIs(res_back_edge.d['node'].d, res_back_edge.d)

  def test_output_class_with_recursive_any_field(self):
    @dataclasses.dataclass
    class Wrapper:
      x: Any

    inner = fns.new(items=fns.list(), mapping=fns.dict()).fork_bag()
    inner.itself = inner
    inner.items.append(inner.items)
    inner.mapping['self'] = inner.mapping

    res = py_conversions.to_py(fns.new(x=inner), output_class=Wrapper)
    self.assertIsInstance(res, Wrapper)
    self.assertIs(res.x.itself, res.x)
    self.assertIs(res.x.items[0], res.x.items)
    self.assertIs(res.x.mapping['self'], res.x.mapping)

  def test_output_class_to_dict_subclass(self):
    init_args = []
    k_t = TypeVar('k_t')
    v_t = TypeVar('v_t')

    class RecordingDict(dict[k_t, v_t]):

      def __init__(self, *args, **kwargs):
        init_args.append((args, kwargs))
        super().__init__(*args, **kwargs)

    res = py_conversions.to_py(
        fns.new(a=1, b='x'), output_class=RecordingDict[str, Any]
    )
    self.assertIs(type(res), RecordingDict)
    self.assertEqual(res, {'a': 1, 'b': 'x'})
    self.assertEqual(init_args, [(({'a': 1, 'b': 'x'},), {})])

    init_args.clear()
    res = py_conversions.to_py(
        fns.dict({1: 'x', 'b': 2}), output_class=RecordingDict[Any, Any]
    )
    self.assertIs(type(res), RecordingDict)
    self.assertEqual(res, {1: 'x', 'b': 2})
    self.assertEqual(init_args, [(({1: 'x', 'b': 2},), {})])

  def test_output_class_mixed_list_and_non_list(self):
    @dataclasses.dataclass
    class TwoLists:
      a: list[int]
      b: list[int]

    # Non-list before list sharing the same `list[int]` target class.
    with self.assertRaisesRegex(
        ValueError,
        r'value is a dict, but requested output class is list\[int\]',
    ):
      _ = py_conversions.to_py(
          fns.new(a=fns.dict({'k': 1}), b=fns.list([1])),
          output_class=TwoLists,
      )

    # List before non-list sharing the same `list[int]` target class.
    with self.assertRaisesRegex(
        ValueError,
        r'value is a dict, but requested output class is list\[int\]',
    ):
      _ = py_conversions.to_py(
          fns.new(a=fns.list([1]), b=fns.dict({'k': 1})),
          output_class=TwoLists,
      )

  def test_max_depth_ignored_with_output_class(self):
    x = fns.new(a=fns.new(b=fns.new(c=1)))
    res = py_conversions.to_py(
        x, max_depth=2, output_class=_py_types.SimpleNamespace
    )
    self.assertEqual(
        res,
        _py_types.SimpleNamespace(
            a=_py_types.SimpleNamespace(b=_py_types.SimpleNamespace(c=1))
        ),
    )


if __name__ == '__main__':
  absltest.main()
