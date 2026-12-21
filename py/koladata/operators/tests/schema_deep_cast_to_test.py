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

import itertools

from absl.testing import absltest
from absl.testing import parameterized
from arolla import arolla
from koladata.expr import input_container
from koladata.expr import view
from koladata.operators import kde_operators
from koladata.operators.tests.util import qtypes
from koladata.testing import testing
from koladata.types import data_bag
from koladata.types import data_slice
from koladata.types import schema_constants

I = input_container.InputContainer('I')

ds = data_slice.DataSlice.from_vals
kd = kde_operators.kd
kde = kde_operators.kde

DATA_SLICE = qtypes.DATA_SLICE
DB = data_bag.DataBag.empty_mutable()
ENTITY = DB.new()


class SchemaDeepCastToTest(parameterized.TestCase):

  @parameterized.parameters(
      (ds(1, schema_constants.INT64), schema_constants.INT32, ds(1)),
      (ds([1], schema_constants.INT64), schema_constants.INT32, ds([1])),
      (ENTITY, ENTITY.get_schema(), ENTITY),
      (ENTITY.embed_schema(), ENTITY.get_schema(), ENTITY),
      (
          kd.list([1, 2, 3], item_schema=schema_constants.INT64),
          kd.schema.list_schema(schema_constants.FLOAT32),
          kd.list([1.0, 2.0, 3.0], item_schema=schema_constants.FLOAT32),
      ),
      (
          kd.new(x=1, y=2),
          kd.uu_schema(x=schema_constants.FLOAT32, y=schema_constants.INT64),
          kd.uu_schema(
              x=schema_constants.FLOAT32,
              y=schema_constants.INT64,
          ).new(x=1, y=2),
      ),
      (  # cast primitives
          kd.new(x=1.0, y=2.0),
          kd.uu_schema(x=schema_constants.INT32, y=schema_constants.INT64),
          kd.uu_schema(x=schema_constants.INT32, y=schema_constants.INT64).new(
              x=1, y=2
          ),
      ),
      (  # cast primitives deep and filter attributes
          kd.new(x=1.0, y=kd.new(a=1.0, b=2.0)),
          kd.uu_schema(
              x=schema_constants.INT32, y=kd.uu_schema(a=schema_constants.INT32)
          ),
          kd.uu_schema(
              x=schema_constants.INT32, y=kd.uu_schema(a=schema_constants.INT32)
          ).new(
              x=1,
              y=kd.schema.uu_schema(a=schema_constants.INT32).new(a=1),
          ),
      ),
      (  # cast primitives deep and add attributes
          kd.new(x=1.0, y=kd.new(a=1.0)),
          kd.uu_schema(
              x=schema_constants.INT32,
              y=kd.uu_schema(
                  a=schema_constants.INT32, b=schema_constants.INT32
              ),
          ),
          kd.uu_schema(
              x=schema_constants.INT32,
              y=kd.uu_schema(
                  a=schema_constants.INT32, b=schema_constants.INT32
              ),
          ).new(
              x=1,
              y=kd.schema.uu_schema(
                  a=schema_constants.INT32, b=schema_constants.INT32
              ).new(a=1),
          ),
      ),
  )
  def test_eval(self, x, schema, expected):
    res = kd.schema.deep_cast_to(
        x, schema, allow_removing_attrs=True, allow_new_attrs=True
    )
    testing.assert_equivalent(res, expected)

  def test_same_schema_id(self):
    bag1 = data_bag.DataBag.empty_mutable()
    bag2 = data_bag.DataBag.empty_mutable()
    entity = bag1.new(x=1)
    schema = entity.get_schema().with_bag(bag2)
    schema.x = schema_constants.FLOAT32
    result = kd.schema.deep_cast_to(entity, schema)
    testing.assert_equivalent(result, kd.new(x=1.0), schemas_equality=False)

  def test_deep_cast_to_with_removed_schema_attr(self):
    db1 = data_bag.DataBag.empty_mutable()
    e1 = db1.new(a=1)

    db2 = data_bag.DataBag.empty_mutable()
    target_schema = db2.new_schema(
        a=schema_constants.INT32, b=schema_constants.INT32
    )
    del target_schema.b

    res = kd.schema.deep_cast_to(e1, target_schema)

    self.assertEqual(res.a, 1)
    with self.assertRaises(AttributeError):
      _ = res.b

    # Verify that the schema of the casted object also has 'b' removed
    schema = res.get_schema()
    db_fb = data_bag.DataBag.empty_mutable()
    schema_in_fb = schema.no_bag().with_bag(db_fb)
    schema_in_fb.b = schema_constants.INT32

    # Since 'b' is removed in 'schema', it should NOT fall back to db_fb.
    # So accessing it on enriched schema should still fail.
    enriched_schema = schema.enriched(db_fb)
    with self.assertRaises(AttributeError):
      _ = enriched_schema.b

  def test_deep_cast_to_with_removed_input_schema_attr(self):
    db1 = data_bag.DataBag.empty_mutable()
    e1 = db1.new(a=1, b=2)
    del e1.get_schema().b

    db2 = data_bag.DataBag.empty_mutable()
    target_schema = db2.new_schema(
        a=schema_constants.INT32
    )

    res = kd.schema.deep_cast_to(e1, target_schema)

    self.assertEqual(res.a, 1)
    with self.assertRaises(AttributeError):
      _ = res.b

    # Verify that the schema of the casted object also has 'b' removed
    schema = res.get_schema()
    db_fb = data_bag.DataBag.empty_mutable()
    schema_in_fb = schema.no_bag().with_bag(db_fb)
    schema_in_fb.b = schema_constants.INT32

    enriched_schema = schema.enriched(db_fb)
    self.assertEqual(enriched_schema.b, schema_constants.INT32)

  def test_object_to_entity_casting_implicit_schema_error(self):
    db = data_bag.DataBag.empty_mutable()
    obj = db.obj(x=1)
    for name, x, target in [
        ('same_attrs', obj, db.obj(x=1).get_obj_schema()),
        # Mismatched attributes must still report the implicit-schema error
        # rather than a DeepDiff attribute mismatch.
        ('entity_mismatched_attrs', kd.new(x=1), db.obj(y=2).get_obj_schema()),
        ('obj_mismatched_attrs', obj, db.obj(y=2).get_obj_schema()),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError,
            'DataSlice cannot have an implicit schema as its schema',
        ):
          kd.schema.deep_cast_to(x, target)

  def test_object_to_entity_casting(self):
    db = data_bag.DataBag.empty_mutable()
    obj = db.new(x=1).embed_schema()
    expected = db.new(x=1)
    result = kd.schema.deep_cast_to(obj, expected.get_schema())
    testing.assert_equivalent(result, expected)

  def test_object_to_entity_casting_incompatible_schema_error(self):
    db = data_bag.DataBag.empty_mutable()
    obj = db.new(x=1).embed_schema()
    schema = kd.schema.new_schema(y=schema_constants.INT32)
    with self.assertRaisesRegex(
        ValueError,
        r'DataSlice with schema ENTITY\(x=INT32\) with id Schema:\$[a-zA-Z0-9]*'
        r'\n\ncannot be cast to entity schema ENTITY\(y=INT32\) with id'
        r' Schema:\$[a-zA-Z0-9]*',
    ):
      _ = kd.schema.deep_cast_to(obj, schema)

  def test_object_to_entity_casting_primitive_error(self):
    db = data_bag.DataBag.empty_mutable()
    entity = db.new(x=1)
    x = ds([1, entity.embed_schema()])
    with self.assertRaisesRegex(
        ValueError,
        r'cannot cast values .* to schema',
    ):
      kd.schema.deep_cast_to(x, entity.get_schema())

  def test_entity_attributes_error(self):
    db = data_bag.DataBag.empty_mutable()
    x = db.new(x='bar')
    with self.assertRaisesRegex(
        ValueError,
        "unable to parse INT32: 'bar'",
    ):
      kd.schema.deep_cast_to(x, kd.schema.new_schema(x=schema_constants.INT32))

  def test_entity_attributes_error_no_data(self):
    db = data_bag.DataBag.empty_mutable()
    schema1 = db.new_schema(
        a=schema_constants.STRING, b=schema_constants.INT32
    )
    schema2 = db.new_schema(a=schema_constants.MASK, b=schema_constants.INT32)
    x = schema1.new(b=1)
    with self.assertRaisesRegex(
        ValueError,
        r'kd.schema.deep_cast_to: DataSlice with schema ENTITY\(a=STRING,'
        r' b=INT32\) with id Schema:\$[a-zA-Z0-9]*\n\ncannot be cast to entity'
        r' schema ENTITY\(a=MASK, b=INT32\) with id Schema:\$[a-zA-Z0-9]*',
    ):
      kd.schema.deep_cast_to(x, schema2)

  def test_casting_object_to_named_schema(self):
    db = data_bag.DataBag.empty_mutable()
    obj = db.new(x=1).embed_schema()
    schema = db.named_schema('foo', x=schema_constants.FLOAT32)
    result = kd.schema.deep_cast_to(obj, schema)
    testing.assert_equivalent(result, schema.new(x=1.), schemas_equality=True)

  def test_casting_to_named_schemas(self):
    db = data_bag.DataBag.empty_mutable()
    e1 = db.new(x=1, y=2)
    schema = db.named_schema('foo', x=schema_constants.FLOAT32)
    result = kd.schema.deep_cast_to(e1, schema, allow_removing_attrs=True)
    testing.assert_equivalent(result, schema.new(x=1.), schemas_equality=True)

  def test_casting_named_schemas_remove_attr(self):
    db = data_bag.DataBag.empty_mutable()
    schema1 = db.named_schema(
        'bar', x=schema_constants.INT32, y=schema_constants.INT32
    )
    e1 = schema1.new(x=1, y=2)
    schema = db.named_schema('foo', x=schema_constants.FLOAT32)
    result = kd.schema.deep_cast_to(e1, schema, allow_removing_attrs=True)
    testing.assert_equivalent(result, schema.new(x=1.0), schemas_equality=True)

  def test_casting_named_schemas_new_attr(self):
    db = data_bag.DataBag.empty_mutable()
    schema1 = db.named_schema(
        'bar', x=schema_constants.INT32
    )
    e1 = schema1.new(x=1)
    schema = db.named_schema(
        'foo', x=schema_constants.FLOAT32, y=schema_constants.FLOAT32
    )
    result = kd.schema.deep_cast_to(e1, schema, allow_new_attrs=True)
    testing.assert_equivalent(result, schema.new(x=1.0), schemas_equality=True)

  def test_casting_named_schemas_same_name(self):
    db = data_bag.DataBag.empty_mutable()
    schema1 = db.named_schema(
        'bar', x=schema_constants.INT32, y=schema_constants.INT32
    )
    db2 = data_bag.DataBag.empty_mutable()
    schema2 = db2.named_schema(
        'bar', x=schema_constants.FLOAT32
    )
    e1 = schema1.new(x=1, y=2)
    result = kd.schema.deep_cast_to(e1, schema2, allow_removing_attrs=True)
    testing.assert_equivalent(result, schema2.new(x=1.0), schemas_equality=True)

  def test_casting_to_schema_with_metadata(self):
    db = data_bag.DataBag.empty_mutable()
    schema = db.named_schema('foo', x=schema_constants.FLOAT32)
    e1 = kd.extract(schema.new(x=1, y=2))
    schema = kd.with_metadata(schema.freeze_bag(), source='test')
    result = kd.schema.deep_cast_to(e1, schema, allow_removing_attrs=True)
    testing.assert_equivalent(result, schema.new(x=1.))
    testing.assert_equivalent(
        kd.get_metadata(result.get_schema()), kd.get_metadata(schema)
    )

  def test_casting_to_schema_with_different_metadata(self):
    db = data_bag.DataBag.empty_mutable()
    schema = db.new_schema(x=schema_constants.INT32, y=schema_constants.INT32)
    schema1 = kd.with_metadata(schema.freeze_bag(), foo=schema_constants.ITEMID)
    e1 = schema1.new(x=1, y=2)
    schema2 = kd.with_metadata(
        schema.freeze_bag(), source='test', foo=schema_constants.FLOAT64
    )
    schema2 = kd.with_attr(schema2.freeze_bag(), 'x', schema_constants.FLOAT32)
    result = kd.schema.deep_cast_to(e1, schema2)
    testing.assert_equivalent(
        result, schema2.new(x=1.0, y=2), schemas_equality=True
    )
    testing.assert_equivalent(
        kd.get_metadata(result.get_schema()), kd.get_metadata(schema2)
    )

  @parameterized.parameters(*itertools.product([True, False], repeat=3))
  def test_entity_to_object_casting(self, freeze, fork, fallback):
    db = data_bag.DataBag.empty_mutable()
    e1 = db.new(x=1)
    if fork:
      e1 = e1.fork_bag()
    if fallback:
      e1 = e1.with_bag(data_bag.DataBag.empty()).enriched(e1.get_bag())
    if freeze:
      e1 = e1.freeze_bag()
    res = kd.schema.deep_cast_to(e1, schema_constants.OBJECT)
    testing.assert_equivalent(
        res,
        kd.obj(itemid=e1.get_itemid(), x=ds(1, schema_constants.OBJECT)),
        ids_equality=True,
    )
    self.assertNotEqual(res.get_obj_schema().no_bag(), e1.get_schema().no_bag())
    self.assertFalse(res.get_bag().is_mutable())

  def test_deep_to_object_recursive(self):
    named_s = kd.with_metadata(
        kd.named_schema('MySchema', v=schema_constants.INT32), doc='dropped'
    )
    inner = named_s.new(v=10)
    lst = kd.list([inner])
    dct = kd.dict({'k': inner})
    root = kd.new(x=1, inner=inner, lst=lst, dct=dct)

    res = kd.schema.deep_cast_to(root, schema_constants.OBJECT)
    expected_inner = kd.obj(
        itemid=inner.get_itemid(), v=ds(10, schema_constants.OBJECT)
    )
    expected = kd.obj(
        itemid=root.get_itemid(),
        x=ds(1, schema_constants.OBJECT),
        inner=expected_inner,
        lst=kd.obj(
            kd.list(
                [expected_inner],
                item_schema=schema_constants.OBJECT,
                itemid=lst.get_itemid(),
            )
        ),
        dct=kd.obj(
            kd.dict(
                {'k': expected_inner},
                key_schema=schema_constants.OBJECT,
                value_schema=schema_constants.OBJECT,
                itemid=dct.get_itemid(),
            )
        ),
    )
    testing.assert_equivalent(res, expected, ids_equality=True)
    # Schema names and metadata are dropped when replacing with implicit schema.
    testing.assert_equal(
        kd.schema.get_schema_name(res.inner.get_obj_schema()),
        ds(None, schema_constants.STRING),
    )
    testing.assert_equivalent(
        kd.get_metadata(res.inner.get_obj_schema()),
        ds(None, schema_constants.OBJECT),
    )

  def test_deep_to_object_from_shallow_object(self):
    inner = kd.new(v=42)
    outer = kd.new(inner=inner)
    shallow_obj = kd.cast_to(outer, schema_constants.OBJECT)
    testing.assert_equal(
        shallow_obj.get_obj_schema().no_bag(), outer.get_schema().no_bag()
    )

    res = kd.schema.deep_cast_to(shallow_obj, schema_constants.OBJECT)
    self.assertNotEqual(
        res.get_obj_schema().no_bag(), outer.get_schema().no_bag()
    )
    testing.assert_equivalent(
        res,
        kd.obj(
            itemid=outer.get_itemid(),
            inner=kd.obj(
                itemid=inner.get_itemid(), v=ds(42, schema_constants.OBJECT)
            ),
        ),
        ids_equality=True,
    )

  def test_deep_to_object_primitives_and_dtypes(self):
    for name, x, expected in [
        ('int', ds(1), ds(1, schema_constants.OBJECT)),
        (
            'bagged_int',
            ds(1).with_bag(data_bag.DataBag.empty()),
            ds(1, schema_constants.OBJECT),
        ),
        (
            'dtype',
            schema_constants.INT32,
            ds(schema_constants.INT32, schema_constants.OBJECT),
        ),
    ]:
      with self.subTest(name):
        testing.assert_equal(
            kd.schema.deep_cast_to(x, schema_constants.OBJECT), expected
        )

    e = kd.new(t=schema_constants.FLOAT32)
    testing.assert_equivalent(
        kd.schema.deep_cast_to(e, schema_constants.OBJECT),
        kd.obj(
            itemid=e.get_itemid(),
            t=ds(schema_constants.FLOAT32, schema_constants.OBJECT),
        ),
        ids_equality=True,
    )

  def test_deep_to_object_cycles(self):
    db = data_bag.DataBag.empty_mutable()
    e = db.new(x=1)
    e.self_ref = e
    res = kd.schema.deep_cast_to(e, schema_constants.OBJECT)
    testing.assert_equal(res.get_itemid().no_bag(), e.get_itemid().no_bag())
    testing.assert_equal(
        res.self_ref.get_itemid().no_bag(), e.get_itemid().no_bag()
    )
    testing.assert_equal(
        res.self_ref.x.no_bag(), ds(1, schema_constants.OBJECT)
    )

  def test_deep_to_object_errors(self):
    e = kd.new(x=1)
    db = data_bag.DataBag.empty_mutable()
    s1 = db.new_schema(x=schema_constants.INT32)
    s2 = db.new_schema(x=schema_constants.INT32)
    shared = s1.new(x=1)
    multi_schema_root = db.new(
        a=shared, b=kd.schema.unsafe_with_schema(shared, s2)
    )
    for name, x, err_regex in [
        ('itemid', e.get_itemid(), 'cannot cast schema ITEMID to OBJECT'),
        (
            'missing_itemid',
            ds(None, schema_constants.ITEMID),
            'cannot cast schema ITEMID to OBJECT',
        ),
        (
            'nested_itemid',
            kd.new(ref=e.get_itemid()),
            'cannot cast schema ITEMID to OBJECT',
        ),
        ('struct_schema', e.get_schema(), 'cannot convert schema values'),
        (
            'nested_struct_schema',
            kd.new(s=e.get_schema()),
            'cannot convert schema values',
        ),
        (
            'bagless_object_struct_schema',
            ds([e.get_schema()], schema_constants.OBJECT).no_bag(),
            'cannot convert schema value',
        ),
        ('multiple_schemas', multi_schema_root, 'multiple schemas'),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, err_regex):
          kd.schema.deep_cast_to(x, schema_constants.OBJECT)

  def test_nested_object_entity_attr(self):
    inner_b = kd.new(b=2)
    inner = kd.new(a=inner_b)
    root = kd.new(x=1, y=inner, drop_me=99)
    target_schema = kd.with_metadata(
        kd.schema.new_schema(
            x=schema_constants.FLOAT32,
            y=schema_constants.OBJECT,
            added=schema_constants.OBJECT,
        ),
        source='keep_me',
    )
    res = kd.schema.deep_cast_to(
        root,
        target_schema,
        allow_removing_attrs=True,
        allow_new_attrs=True,
    )
    expected = target_schema.new(
        itemid=root.get_itemid(),
        x=1.0,
        y=kd.obj(
            itemid=inner.get_itemid(),
            a=kd.obj(
                itemid=inner_b.get_itemid(),
                b=ds(2, schema_constants.OBJECT),
            ),
        ),
        added=ds(None, schema_constants.OBJECT),
    )
    testing.assert_equivalent(res, expected, ids_equality=True)
    testing.assert_equivalent(
        kd.get_metadata(res.get_schema()), kd.get_metadata(target_schema)
    )

  def test_nested_object_list_and_dict(self):
    inner = kd.new(v=1)
    elem = kd.new(inner=inner)
    expected_elem = kd.obj(
        itemid=elem.get_itemid(),
        inner=kd.obj(
            itemid=inner.get_itemid(), v=ds(1, schema_constants.OBJECT)
        ),
    )
    lst = kd.list([elem])
    shallow_lst = kd.list(
        [kd.cast_to(elem, schema_constants.OBJECT)],
        item_schema=schema_constants.OBJECT,
    )
    for name, src_lst in [('entity', lst), ('shallow_object', shallow_lst)]:
      with self.subTest(f'list_{name}'):
        testing.assert_equivalent(
            kd.schema.deep_cast_to(
                src_lst, kd.schema.list_schema(schema_constants.OBJECT)
            ),
            kd.list(
                [expected_elem],
                item_schema=schema_constants.OBJECT,
                itemid=src_lst.get_itemid(),
            ),
            ids_equality=True,
        )

    val = kd.new(v=5)
    dct = kd.dict({'a': val})
    expected_val = kd.obj(
        itemid=val.get_itemid(), v=ds(5, schema_constants.OBJECT)
    )
    for key_schema in (schema_constants.STRING, schema_constants.OBJECT):
      with self.subTest(f'dict_{key_schema}'):
        testing.assert_equivalent(
            kd.schema.deep_cast_to(
                dct,
                kd.schema.dict_schema(key_schema, schema_constants.OBJECT),
            ),
            kd.dict(
                {'a': expected_val},
                key_schema=key_schema,
                value_schema=schema_constants.OBJECT,
                itemid=dct.get_itemid(),
            ),
            ids_equality=True,
        )

  def test_nested_object_shared_target_subschema_different_sources(self):
    left_v = kd.new(x=1)
    right_v = kd.new(y='two')
    left = kd.new(v=left_v)
    right = kd.new(v=right_v)
    root = kd.new(left=left, right=right)
    shared = kd.schema.new_schema(v=schema_constants.OBJECT)
    target = kd.schema.new_schema(left=shared, right=shared)

    res = kd.schema.deep_cast_to(root, target)
    expected = target.new(
        itemid=root.get_itemid(),
        left=shared.new(
            itemid=left.get_itemid(),
            v=kd.obj(
                itemid=left_v.get_itemid(), x=ds(1, schema_constants.OBJECT)
            ),
        ),
        right=shared.new(
            itemid=right.get_itemid(),
            v=kd.obj(
                itemid=right_v.get_itemid(),
                y=ds('two', schema_constants.OBJECT),
            ),
        ),
    )
    testing.assert_equivalent(res, expected, ids_equality=True)

  def test_nested_object_from_dynamic_object_container(self):
    a1 = kd.new(x=1)
    a2 = kd.new(y='hi')
    e1 = kd.obj(kd.new(a=a1))
    e2 = kd.obj(kd.new(a=a2))
    lst = kd.list([e1, e2], item_schema=schema_constants.OBJECT)
    target_elem = kd.schema.new_schema(a=schema_constants.OBJECT)
    res = kd.schema.deep_cast_to(lst, kd.schema.list_schema(target_elem))
    expected = kd.list(
        [
            target_elem.new(
                itemid=e1.get_itemid(),
                a=kd.obj(
                    itemid=a1.get_itemid(), x=ds(1, schema_constants.OBJECT)
                ),
            ),
            target_elem.new(
                itemid=e2.get_itemid(),
                a=kd.obj(
                    itemid=a2.get_itemid(), y=ds('hi', schema_constants.OBJECT)
                ),
            ),
        ],
        item_schema=target_elem,
        itemid=lst.get_itemid(),
    )
    testing.assert_equivalent(res, expected, ids_equality=True)

  def test_nested_object_dict_as_entity(self):
    target_schema = kd.schema.new_schema(a=schema_constants.OBJECT)
    v10 = kd.new(v=10)
    d = kd.dict({'a': v10})
    res = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
    testing.assert_equivalent(
        res,
        target_schema.new(
            itemid=res.get_itemid(),
            a=kd.obj(
                itemid=v10.get_itemid(), v=ds(10, schema_constants.OBJECT)
            ),
        ),
        ids_equality=True,
    )

    v20 = kd.new(v=20)
    w30 = kd.new(w=30)
    d_obj = kd.obj(kd.dict({'a': v20}))
    e_obj = kd.obj(kd.new(a=w30))
    lst = kd.list([d_obj, e_obj], item_schema=schema_constants.OBJECT)
    res_lst = kd.schema.deep_cast_to(
        lst,
        kd.schema.list_schema(target_schema),
        allow_dict_as_entity=True,
    )
    testing.assert_equivalent(
        res_lst,
        kd.list(
            [
                target_schema.new(
                    itemid=res_lst[0].get_itemid(),
                    a=kd.obj(
                        itemid=v20.get_itemid(),
                        v=ds(20, schema_constants.OBJECT),
                    ),
                ),
                target_schema.new(
                    itemid=e_obj.get_itemid(),
                    a=kd.obj(
                        itemid=w30.get_itemid(),
                        w=ds(30, schema_constants.OBJECT),
                    ),
                ),
            ],
            item_schema=target_schema,
            itemid=lst.get_itemid(),
        ),
        ids_equality=True,
    )

  def test_nested_object_itemid_error(self):
    inner = kd.new(v=1)
    target = kd.schema.new_schema(x=schema_constants.OBJECT)
    root_id = kd.new(x=inner.get_itemid())
    with self.assertRaisesRegex(
        ValueError,
        r'cannot be cast to entity schema ENTITY\(x=OBJECT\).*;\n\n'
        r'modified:\nold_schema\.x:\nDataItem\(ITEMID, schema: SCHEMA\)\n'
        r'-> new_schema\.x:\nDataItem\(OBJECT, schema: SCHEMA\)',
    ):
      kd.schema.deep_cast_to(root_id, target)

  def test_list_as_object(self):
    db = data_bag.DataBag.empty_mutable()
    schema = db.named_schema('Foo', x=db.list_schema(schema_constants.STRING))
    res = kd.schema.deep_cast_to(kd.new(x=db.obj(db.list(['abc']))), schema)
    testing.assert_equivalent(res, schema.new(x=db.list(['abc'])))

  def test_not_schema_error(self):
    with self.assertRaisesRegex(
        ValueError, "schema's schema must be SCHEMA, got: INT32"
    ):
      kd.schema.deep_cast_to(ds(1), ds(1))

  def test_casting_raises_on_new_attrs(self):
    db = data_bag.DataBag.empty_mutable()
    schema1 = db.named_schema(
        'bar', x=schema_constants.INT32
    )
    e1 = schema1.new(x=1)
    schema = db.named_schema(
        'foo', x=schema_constants.FLOAT32, y=schema_constants.FLOAT32
    )
    with self.assertRaisesRegex(
        ValueError,
        r'DataSlice with schema bar\(x=INT32\) with id Schema:\#[a-zA-Z0-9]*'
        r'\n\ncannot be cast to entity schema foo\(x=FLOAT32, y=FLOAT32\)'
        r' with id Schema:\#[a-zA-Z0-9]*',
    ):
      _ = kd.schema.deep_cast_to(e1, schema)

  def test_casting_raises_on_removing_attrs(self):
    db = data_bag.DataBag.empty_mutable()
    schema1 = db.named_schema(
        'bar', x=schema_constants.INT32, y=schema_constants.INT32
    )
    e1 = schema1.new(x=1, y=2)
    schema = db.named_schema(
        'foo', x=schema_constants.FLOAT32
    )
    with self.assertRaisesRegex(
        ValueError,
        r'DataSlice with schema bar\(x=INT32, y=INT32\) with id'
        r' Schema:\#[a-zA-Z0-9]*\n\ncannot be cast to entity schema '
        r'foo\(x=FLOAT32\) with id Schema:\#[a-zA-Z0-9]*;\n\n'
        r'deleted:\nold_schema.y:\nDataItem\(INT32, schema: SCHEMA\)',
    ):
      _ = kd.schema.deep_cast_to(e1, schema)

  def test_unsupported_schema_deep_error(self):
    db = data_bag.DataBag.empty_mutable()
    e1 = db.new(x=1)
    e2_schema = kd.schema.new_schema(
        x=schema_constants.INT32, y=schema_constants.INT32
    )
    with self.assertRaisesRegex(
        ValueError,
        r'kd.schema.deep_cast_to: DataSlice with schema ENTITY\(x=INT32\) with'
        r' id Schema:\$[a-zA-Z0-9]*\n\ncannot be cast to entity schema '
        r'ENTITY\(x=INT32, y=INT32\) with id Schema:\$[a-zA-Z0-9]*;\n\n'
        r'added:\nnew_schema.y:\nDataItem\(INT32, schema: SCHEMA\)'
    ):
      _ = kd.schema.deep_cast_to(e1, e2_schema)

  def test_dict_as_entity(self):
    db = data_bag.DataBag.empty_mutable()
    inner_schema = db.new_schema(
        a=schema_constants.INT64, b=schema_constants.STRING
    )
    outer_schema = db.new_schema(
        x=schema_constants.FLOAT64,
        inner=inner_schema,
        items=db.list_schema(inner_schema),
        extra_new=schema_constants.INT32,
    )

    def obj_dict(mapping):
      return db.dict(
          mapping,
          key_schema=schema_constants.OBJECT,
          value_schema=schema_constants.OBJECT,
      ).embed_schema()

    d = obj_dict({
        'x': 42,
        'unused': 'ignored',
        2: 'ignored',
        'inner': obj_dict({'a': 1, 'b': 'hello', 'extra': True}),
        'items': (
            db.list(
                [obj_dict({'a': 2, 'b': 'world'}), obj_dict({'a': 3})],
                item_schema=schema_constants.OBJECT,
            ).embed_schema()
        ),
    })
    res = kd.schema.deep_cast_to(
        d,
        outer_schema,
        allow_removing_attrs=True,
        allow_new_attrs=True,
        allow_dict_as_entity=True,
    )
    expected = outer_schema.new(
        x=42.0,
        inner=inner_schema.new(a=1, b='hello'),
        items=db.list([
            inner_schema.new(a=2, b='world'),
            inner_schema.new(a=3, b=None),
        ]),
        extra_new=None,
    )
    testing.assert_equivalent(res, expected)

  def test_typed_dict_as_entity(self):
    target_schema = kd.schema.new_schema(
        x=schema_constants.FLOAT64, y=schema_constants.INT64
    )
    d = kd.dict({'x': 1, 'y': 2, 'z': 3})
    res = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
    testing.assert_equivalent(res, target_schema.new(x=1.0, y=2))

  def test_dict_as_entity_multidim(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    s = kd.slice([[kd.dict({'x': 1})], [kd.dict({'x': 2}), kd.dict({'x': 3})]])
    res = kd.schema.deep_cast_to(s, target_schema, allow_dict_as_entity=True)
    testing.assert_equal(
        res.x.no_bag(), ds([[1], [2, 3]], schema_constants.INT64)
    )

  def test_dict_as_entity_same_dict_different_schemas_raises(self):
    schema_a = kd.schema.new_schema(x=schema_constants.INT64)
    schema_b = kd.schema.new_schema(x=schema_constants.FLOAT64)
    target_schema = kd.schema.new_schema(a=schema_a, b=schema_b)
    d = kd.dict({'x': 1})
    with self.assertRaisesRegex(
        ValueError,
        'same object cannot be cast to multiple different target schemas',
    ):
      _ = kd.schema.deep_cast_to(
          kd.dict({'a': d, 'b': d}), target_schema, allow_dict_as_entity=True
      )

  def test_dict_as_entity_incompatible_value_schema_raises(self):
    target_schema = kd.schema.new_schema(
        x=kd.schema.new_schema(a=schema_constants.INT64)
    )
    with self.assertRaisesRegex(
        ValueError,
        r'DataSlice with schema DICT\{STRING, STRING\}.*\n\ncannot be cast to'
        r' entity schema ENTITY\(x=ENTITY\(a=INT64\)\).*;\n\nmodified:\n'
        r'old_schema.x:\nDataItem\(STRING, schema: SCHEMA\)\n'
        r'-> new_schema.x:\nDataItem\(ENTITY\(a=INT64\), schema: SCHEMA\)',
    ):
      _ = kd.schema.deep_cast_to(
          kd.dict({'x': 'a'}), target_schema, allow_dict_as_entity=True
      )

  def test_dict_as_entity_value_cast_error_raises(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    d = kd.dict({'x': 'a'}, value_schema=schema_constants.OBJECT)
    with self.assertRaisesRegex(ValueError, r"unable to parse INT64: 'a'"):
      _ = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
      _ = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)

  def test_dict_as_entity_preserves_repeated_identity(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    d = kd.dict({'x': 42})
    s = kd.slice([d, d])
    res = kd.schema.deep_cast_to(s, target_schema, allow_dict_as_entity=True)
    testing.assert_equal(res.S[0].get_itemid(), res.S[1].get_itemid())
    testing.assert_equal(res.x.no_bag(), ds([42, 42], schema_constants.INT64))
    res2 = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
    testing.assert_equal(
        res.S[0].get_itemid().no_bag(), res2.get_itemid().no_bag()
    )

  def test_dict_as_entity_disabled_by_default_raises(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    d = kd.dict({'x': 42})
    with self.assertRaisesRegex(
        ValueError,
        r'cannot be cast to entity schema',
    ):
      _ = kd.schema.deep_cast_to(
          d,
          target_schema,
          allow_removing_attrs=True,
          allow_new_attrs=True,
      )

  def test_dict_as_entity_non_string_keys_raises(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    d = kd.dict({1: 42})
    with self.assertRaisesRegex(
        ValueError,
        r'cannot be cast to entity schema',
    ):
      kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)

  def test_dict_as_entity_empty_object_keys(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    d = kd.dict(
        {},
        key_schema=schema_constants.OBJECT,
        value_schema=schema_constants.OBJECT,
    )
    res = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
    testing.assert_equivalent(res, target_schema.new(x=None))

  def test_dict_as_entity_mixed_with_objects_at_root(self):
    db = data_bag.DataBag.empty_mutable()
    target_schema = db.new_schema(x=schema_constants.INT64)
    d = db.dict({'x': 1}).embed_schema()
    e = db.obj(x=2)
    s = ds([d, e, None])
    res = kd.schema.deep_cast_to(s, target_schema, allow_dict_as_entity=True)
    testing.assert_equal(
        res.S[1].get_itemid().no_bag(), e.get_itemid().no_bag()
    )
    testing.assert_equal(
        res.x.no_bag(), ds([1, 2, None], schema_constants.INT64)
    )

  def test_objects_with_implicit_schemas_at_root(self):
    target_schema = kd.schema.new_schema(x=schema_constants.FLOAT64)
    s = kd.obj(x=ds([1, 2, 3]))
    res = kd.schema.deep_cast_to(s, target_schema)
    testing.assert_equivalent(
        res, target_schema.new(x=ds([1.0, 2.0, 3.0])), schemas_equality=True
    )

  def test_dict_as_entity_mixed_with_objects_nested(self):
    db = data_bag.DataBag.empty_mutable()
    target_schema = db.new_schema(x=schema_constants.INT64)
    d = db.dict({'x': 1}).embed_schema()
    e = db.obj(x=2)
    s = db.list([d, e, None], item_schema=schema_constants.OBJECT)
    res = kd.schema.deep_cast_to(
        s, kd.schema.list_schema(target_schema), allow_dict_as_entity=True
    )
    # Non-dict items are kept as is.
    testing.assert_equal(res[1].get_itemid().no_bag(), e.get_itemid().no_bag())
    testing.assert_equal(
        res[:].x.no_bag(), ds([1, 2, None], schema_constants.INT64)
    )

  def test_dict_as_entity_in_list_and_dict(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT64)
    with self.subTest('list'):
      res = kd.schema.deep_cast_to(
          kd.list([kd.dict({'x': 1}), kd.dict({'x': 2})]),
          kd.schema.list_schema(target_schema),
          allow_dict_as_entity=True,
      )
      testing.assert_equal(
          res[:].x.no_bag(), ds([1, 2], schema_constants.INT64)
      )
    with self.subTest('dict_values'):
      res = kd.schema.deep_cast_to(
          kd.dict({'a': kd.dict({'x': 1})}),
          kd.schema.dict_schema(schema_constants.STRING, target_schema),
          allow_dict_as_entity=True,
      )
      testing.assert_equal(res['a'].x.no_bag(), ds(1, schema_constants.INT64))

  def test_dict_as_entity_named_schema(self):
    target_schema = kd.named_schema('Foo', x=schema_constants.INT64)
    res = kd.schema.deep_cast_to(
        kd.dict({'x': 1}), target_schema, allow_dict_as_entity=True
    )
    testing.assert_equivalent(res, target_schema.new(x=1))

  def test_dict_as_entity_does_not_use_stale_data(self):
    db = data_bag.DataBag.empty_mutable()
    target_schema = db.new_schema(x=schema_constants.INT64)
    d = db.dict({'x': 1})
    res = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
    db.merge_inplace(res.get_bag())
    d['x'] = 2
    res = kd.schema.deep_cast_to(d, target_schema, allow_dict_as_entity=True)
    testing.assert_equal(res.x.no_bag(), ds(2, schema_constants.INT64))

  def test_list_to_entity_raises(self):
    target_schema = kd.schema.new_schema(x=schema_constants.INT32)
    with self.assertRaisesRegex(
        ValueError,
        r'cannot be cast to entity schema',
    ):
      _ = kd.schema.deep_cast_to(
          kd.list([1]),
          target_schema,
          allow_removing_attrs=True,
          allow_new_attrs=True,
      )

  def test_bagless_inputs(self):
    target_schema = kd.schema.new_schema(x=schema_constants.FLOAT64)
    for name, empty_x, expected in [
        ('missing_scalar', ds(None), ds(None, target_schema)),
        ('empty_none', ds([], schema_constants.NONE), ds([], target_schema)),
        (
            'empty_object',
            ds([], schema_constants.OBJECT),
            ds([], target_schema),
        ),
    ]:
      with self.subTest(name):
        testing.assert_equivalent(
            kd.schema.deep_cast_to(empty_x, target_schema),
            expected,
            ids_equality=True,
        )

    e = kd.new(x=1)
    obj = kd.obj(x=1)
    for name, bagless_x, expected in [
        (
            'primitives_to_object',
            ds([1, 'a'], schema_constants.OBJECT),
            ds([1, 'a'], schema_constants.OBJECT),
        ),
        (
            'empty_struct_to_object',
            ds([], e.get_schema()).no_bag(),
            ds([], schema_constants.OBJECT),
        ),
        (
            'missing_struct_to_object',
            ds(None, e.get_schema()).no_bag(),
            ds(None, schema_constants.OBJECT),
        ),
    ]:
      with self.subTest(name):
        testing.assert_equal(
            kd.schema.deep_cast_to(bagless_x, schema_constants.OBJECT),
            expected,
        )

    for name, x, target, kwargs, err_regex in [
        (
            'entity_no_bag',
            e.no_bag(),
            target_schema,
            dict(allow_new_attrs=True),
            'without DataBag',
        ),
        (
            'empty_struct_no_bag_to_struct',
            ds([], e.get_schema()).no_bag(),
            target_schema,
            dict(allow_new_attrs=True),
            'without DataBag',
        ),
        (
            'obj_no_bag_to_struct',
            obj.no_bag(),
            target_schema,
            {},
            'without DataBag',
        ),
        (
            'obj_no_bag_to_object',
            obj.no_bag(),
            schema_constants.OBJECT,
            {},
            'without DataBag',
        ),
        (
            'target_schema_no_bag',
            e,
            target_schema.no_bag(),
            {},
            'non-null DataBag',
        ),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, err_regex):
          kd.schema.deep_cast_to(x, target, **kwargs)

  def test_none_and_itemid_with_runtime_error_not_masked_by_deep_diff(self):
    inner_schema = kd.schema.new_schema(x=schema_constants.INT32)
    for name, x, target in [
        (
            'none_to_entity',
            kd.new(a=None, b=kd.obj('bad')),
            kd.schema.new_schema(a=inner_schema, b=schema_constants.INT32),
        ),
        (
            'entity_to_itemid',
            kd.new(a=kd.new(x=1), b=kd.obj('bad')),
            kd.schema.new_schema(
                a=schema_constants.ITEMID, b=schema_constants.INT32
            ),
        ),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(
            ValueError, r"unable to parse INT32: 'bad'"
        ):
          kd.schema.deep_cast_to(x, target)

  def test_nofollow_schemas_raise(self):
    obj = kd.obj(x=1)
    nf_obj = kd.nofollow(obj)
    nf_obj_schema = kd.nofollow_schema(schema_constants.OBJECT)
    v_schema = kd.schema.new_schema(v=schema_constants.INT32)
    nf_attr = kd.new(nf=kd.nofollow(kd.new(v=1)))
    for name, x, target in [
        ('nf_obj_to_nf_obj', nf_obj, nf_obj_schema),
        ('obj_to_nf_obj', obj, nf_obj_schema),
        ('nested_nf_to_object', nf_attr, schema_constants.OBJECT),
        (
            'nested_nf_to_object_attr',
            nf_attr,
            kd.schema.new_schema(nf=schema_constants.OBJECT),
        ),
        (
            'nested_nf_to_distinct_struct',
            nf_attr,
            kd.schema.new_schema(nf=v_schema),
        ),
        (
            'struct_to_nested_nf',
            kd.new(nf=kd.new(v=1)),
            kd.schema.new_schema(nf=kd.nofollow_schema(v_schema)),
        ),
    ]:
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, 'NoFollow schema'):
          kd.schema.deep_cast_to(x, target)

  def test_qtype_signatures(self):
    arolla.testing.assert_qtype_signatures(
        kde.schema.deep_cast_to,
        [
            (DATA_SLICE, DATA_SLICE, DATA_SLICE),
            (DATA_SLICE, DATA_SLICE, DATA_SLICE, DATA_SLICE),
            (DATA_SLICE, DATA_SLICE, DATA_SLICE, DATA_SLICE, DATA_SLICE),
            (
                DATA_SLICE,
                DATA_SLICE,
                DATA_SLICE,
                DATA_SLICE,
                DATA_SLICE,
                DATA_SLICE,
            ),
        ],
        # Limit the allowed qtypes to speed up the test.
        possible_qtypes=(
            qtypes.DATA_SLICE,
            qtypes.DATA_BAG,
            arolla.INT64,
        ),
    )

  def test_view(self):
    self.assertTrue(view.has_koda_view(kde.schema.deep_cast_to(I.x, I.y)))

  def test_repr(self):
    self.assertEqual(
        repr(kde.schema.deep_cast_to(I.x, I.schema)),
        'kd.schema.deep_cast_to(I.x, I.schema,'
        ' allow_removing_attrs=DataItem(False, schema: BOOLEAN),'
        ' allow_new_attrs=DataItem(False, schema: BOOLEAN),'
        ' allow_dict_as_entity=DataItem(False, schema: BOOLEAN))',
    )


if __name__ == '__main__':
  absltest.main()
