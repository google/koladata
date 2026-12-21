// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
#include "koladata/object_factories.h"

#include <cstdint>
#include <optional>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "arolla/dense_array/edge.h"
#include "arolla/jagged_shape/testing/matchers.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/text.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/missing_value.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/testing/matchers.h"
#include "koladata/test_utils.h"
#include "koladata/testing/matchers.h"

namespace koladata {
namespace {

using ObjectId = internal::ObjectId;

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::arolla::CreateDenseArray;
using ::arolla::DenseArrayEdge;
using ::arolla::Text;
using ::arolla::testing::IsEquivalentTo;
using ::koladata::internal::testing::DataItemWith;
using ::koladata::internal::testing::MissingDataItem;
using ::koladata::testing::IsEquivalentTo;
using ::testing::ElementsAre;
using ::testing::ElementsAreArray;
using ::testing::Eq;
using ::testing::HasSubstr;
using ::testing::IsTrue;
using ::testing::Not;
using ::testing::Property;

TEST(EntitySchemaTest, CreateSchema) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto float_s = test::Schema(schema::kFloat32);

  ASSERT_OK_AND_ASSIGN(auto entity_schema,
                       CreateEntitySchema(db, {"a", "b"}, {int_s, float_s}));
  EXPECT_EQ(entity_schema.GetSchemaImpl(), schema::kSchema);
  EXPECT_OK(entity_schema.VerifyIsSchema());
  EXPECT_THAT(entity_schema.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(int_s.WithBag(db))));
  EXPECT_THAT(entity_schema.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(float_s.WithBag(db))));
}

TEST(UUSchemaTest, CreateUUSchema) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto float_s = test::Schema(schema::kFloat32);

  ASSERT_OK_AND_ASSIGN(auto uu_schema,
                       CreateUuSchema(db, "", {"a", "b"}, {int_s, float_s}));
  EXPECT_EQ(uu_schema.GetSchemaImpl(), schema::kSchema);
  EXPECT_OK(uu_schema.VerifyIsSchema());
  EXPECT_TRUE(uu_schema.item().value<ObjectId>().IsUuid());
  EXPECT_THAT(uu_schema.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(int_s.WithBag(db))));
  EXPECT_THAT(uu_schema.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(float_s.WithBag(db))));
}

TEST(NamedSchemaTest, CreateNamedSchema) {
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(auto named_schema,
                       CreateNamedSchema(db, "name", {}, {}));
  EXPECT_EQ(named_schema.GetSchemaImpl(), schema::kSchema);
  EXPECT_OK(named_schema.VerifyIsSchema());
  EXPECT_TRUE(named_schema.item().value<ObjectId>().IsUuid());

  ASSERT_OK_AND_ASSIGN(auto named_schema_2,
                       CreateNamedSchema(db, "name", {}, {}));
  ASSERT_OK_AND_ASSIGN(auto named_schema_3,
                       CreateNamedSchema(db, "other name", {}, {}));
  EXPECT_EQ(named_schema_2.item(), named_schema.item());
  EXPECT_NE(named_schema_3.item(), named_schema.item());
}

TEST(NamedSchemaTest, CreateNamedSchema_Attrs) {
  auto db = DataBag::EmptyMutable();
  auto attr_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto attr_s,
      CreateEntitySchema(attr_db, {"a"}, {test::Schema(schema::kFloat32)}));
  ASSERT_OK_AND_ASSIGN(auto named_schema,
                       CreateNamedSchema(db, "name", {}, {}));
  ASSERT_OK_AND_ASSIGN(auto named_schema_2,
                       CreateNamedSchema(db, "name", {"attr"}, {attr_s}));
  EXPECT_THAT(named_schema_2, IsEquivalentTo(named_schema.WithBag(db)));
  ASSERT_OK_AND_ASSIGN(auto attr_s2, named_schema_2.GetAttr("attr"));
  EXPECT_THAT(attr_s2, IsEquivalentTo(attr_s.WithBag(db)));
  EXPECT_THAT(
      attr_s2.GetAttr("a"),
      IsOkAndHolds(IsEquivalentTo(test::Schema(schema::kFloat32).WithBag(db))));
}

TEST(NamedSchemaTest, CreateNamedSchema_SchemaName) {
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(auto named_schema,
                       CreateNamedSchema(db, "name", {}, {}));
  EXPECT_EQ(named_schema.GetSchemaImpl(), schema::kSchema);
  EXPECT_OK(named_schema.VerifyIsSchema());

  ASSERT_OK_AND_ASSIGN(auto schema_name,
                       named_schema.GetAttr(schema::kSchemaNameAttr));
  EXPECT_EQ(schema_name.item(), arolla::Text("name"));
}

TEST(CreateMetadataTest, CreateMetadata) {
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  ASSERT_OK_AND_ASSIGN(auto metadata, CreateMetadata(db, schema, {}, {}));

  ASSERT_OK_AND_ASSIGN(auto assigned_value,
                       schema.GetAttr(schema::kSchemaMetadataAttr));
  EXPECT_THAT(assigned_value, IsEquivalentTo(metadata));

  EXPECT_EQ(metadata.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto metadata_schema,
                       metadata.GetAttr(schema::kSchemaAttr));
  ASSERT_OK(metadata_schema.VerifyIsSchema());
}

TEST(CreateMetadataTest, CreateMetadata_WithAttrs) {
  auto db = DataBag::EmptyMutable();

  auto attr_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto ds, EntityCreator::FromAttrs(
                                    attr_db, {"a", "b"},
                                    {test::DataItem(1), test::DataItem(2)}));
  ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  ASSERT_OK_AND_ASSIGN(auto metadata,
                       CreateMetadata(db, schema, {"foo", "bar"},
                                      {test::DataItem(1), ds}));

  ASSERT_OK_AND_ASSIGN(auto assigned_value,
                       schema.GetAttr(schema::kSchemaMetadataAttr));
  EXPECT_THAT(assigned_value, IsEquivalentTo(metadata));

  EXPECT_EQ(metadata.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto metadata_schema,
                       metadata.GetAttr(schema::kSchemaAttr));
  ASSERT_OK(metadata_schema.VerifyIsSchema());

  ASSERT_OK_AND_ASSIGN(auto foo, metadata.GetAttr("foo"));
  EXPECT_THAT(foo, testing::IsDeepEquivalentTo(test::DataItem(1)));
  ASSERT_OK_AND_ASSIGN(auto bar, metadata.GetAttr("bar"));
  EXPECT_THAT(bar, testing::IsDeepEquivalentTo(ds));
}

TEST(CreateMetadataTest, CreateMetadata_SliceOfSchemas) {
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(
      auto schema1,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  ASSERT_OK_AND_ASSIGN(
      auto schema2,
      CreateEntitySchema(db, {"b"}, {test::Schema(schema::kInt32)}));
  ASSERT_OK_AND_ASSIGN(
      auto schemas,
      DataSlice::Create(
          internal::DataSliceImpl::Create({schema1.item(), schema2.item()}),
          DataSlice::JaggedShape::FlatFromSize(2),
          internal::DataItem(schema::kSchema), db));

  ASSERT_OK_AND_ASSIGN(
      auto metadata,
      CreateMetadata(db, schemas, {"foo"}, {test::DataItem(1)}));

  ASSERT_OK_AND_ASSIGN(auto assigned_value,
                       schemas.GetAttr(schema::kSchemaMetadataAttr));
  EXPECT_THAT(assigned_value, IsEquivalentTo(metadata));

  EXPECT_EQ(metadata.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto metadata_schema,
                       metadata.GetAttr(schema::kSchemaAttr));
  EXPECT_EQ(metadata_schema.GetSchemaImpl(), schema::kSchema);

  ASSERT_OK_AND_ASSIGN(auto foo, metadata.GetAttr("foo"));
  EXPECT_THAT(foo, testing::IsDeepEquivalentTo(
                       test::DataSlice<int>({1, 1}).WithBag(db)));
}

TEST(SetMetadataTest, SetMetadata) {
  auto db = DataBag::EmptyMutable();

  auto attr_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto ds, EntityCreator::FromAttrs(
                                    attr_db, {"a", "b"},
                                    {test::DataItem(1), test::DataItem(2)}));
  ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  EXPECT_OK(SetMetadata(schema, {"foo", "bar"}, {test::DataItem(1), ds}));

  ASSERT_OK_AND_ASSIGN(auto metadata,
                       schema.GetAttr(schema::kSchemaMetadataAttr));
  EXPECT_EQ(metadata.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto metadata_schema,
                       metadata.GetAttr(schema::kSchemaAttr));
  ASSERT_OK(metadata_schema.VerifyIsSchema());

  ASSERT_OK_AND_ASSIGN(auto foo, metadata.GetAttr("foo"));
  EXPECT_THAT(foo, testing::IsDeepEquivalentTo(test::DataItem(1)));
  ASSERT_OK_AND_ASSIGN(auto bar, metadata.GetAttr("bar"));
  EXPECT_THAT(bar, testing::IsDeepEquivalentTo(ds));
}

TEST(SetMetadataTest, SetMetadata_SliceOfSchemas) {
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(
      auto schema1,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  ASSERT_OK_AND_ASSIGN(
      auto schema2,
      CreateEntitySchema(db, {"b"}, {test::Schema(schema::kInt32)}));
  ASSERT_OK_AND_ASSIGN(
      auto schemas,
      DataSlice::Create(
          internal::DataSliceImpl::Create({schema1.item(), schema2.item()}),
          DataSlice::JaggedShape::FlatFromSize(2),
          internal::DataItem(schema::kSchema), db));

  EXPECT_OK(SetMetadata(schemas, {"foo"}, {test::DataItem(1)}));

  ASSERT_OK_AND_ASSIGN(auto metadata,
                       schemas.GetAttr(schema::kSchemaMetadataAttr));
  EXPECT_EQ(metadata.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto metadata_schema,
                       metadata.GetAttr(schema::kSchemaAttr));
  EXPECT_EQ(metadata_schema.GetSchemaImpl(), schema::kSchema);

  ASSERT_OK_AND_ASSIGN(auto foo, metadata.GetAttr("foo"));

  EXPECT_THAT(foo, testing::IsDeepEquivalentTo(
                       test::DataSlice<int>({1, 1}).WithBag(db)));
}


TEST(SetMetadataTest, Error_NoBag) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  auto schema_no_bag = schema.WithBag(nullptr);
  EXPECT_THAT(SetMetadata(schema_no_bag, {}, {}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "failed to set metadata; the DataSlice is a reference "
                       "without a bag"));
}

TEST(SetMetadataTest, Error_ImmutableBag) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateEntitySchema(db, {"a"}, {test::Schema(schema::kFloat32)}));
  auto immutable_db = db->Freeze();
  auto schema_immutable_bag = schema.WithBag(immutable_db);
  EXPECT_THAT(SetMetadata(schema_immutable_bag, {}, {}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "failed to set metadata; cannot modify/create item(s) "
                       "on an immutable DataBag"));
}


TEST(CreateSchemaWithOrderedAttrsTest, CreateSchemaWithOrderedAttrs) {
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(auto schema, CreateSchemaWithOrderedAttrs(
                                        db, {"b", "a"},
                                        {test::Schema(schema::kFloat32),
                                         test::Schema(schema::kInt32)}));

  ASSERT_OK_AND_ASSIGN(auto metadata,
                       schema.GetAttr(schema::kSchemaMetadataAttr));

  EXPECT_EQ(metadata.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto metadata_schema,
                       metadata.GetAttr(schema::kSchemaAttr));
  ASSERT_OK(metadata_schema.VerifyIsSchema());

  ASSERT_OK_AND_ASSIGN(auto ordered_attr_names,
                       metadata.GetAttr(schema::kMetadataAttrsOrderAttr));

  auto list_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto list_ds,
      Implode(list_db, test::DataSlice<arolla::Text>({"b", "a"}), -1));

  EXPECT_THAT(ordered_attr_names, testing::IsDeepEquivalentTo(list_ds));
}

TEST(EntitySchemaTest, Error) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto non_schema_1 = test::DataItem(42);
  EXPECT_THAT(CreateEntitySchema(db, {"a", "b"}, {int_s, non_schema_1}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("must be SCHEMA, got: INT32")));
  auto non_schema_2 = test::DataSlice<schema::DType>({schema::kInt32});
  EXPECT_THAT(CreateEntitySchema(db, {"a", "b"}, {int_s, non_schema_2}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("can only be 0-rank")));
}

TEST(EntityCreatorTest, DataSlice) {
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();

  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);
  auto ds_b = test::DataSlice<int>({42, std::nullopt, 12});

  ASSERT_OK_AND_ASSIGN(auto ds,
                       EntityCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  // Schema check.
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());

  ASSERT_OK_AND_ASSIGN(auto ds_a_get, db->GetImpl().GetAttr(ds.slice(), "a"));
  EXPECT_EQ(ds_a_get.size(), kSize);
  EXPECT_EQ(ds_a_get.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_EQ(ds_a_get.allocation_ids(), ds_a.slice().allocation_ids());
  EXPECT_EQ(ds_a_get.values<ObjectId>().size(), kSize);
  EXPECT_THAT(ds_a_get.values<ObjectId>(),
              ElementsAreArray(ds_a.slice().values<ObjectId>()));
  // Schema attribute check.
  ASSERT_OK_AND_ASSIGN(auto schema_a_get, ds.GetSchema().GetAttr("a"));
  EXPECT_EQ(schema_a_get.item(), schema::kObject);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.slice(), "b"));
  EXPECT_EQ(ds_b_get.size(), kSize);
  EXPECT_EQ(ds_b_get.dtype(), arolla::GetQType<int>());
  EXPECT_EQ(ds_b_get.allocation_ids().size(), 0);
  EXPECT_EQ(ds_b_get.values<int>().size(), kSize);
  EXPECT_THAT(ds_b_get.values<int>(), ElementsAre(42, std::nullopt, 12));
  // Schema attribute check.
  ASSERT_OK_AND_ASSIGN(auto schema_b_get, ds.GetSchema().GetAttr("b"));
  EXPECT_EQ(schema_b_get.item(), schema::kInt32);
}

TEST(EntityCreatorTest, DataItem) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(internal::AllocateSingleObject());
  auto ds_b = test::DataItem(42);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       EntityCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_EQ(ds.size(), 1);
  EXPECT_EQ(ds.GetShape().rank(), 0);
  // Schema check.
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());

  ASSERT_OK_AND_ASSIGN(auto ds_a_get, db->GetImpl().GetAttr(ds.item(), "a"));
  EXPECT_EQ(ds_a_get.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_EQ(ds_a_get.value<ObjectId>(), ds_a.item().value<ObjectId>());
  // Schema attribute check.
  ASSERT_OK_AND_ASSIGN(auto schema_a_get, ds.GetSchema().GetAttr("a"));
  EXPECT_EQ(schema_a_get.item(), schema::kObject);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.item(), "b"));
  EXPECT_EQ(ds_b_get.dtype(), arolla::GetQType<int>());
  EXPECT_EQ(ds_b_get.value<int>(), 42);
  // Schema attribute check.
  ASSERT_OK_AND_ASSIGN(auto schema_b_get, ds.GetSchema().GetAttr("b"));
  EXPECT_EQ(schema_b_get.item(), schema::kInt32);
}

TEST(EntityCreatorTest, DatabagAdoption) {
  auto db_nested = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);
  ASSERT_OK_AND_ASSIGN(
      auto ds_nested,
      EntityCreator::FromAttrs(
          db_nested, {"a"}, {ds_a}));

  // FromAttrs
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        EntityCreator::FromAttrs(db, {"nested"}, {ds_nested}));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }

  // Like
  {
    auto db = DataBag::EmptyMutable();
    auto shape_and_mask_from = test::DataItem(1);
    ASSERT_OK_AND_ASSIGN(
        auto ds, EntityCreator::Like(db, shape_and_mask_from, {"nested"},
                                     {ds_nested}));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }

  // Shaped
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        EntityCreator::Shaped(db, DataSlice::JaggedShape::FlatFromSize(3),
                              {"nested"}, {ds_nested}));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({42, 42, 42}).WithBag(db))));
  }
}

TEST(EntityCreatorTest, DatabagAdoption_WithSchema) {
  auto schema_db = DataBag::EmptyMutable();
  auto alt_schema = *CreateEntitySchema(schema_db, {"a"},
                                          {test::Schema(schema::kFloat32)});

  // FromAttrs
  // Schema comes from different db and takes effect.
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        EntityCreator::FromAttrs(db, {"a"}, {test::DataItem(42)}, alt_schema));
    EXPECT_THAT(
        ds.GetAttr("a"),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(42.0f).WithBag(db))));
  }

  // FromAttrs
  // Schema comes from different db and gets overwritten
  {
    auto db = DataBag::EmptyMutable();
    auto schema_db = DataBag::EmptyMutable();
    auto alt_schema = *CreateEntitySchema(schema_db, {"a"},
                                            {test::Schema(schema::kFloat32)});
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        EntityCreator::FromAttrs(db, {"a"}, {test::DataItem(42)}, alt_schema,
                                /*overwrite_schema=*/true));
    EXPECT_THAT(ds.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }

  // Like
  // Schema comes from different db and takes effect.
  {
    auto shape_and_mask_from = test::DataItem(1);
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds, EntityCreator::Like(db, shape_and_mask_from, {"a"},
                                     {test::DataItem(42)}, alt_schema));
    EXPECT_THAT(
        ds.GetAttr("a"),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(42.0f).WithBag(db))));
  }

  // Like
  // Schema comes from different db and gets overwritten
  {
    auto shape_and_mask_from = test::DataItem(1);
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto ds,
                         EntityCreator::Like(db, shape_and_mask_from, {"a"},
                                             {test::DataItem(42)}, alt_schema,
                                             /*overwrite_schema=*/true));
    EXPECT_THAT(ds.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }

  // Shaped
  // Schema comes from different db and takes effect.
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        EntityCreator::Shaped(db, DataSlice::JaggedShape::FlatFromSize(3),
                              {"a"}, {test::DataItem(42)}, alt_schema));
    EXPECT_THAT(
        ds.GetAttr("a"),
        IsOkAndHolds(IsEquivalentTo(
            test::DataSlice<float>({42.0f, 42.0f, 42.0f}).WithBag(db))));
  }

  // Shaped
  // Schema comes from different db and gets overwritten
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        EntityCreator::Shaped(db, DataSlice::JaggedShape::FlatFromSize(3),
                              {"a"}, {test::DataItem(42)}, alt_schema,
                              /*overwrite_schema=*/true));
    EXPECT_THAT(ds.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({42, 42, 42}).WithBag(db))));
  }
}

TEST(EntityCreatorTest, SchemaArg) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto text_s = test::Schema(schema::kString);
  auto entity_schema = *CreateEntitySchema(db, {"a", "b"}, {int_s, text_s});

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      EntityCreator::FromAttrs(
          db,
          {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
          entity_schema));

  EXPECT_EQ(entity.GetSchemaImpl(), entity_schema.item());
  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  EXPECT_THAT(entity.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(db))));
}

TEST(EntityCreatorTest, SchemaArg_InvalidSchema) {
  auto db = DataBag::EmptyMutable();
  EXPECT_THAT(
      EntityCreator::FromAttrs(db, {"a", "b"},
                               {test::DataItem(42), test::DataItem("xyz")},
                               test::DataItem(42)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("must be SCHEMA, got: INT32")));
  EXPECT_THAT(
      EntityCreator::FromAttrs(db, {"a", "b"},
                               {test::DataItem(42), test::DataItem("xyz")},
                               test::Schema(schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("expected Entity schema, got OBJECT")));
}

TEST(EntityCreatorTest, SchemaArg_WithFallback) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  auto fb_db = DataBag::EmptyMutable();
  auto text_s = test::Schema(schema::kString);
  ASSERT_OK(entity_schema.WithBag(fb_db).SetAttr("b", text_s));

  entity_schema = entity_schema.WithBag(
      DataBag::ImmutableEmptyWithFallbacks({db->Freeze(), fb_db->Freeze()})
          .value());

  auto new_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity,
      EntityCreator::FromAttrs(
          new_db,
          {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
          entity_schema));

  EXPECT_EQ(entity.GetSchemaImpl(), entity_schema.item());
  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(new_db))));
  EXPECT_THAT(
      entity.GetAttr("b"),
      IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(new_db))));
}

TEST(EntityCreatorTest, SchemaArg_ImplicitCasting) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kFloat32);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  auto ds_a = test::DataItem(42);
  ASSERT_EQ(ds_a.GetSchemaImpl(), schema::kInt32);

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      EntityCreator::FromAttrs(db, {"a"}, {ds_a}, entity_schema));

  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(AllOf(
                  IsEquivalentTo(test::DataItem(42.0f).WithBag(db)),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kFloat32)))));
}

TEST(EntityCreatorTest, SchemaArg_CastingFails) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kFloat32);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  EXPECT_THAT(
      EntityCreator::FromAttrs(
          db, {"a"}, {test::DataItem("xyz")}, entity_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("schema for attribute 'a' is incompatible")));
}

TEST(EntityCreatorTest, SchemaArg_UpdateSchema) {
  auto db = DataBag::EmptyMutable();
  auto bytes_s = test::Schema(schema::kBytes);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {bytes_s});

  EXPECT_THAT(
      EntityCreator::FromAttrs(db, {"a", "b"},
                               {test::DataItem(42), test::DataItem("xyz")},
                               entity_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("the schema for attribute 'a' is incompatible.\n\n"
                         "Expected schema for 'a': BYTES\n"
                         "Assigned schema for 'a': INT32")));

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      EntityCreator::FromAttrs(db, {"a", "b"},
                               {test::DataItem(42), test::DataItem("xyz")},
                               entity_schema, /*overwrite_schema=*/true));

  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  EXPECT_THAT(entity.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(db))));

  EXPECT_THAT(
      EntityCreator::FromAttrs(
          db, {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
          test::DataSlice<schema::DType>({schema::kInt32})),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr("schema can only be 0-rank schema slice, got: rank(1)")));
}

TEST(EntityCreatorTest, Shaped_SchemaArg_UpdateSchema) {
  auto db = DataBag::EmptyMutable();
  auto bytes_s = test::Schema(schema::kBytes);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {bytes_s});

  EXPECT_THAT(
      EntityCreator::Shaped(db, DataSlice::JaggedShape::Empty(), {"a", "b"},
                            {test::DataItem(42), test::DataItem("xyz")},
                            entity_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("the schema for attribute 'a' is incompatible.\n\n"
                         "Expected schema for 'a': BYTES\n"
                         "Assigned schema for 'a': INT32")));

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      EntityCreator::Shaped(db, DataSlice::JaggedShape::Empty(),
                            {"a", "b"},
                            {test::DataItem(42), test::DataItem("xyz")},
                            entity_schema, /*overwrite_schema=*/true));

  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  EXPECT_THAT(entity.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(db))));

  EXPECT_THAT(
    EntityCreator::Shaped(db, DataSlice::JaggedShape::Empty(),
                        {"a", "b"},
                        {test::DataItem(42), test::DataItem("xyz")},
                        test::DataSlice<schema::DType>({schema::kInt32})),
    StatusIs(absl::StatusCode::kInvalidArgument,
             HasSubstr("schema can only be 0-rank schema slice, got: rank(1)"))
  );
}

TEST(EntityCreatorTest, Like_SchemaArg_UpdateSchema) {
  auto db = DataBag::EmptyMutable();
  auto bytes_s = test::Schema(schema::kBytes);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {bytes_s});

  auto shape_and_mask_from = test::DataSlice<int>({1, std::nullopt, 2});
  EXPECT_THAT(
      EntityCreator::Like(db, shape_and_mask_from, {"a", "b"},
                          {test::DataItem(42), test::DataItem("xyz")},
                          entity_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("the schema for attribute 'a' is incompatible.\n\n"
                         "Expected schema for 'a': BYTES\n"
                         "Assigned schema for 'a': INT32")));

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      EntityCreator::Like(db, shape_and_mask_from,
                          {"a", "b"},
                          {test::DataItem(42), test::DataItem("xyz")},
                          entity_schema, /*overwrite_schema=*/true));

  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(
                  test::DataSlice<int>({42, std::nullopt, 42}).WithBag(db))));
  EXPECT_THAT(entity.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(
                  test::DataSlice<arolla::Text>({"xyz", std::nullopt, "xyz"})
                      .WithBag(db))));

  EXPECT_THAT(
    EntityCreator::Like(db, shape_and_mask_from,
                        {"a", "b"},
                        {test::DataItem(42), test::DataItem("xyz")},
                        test::DataSlice<schema::DType>({schema::kInt32})),
    StatusIs(absl::StatusCode::kInvalidArgument,
             HasSubstr("schema can only be 0-rank schema slice, got: rank(1)"))
  );
}

TEST(EntityCreatorTest, SchemaArg_NoBag) {
  auto schema_db = DataBag::EmptyMutable();
  auto bytes_s = test::Schema(schema::kBytes);
  auto entity_schema = *CreateEntitySchema(schema_db, {"a"}, {bytes_s});

  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity, EntityCreator::FromAttrs(db, {"a"}, {test::DataItem(42)},
                                            entity_schema.WithBag(nullptr)));
  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
}

TEST(EntityCreatorTest, PrimitiveToEntity) {
  auto db = DataBag::EmptyMutable();
  auto db_val = DataBag::EmptyMutable();
  EXPECT_THAT(
      EntityCreator::ConvertWithoutAdopt(
          db, test::DataSlice<int>({1, 2, 3}, db_val)),
      IsOkAndHolds(
          AllOf(Property(&DataSlice::slice, ElementsAre(1, 2, 3)),
                Property(&DataSlice::GetSchemaImpl, Eq(schema::kInt32)),
                Property(&DataSlice::GetBag, Eq(db_val)))));
  EXPECT_THAT(EntityCreator::ConvertWithoutAdopt(db, test::DataItem(42)),
              IsOkAndHolds(
                  AllOf(Property(&DataSlice::item, Eq(42)),
                        Property(&DataSlice::GetSchemaImpl, Eq(schema::kInt32)),
                        Property(&DataSlice::GetBag, Eq(nullptr)))));
}

TEST(EntityCreatorTest, EntityToEntity) {
  auto db_val = DataBag::EmptyMutable();
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity_val,
      EntityCreator::FromAttrs(db_val, {"a"}, {test::DataItem(42)}));

  // NOTE: The caller must take care of proper adoption of `value` DataBag.
  ASSERT_OK_AND_ASSIGN(internal::DataBagImpl& db_impl, db->GetMutableImpl());
  ASSERT_OK(db_impl.MergeInplace(db_val->GetImpl()));

  ASSERT_OK_AND_ASSIGN(auto entity,
                       EntityCreator::ConvertWithoutAdopt(db, entity_val));
  EXPECT_EQ(entity.item(), entity_val.item());
  EXPECT_EQ(entity.GetSchemaImpl(), entity_val.GetSchemaImpl());
}

TEST(CreateUuTest, DataSlice) {
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();

  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);
  auto ds_b = test::DataSlice<int>({42, std::nullopt, 12});

  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateUu(
          db, "", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  // Schema check.
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsUuid());

  // Produces uuids.
  ds.slice().values<ObjectId>().ForEach(
      [&](int64_t id, bool present, ObjectId object_id) {
        EXPECT_TRUE(object_id.IsUuid());
      });

  // Attributes are set.
  EXPECT_THAT(ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(ds_a.WithBag(ds.GetBag()))));

  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(ds_b.WithBag(ds.GetBag()))));

  // Different objects have different uuids.
  ASSERT_OK_AND_ASSIGN(auto ds_2,
                       CreateUuObject(db, "", {"a", "b"}, {ds_b, ds_a}));
  EXPECT_THAT(ds.slice(), Not(IsEquivalentTo(ds_2.slice())));
  // Different seeds lead to different uuids.
  ASSERT_OK_AND_ASSIGN(auto ds_3,
                       CreateUuObject(db, "seed", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_THAT(ds.slice(), Not(IsEquivalentTo(ds_3.slice())));

  // Aligning fails.
  ds_b = test::DataSlice<int>({1, 2});
  EXPECT_THAT(
      CreateUu(db, "", {"a", "b"}, {ds_a, ds_b}),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr("Common shape belonging to attribute 'a': JaggedShape(3)\n"
                    "Incompatible shape belonging to attribute 'b': "
                    "JaggedShape(2)")));
}

TEST(CreateUuTest, DataItem) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(internal::AllocateSingleObject());
  auto ds_b = test::DataItem(42);

  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateUu(
          db, "", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);

  // Schema check.
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsUuid());

  // Produces uuids.
  EXPECT_TRUE(ds.item().value<ObjectId>().IsUuid());

  // Attributes are set.
  EXPECT_THAT(ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(ds_a.WithBag(ds.GetBag()))));

  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(ds_b.WithBag(ds.GetBag()))));

  // Different objects have different uuids.
  ASSERT_OK_AND_ASSIGN(
      auto ds_2,
      CreateUu(
          db, "", {"a", "b"}, {ds_b, ds_a}));
  EXPECT_THAT(ds.item(), Not(IsEquivalentTo(ds_2.item())));
  // Different seeds lead to different uuids.
  ASSERT_OK_AND_ASSIGN(
      auto ds_3,
      CreateUu(
          db, "seed", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_THAT(ds.item(), Not(IsEquivalentTo(ds_3.item())));
}

TEST(CreateUuTest, NoArgs) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto ds, CreateUu(db, "", {}, {}));
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());
  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsUuid());
  EXPECT_TRUE(ds.item().value<ObjectId>().IsUuid());

  ASSERT_OK_AND_ASSIGN(auto ds_2, CreateUu(db, "", {}, {}));
  EXPECT_THAT(ds.item(), IsEquivalentTo(ds_2.item()));
  EXPECT_THAT(ds.GetSchemaImpl(), IsEquivalentTo(ds_2.GetSchemaImpl()));

  ASSERT_OK_AND_ASSIGN(auto ds_3, CreateUu(db, "other_seed", {}, {}));
  EXPECT_THAT(ds.item(), Not(IsEquivalentTo(ds_3.item())));
  EXPECT_THAT(ds.GetSchemaImpl(), Not(IsEquivalentTo(ds_3.GetSchemaImpl())));

  ASSERT_OK_AND_ASSIGN(auto ds_4,
                       CreateUu(db, "", {"a"}, {test::DataItem(42)}));
  EXPECT_THAT(ds.item(), Not(IsEquivalentTo(ds_4.item())));
  EXPECT_THAT(ds.GetSchemaImpl(), Not(IsEquivalentTo(ds_4.GetSchemaImpl())));
}

TEST(CreateUuTest, SchemaArg) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto text_s = test::Schema(schema::kString);
  auto entity_schema = *CreateEntitySchema(db, {"a", "b"}, {int_s, text_s});

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      CreateUu(db, "", {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
               entity_schema));

  EXPECT_EQ(entity.GetSchemaImpl(), entity_schema.item());
  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  EXPECT_THAT(entity.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(db))));
}

TEST(CreateUuTest, SchemaArg_InvalidSchema) {
  auto db = DataBag::EmptyMutable();
  EXPECT_THAT(
      CreateUu(db, "", {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
               test::DataItem(42)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("must be SCHEMA, got: INT32")));
  EXPECT_THAT(
      CreateUu(db, "", {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
               test::Schema(schema::kObject)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("requires Entity schema, got OBJECT")));
}

TEST(CreateUuTest, SchemaArg_WithFallback) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kInt32);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  auto fb_db = DataBag::EmptyMutable();
  auto text_s = test::Schema(schema::kString);
  ASSERT_OK(entity_schema.WithBag(fb_db).SetAttr("b", text_s));

  entity_schema = entity_schema.WithBag(
      DataBag::ImmutableEmptyWithFallbacks({db->Freeze(), fb_db->Freeze()})
          .value());

  auto new_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity,
      CreateUu(new_db, "", {"a", "b"},
               {test::DataItem(42), test::DataItem("xyz")}, entity_schema));

  EXPECT_EQ(entity.GetSchemaImpl(), entity_schema.item());
  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(new_db))));
  EXPECT_THAT(
      entity.GetAttr("b"),
      IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(new_db))));
}

TEST(CreateUuTest, SchemaArg_ImplicitCasting) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kFloat32);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  auto ds_a = test::DataItem(42);
  ASSERT_EQ(ds_a.GetSchemaImpl(), schema::kInt32);

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      CreateUu(db, "", {"a"}, {ds_a}, entity_schema));

  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(AllOf(
                  IsEquivalentTo(test::DataItem(42.0f).WithBag(db)),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kFloat32)))));
}

TEST(CreateUuTest, SchemaArg_CastingFails) {
  auto db = DataBag::EmptyMutable();
  auto int_s = test::Schema(schema::kFloat32);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  EXPECT_THAT(CreateUu(db, "", {"a"}, {test::DataItem("xyz")}, entity_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("schema for attribute 'a' is incompatible")));
}

TEST(CreateUuTest, SchemaArg_UpdateSchema) {
  auto db = DataBag::EmptyMutable();
  auto bytes_s = test::Schema(schema::kBytes);
  auto entity_schema = *CreateEntitySchema(db, {"a"}, {bytes_s});

  EXPECT_THAT(
      CreateUu(db, "", {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
               entity_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("the schema for attribute 'a' is incompatible.\n\n"
                         "Expected schema for 'a': BYTES\n"
                         "Assigned schema for 'a': INT32")));

  ASSERT_OK_AND_ASSIGN(
      auto entity,
      CreateUu(db, "", {"a", "b"}, {test::DataItem(42), test::DataItem("xyz")},
               entity_schema, /*overwrite_schema=*/true));

  EXPECT_THAT(entity.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  EXPECT_THAT(entity.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem("xyz").WithBag(db))));
}

TEST(CreateUuTest, DatabagAdoption) {
  auto db_nested = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);
  ASSERT_OK_AND_ASSIGN(
      auto ds_nested,
      EntityCreator::FromAttrs(
          db_nested, {"a"}, {ds_a}));

  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateUu(db, "", {"nested"}, {ds_nested}));
  ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
  EXPECT_THAT(ds_get_attr.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
}

TEST(CreateUuTest, DatabagAdoption_WithSchema) {
  auto schema_db = DataBag::EmptyMutable();
  auto alt_schema = *CreateEntitySchema(schema_db, {"a"},
                                          {test::Schema(schema::kFloat32)});

  // Schema comes from different db and takes effect.
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds, CreateUu(db, "", {"a"}, {test::DataItem(42)}, alt_schema));
    EXPECT_THAT(
        ds.GetAttr("a"),
        IsOkAndHolds(IsEquivalentTo(test::DataItem(42.0f).WithBag(db))));
  }

  // Schema comes from different db and gets overwritten
  {
    auto db = DataBag::EmptyMutable();
    auto schema_db = DataBag::EmptyMutable();
    auto alt_schema =
        *CreateEntitySchema(schema_db, {"a"}, {test::Schema(schema::kFloat32)});
    ASSERT_OK_AND_ASSIGN(
        auto ds, CreateUu(db, "", {"a"}, {test::DataItem(42)}, alt_schema,
                          /*overwrite_schema=*/true));
    EXPECT_THAT(ds.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }
}

TEST(ObjectCreatorTest, ObjectToEntity) {
  auto db_val = DataBag::EmptyMutable();
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto object, ObjectCreator::FromAttrs(db_val, {}, {}));
  EXPECT_THAT(EntityCreator::ConvertWithoutAdopt(db, object),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::item, Eq(object.item())),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  Property(&DataSlice::GetBag, Eq(db_val)))));
}

TEST(ObjectCreatorTest, ReferenceToEntity) {
  auto db_val = DataBag::EmptyMutable();
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto object, ObjectCreator::FromAttrs(db_val, {}, {}));
  object = object.WithBag(nullptr);
  EXPECT_THAT(EntityCreator::ConvertWithoutAdopt(db, object),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::item, Eq(object.item())),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  Property(&DataSlice::GetBag, Eq(nullptr)))));
}

TEST(ObjectCreatorTest, DataSlice) {
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();

  auto ds_a = test::AllocateDataSlice(3, schema::kObject);
  auto ds_b = test::DataSlice<int>({42, std::nullopt, 12});

  ASSERT_OK_AND_ASSIGN(auto ds,
                       ObjectCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  // Implicit schema stored in __schema__ "normal" attribute.
  EXPECT_EQ(ds.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto schema_slice,
                       db->GetImpl().GetAttr(ds.slice(), schema::kSchemaAttr));
  schema_slice.values<ObjectId>().ForEach(
      [&](int64_t id, bool present, ObjectId schema_id) {
        ASSERT_TRUE(present);
        EXPECT_TRUE(schema_id.IsImplicitSchema());
        EXPECT_TRUE(schema_id.IsUuid());
      });

  ASSERT_OK_AND_ASSIGN(auto ds_a_get, db->GetImpl().GetAttr(ds.slice(), "a"));
  EXPECT_EQ(ds_a_get.size(), kSize);
  EXPECT_EQ(ds_a_get.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_EQ(ds_a_get.allocation_ids(), ds_a.slice().allocation_ids());
  EXPECT_EQ(ds_a_get.values<ObjectId>().size(), kSize);
  EXPECT_THAT(ds_a_get, IsEquivalentTo(ds_a.slice()));
  // Schema attribute check.
  EXPECT_THAT(
      db->GetImpl().GetSchemaAttr(schema_slice, "a"),
      IsOkAndHolds(ElementsAre(schema::kObject, schema::kObject,
                               schema::kObject)));

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.slice(), "b"));
  EXPECT_EQ(ds_b_get.size(), kSize);
  EXPECT_EQ(ds_b_get.dtype(), arolla::GetQType<int>());
  EXPECT_EQ(ds_b_get.allocation_ids().size(), 0);
  EXPECT_EQ(ds_b_get.values<int>().size(), kSize);
  EXPECT_THAT(ds_b_get.values<int>(), ElementsAre(42, std::nullopt, 12));
  // Schema attribute check.
  EXPECT_THAT(
      db->GetImpl().GetSchemaAttr(schema_slice, "b"),
      IsOkAndHolds(
          ElementsAre(schema::kInt32, schema::kInt32, schema::kInt32)));
}

TEST(ObjectCreatorTest, DataItem) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(internal::AllocateSingleObject());
  auto ds_b = test::DataItem(42);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       ObjectCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_EQ(ds.size(), 1);
  EXPECT_EQ(ds.GetShape().rank(), 0);
  // Implicit schema stored in __schema__ "normal" attribute.
  EXPECT_EQ(ds.GetSchemaImpl(), schema::kObject);
  ASSERT_OK_AND_ASSIGN(auto schema_item,
                       db->GetImpl().GetAttr(ds.item(), schema::kSchemaAttr));
  EXPECT_TRUE(schema_item.value<ObjectId>().IsImplicitSchema());
  EXPECT_TRUE(schema_item.value<ObjectId>().IsUuid());

  ASSERT_OK_AND_ASSIGN(auto ds_a_get, db->GetImpl().GetAttr(ds.item(), "a"));
  EXPECT_EQ(ds_a_get.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_EQ(ds_a_get.value<ObjectId>(), ds_a.item().value<ObjectId>());
  // Schema attribute check.
  EXPECT_THAT(db->GetImpl().GetSchemaAttr(schema_item, "a"),
              IsOkAndHolds(schema::kObject));

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.item(), "b"));
  EXPECT_EQ(ds_b_get.dtype(), arolla::GetQType<int>());
  EXPECT_EQ(ds_b_get.value<int>(), 42);
  // Schema attribute check.
  EXPECT_THAT(db->GetImpl().GetSchemaAttr(schema_item, "b"),
              IsOkAndHolds(schema::kInt32));
}

TEST(ObjectCreatorTest, EmptyDataSlice) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataSlice<int>({});
  auto ds_b = test::DataSlice<float>({});

  ASSERT_OK_AND_ASSIGN(auto ds,
                       ObjectCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_EQ(ds.size(), 0);
  EXPECT_EQ(ds.GetShape().rank(), 1);
}

TEST(ObjectCreatorTest, DatabagAdoption) {
  auto db_nested = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);
  ASSERT_OK_AND_ASSIGN(
      auto ds_nested,
      ObjectCreator::FromAttrs(
          db_nested, {"a"}, {ds_a}));

  // FromAttrs
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        ObjectCreator::FromAttrs(db, {"nested"}, {ds_nested}));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }

  // Like
  {
    auto db = DataBag::EmptyMutable();
    auto shape_and_mask_from = test::DataItem(1);
    ASSERT_OK_AND_ASSIGN(
        auto ds, ObjectCreator::Like(db, shape_and_mask_from, {"nested"},
                                     {ds_nested}));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(test::DataItem(42).WithBag(db))));
  }

  // Shaped
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(
        auto ds,
        ObjectCreator::Shaped(db, DataSlice::JaggedShape::FlatFromSize(3),
                              {"nested"}, {ds_nested}));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({42, 42, 42}).WithBag(db))));
  }
}

TEST(ObjectCreatorTest, SchemaAttrAllowed) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);
  auto entity_schema = test::Schema(schema::kObject);
  ASSERT_OK_AND_ASSIGN(
      auto obj,
      ObjectCreator::FromAttrs(db, {"a", "schema"}, {ds_a, entity_schema}));
  EXPECT_THAT(obj.GetAttr("schema"),
              IsOkAndHolds(IsEquivalentTo(entity_schema.WithBag(db))));
  ASSERT_OK_AND_ASSIGN(
      auto shaped_obj,
      ObjectCreator::Shaped(db, DataSlice::JaggedShape::Empty(),
                            {"a", "schema"}, {ds_a, entity_schema}));
  EXPECT_THAT(shaped_obj.GetAttr("schema"),
              IsOkAndHolds(IsEquivalentTo(entity_schema.WithBag(db))));
  ASSERT_OK_AND_ASSIGN(
      auto like_obj,
      ObjectCreator::Like(db, test::DataItem(42), {"a", "schema"},
                          {ds_a, entity_schema}));
  EXPECT_THAT(like_obj.GetAttr("schema"),
              IsOkAndHolds(IsEquivalentTo(entity_schema.WithBag(db))));
}

TEST(ObjectCreatorTest, PrimitiveToObject) {
  auto db = DataBag::EmptyMutable();
  auto db_val = DataBag::EmptyMutable();
  EXPECT_THAT(ObjectCreator::ConvertWithoutAdopt(
                  db, test::DataSlice<int>({1, 2, 3}, db_val)),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::slice, ElementsAre(1, 2, 3)),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  Property(&DataSlice::GetBag, Eq(db_val)))));
  EXPECT_THAT(ObjectCreator::ConvertWithoutAdopt(db, test::DataItem(42)),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::item, Eq(42)),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  Property(&DataSlice::GetBag, Eq(nullptr)))));
}

TEST(ObjectCreatorTest, EntityToObject) {
  auto db_val = DataBag::EmptyMutable();
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto entity, EntityCreator::FromAttrs(
                                        db_val, {"a"}, {test::DataItem(42)}));

  // NOTE: The caller must take care of proper adoption of `value` DataBag.
  ASSERT_OK_AND_ASSIGN(internal::DataBagImpl& db_impl, db->GetMutableImpl());
  ASSERT_OK(db_impl.MergeInplace(db_val->GetImpl()));

  ASSERT_OK_AND_ASSIGN(auto obj,
                       ObjectCreator::ConvertWithoutAdopt(db, entity));
  EXPECT_EQ(obj.item(), entity.item());
  EXPECT_EQ(obj.GetSchemaImpl(), schema::kObject);

  EXPECT_THAT(
      obj.GetAttr("__schema__"),
      IsOkAndHolds(
          AllOf(Property(&DataSlice::item, Eq(entity.GetSchemaImpl())),
                Property(&DataSlice::GetSchemaImpl, Eq(schema::kSchema)))));
  EXPECT_THAT(
      obj.GetAttr("a"),
      IsOkAndHolds(
          AllOf(Property(&DataSlice::item, Eq(42)),
                Property(&DataSlice::GetSchemaImpl, Eq(schema::kInt32)))));
}

TEST(ObjectCreatorTest, ObjectToObject) {
  auto db_val = DataBag::EmptyMutable();
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto object, ObjectCreator::FromAttrs(db_val, {}, {}));
  EXPECT_THAT(ObjectCreator::ConvertWithoutAdopt(db, object),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::item, Eq(object.item())),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  // Not changed.
                  Property(&DataSlice::GetBag, Eq(db_val)))));
}

TEST(ObjectCreatorTest, ReferenceToObject) {
  auto db_val = DataBag::EmptyMutable();
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto entity, EntityCreator::FromAttrs(db_val, {}, {}));
  entity = entity.WithBag(nullptr);
  EXPECT_THAT(ObjectCreator::ConvertWithoutAdopt(db, entity),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::item, Eq(entity.item())),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  Property(&DataSlice::GetBag, Eq(db)))));
}

TEST(ObjectCreatorWithAdoptionTest, PrimitiveToObject) {
  auto db_val = DataBag::EmptyMutable();
  auto ds = test::DataSlice<int>({1, 2, 3}, db_val);
  auto db_to_attach = DataBag::EmptyMutable();
  // DataSlice with a DataBag gets a new DataBag attached.
  EXPECT_THAT(ObjectCreator::ConvertWithAdoption(db_to_attach, ds),
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::slice, ElementsAre(1, 2, 3)),
                  Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                  Property(&DataSlice::GetBag, Eq(db_to_attach)))));
  // DataSlice without a DataBag gets a new DataBag attached.
  EXPECT_THAT(
      ObjectCreator::ConvertWithAdoption(db_to_attach, test::DataItem(42)),
      IsOkAndHolds(
          AllOf(Property(&DataSlice::item, Eq(42)),
                Property(&DataSlice::GetSchemaImpl, Eq(schema::kObject)),
                Property(&DataSlice::GetBag, Eq(db_to_attach)))));
}

TEST(ObjectCreatorWithAdoptionTest, DatabagAdoption) {
  auto db_original = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);
  ASSERT_OK_AND_ASSIGN(auto ds_nested,
                       ObjectCreator::FromAttrs(db_original, {"a"}, {ds_a}));
  {
    ASSERT_OK_AND_ASSIGN(auto ds, ObjectCreator::FromAttrs(
                                      db_original, {"nested"}, {ds_nested}));

    auto db_adopt_into = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto ds_converted,
                         ObjectCreator::ConvertWithAdoption(db_adopt_into, ds));
    ASSERT_OK_AND_ASSIGN(auto ds_get_attr, ds_converted.GetAttr("nested"));
    EXPECT_THAT(ds_get_attr.GetAttr("a"),
                IsOkAndHolds(
                    IsEquivalentTo(test::DataItem(42).WithBag(db_adopt_into))));
  }
}

TEST(ObjectCreatorTest, ObjectConverterError) {
  auto db = DataBag::EmptyMutable();
  EXPECT_THAT(
      ObjectCreator::ConvertWithoutAdopt(
          db, test::AllocateDataSlice(1, schema::kItemId, db)),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "schema embedding is only supported for a DataSlice with primitive, "
          "entity, list or dict schemas, got ITEMID"));
}

TEST(UuObjectCreatorTest, DataSlice) {
  auto db = DataBag::EmptyMutable();

  auto ds_a = test::AllocateDataSlice(3, schema::kObject);
  auto ds_b = test::DataSlice<int>({42, std::nullopt, 12});

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateUuObject(db, "", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  // Implicit schema stored in __schema__ "normal" attribute.
  EXPECT_EQ(ds.GetSchemaImpl(), schema::kObject);
  ds.slice().values<ObjectId>().ForEach(
      [&](int64_t id, bool present, ObjectId object_id) {
        EXPECT_TRUE(object_id.IsUuid());
      });

  ASSERT_OK_AND_ASSIGN(auto ds_a_get, ds.GetAttr("a"));
  EXPECT_THAT(ds_a_get.slice(), IsEquivalentTo(ds_a.slice()));
  // Schema attribute check.
  EXPECT_EQ(ds_a_get.GetSchemaImpl(), schema::kObject);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, ds.GetAttr("b"));
  EXPECT_THAT(ds_b_get.slice(), IsEquivalentTo(ds_b.slice()));
  // Schema attribute check.
  EXPECT_EQ(ds_b_get.GetSchemaImpl(), schema::kInt32);

  // Different objects have different uuids.
  ASSERT_OK_AND_ASSIGN(auto ds_2,
                       CreateUuObject(db, "", {"a", "b"}, {ds_b, ds_a}));
  EXPECT_THAT(ds.slice(), Not(IsEquivalentTo(ds_2.slice())));
  // Different seeds lead to different uuids.
  ASSERT_OK_AND_ASSIGN(auto ds_3,
                       CreateUuObject(db, "seed", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_THAT(ds.slice(), Not(IsEquivalentTo(ds_3.slice())));

  // Aligning fails.
  ds_b = test::DataSlice<int>({1, 2});
  EXPECT_THAT(
      CreateUuObject(db, "", {"a", "b"}, {ds_a, ds_b}),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr("Common shape belonging to attribute 'a': JaggedShape(3)\n"
                    "Incompatible shape belonging to attribute 'b': "
                    "JaggedShape(2)")));
}

TEST(UuObjectCreatorTest, DataItem) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(internal::AllocateSingleObject());
  auto ds_b = test::DataItem(42);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateUuObject(db, "", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_TRUE(ds.item().value<ObjectId>().IsUuid());
  ASSERT_OK_AND_ASSIGN(auto ds_a_get, ds.GetAttr("a"));
  EXPECT_THAT(ds_a_get.item(), IsEquivalentTo(ds_a.item()));
  // Schema attribute check.
  EXPECT_EQ(ds_a_get.GetSchemaImpl(), schema::kObject);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, ds.GetAttr("b"));
  EXPECT_THAT(ds_b_get.item(), IsEquivalentTo(ds_b.item()));
  // Schema attribute check.
  EXPECT_EQ(ds_b_get.GetSchemaImpl(), schema::kInt32);

  // Different objects have different uuids.
  ASSERT_OK_AND_ASSIGN(auto ds_2,
                       CreateUuObject(db, "", {"a", "b"}, {ds_b, ds_a}));
  EXPECT_THAT(ds.item(), Not(IsEquivalentTo(ds_2.item())));
  // Different seeds lead to different uuids.
  ASSERT_OK_AND_ASSIGN(auto ds_3,
                       CreateUuObject(db, "seed", {"a", "b"}, {ds_a, ds_b}));
  EXPECT_THAT(ds.item(), Not(IsEquivalentTo(ds_3.item())));
}

TEST(UuObjectCreatorTest, Empty) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto ds_1, CreateUuObject(db, "seed1", {}, {}));
  EXPECT_EQ(ds_1.GetBag(), db);
  EXPECT_TRUE(ds_1.item().value<ObjectId>().IsUuid());
  ASSERT_OK_AND_ASSIGN(auto ds_2, CreateUuObject(db, "seed2", {}, {}));
  EXPECT_EQ(ds_2.GetBag(), db);
  EXPECT_TRUE(ds_2.item().value<ObjectId>().IsUuid());
  EXPECT_THAT(ds_1.item(), Not(IsEquivalentTo(ds_2.item())));
  ASSERT_OK_AND_ASSIGN(auto ds_3, CreateUuObject(db, "seed1", {}, {}));
  EXPECT_EQ(ds_3.GetBag(), db);
  EXPECT_THAT(ds_1.item(), IsEquivalentTo(ds_3.item()));
}

TEST(UuObjectCreatorTest, UuObjectCreationAfterModification) {
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(2);
  auto ds_b = test::DataItem(3);
  auto ds_c = test::DataItem(4);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateUuObject(db, "", {"a", "b"}, {ds_a, ds_b}));

  ASSERT_OK(ds.SetAttr("c", ds_c));

  ASSERT_OK_AND_ASSIGN(auto new_ds_fetch,
                       CreateUuObject(db, "", {"a", "b"}, {ds_a, ds_b}));

  ASSERT_OK_AND_ASSIGN(auto ds_c_get, new_ds_fetch.GetAttr("c"));
  EXPECT_THAT(ds_c_get.item(), IsEquivalentTo(ds_c.item()));
}

template <typename Creator>
class CreatorTest : public ::testing::Test {
 public:
  using CreatorT = Creator;

  static void VerifyDataSliceSchema(const DataBag& db, const DataSlice& ds) {
    if constexpr (std::is_same_v<Creator, EntityCreator>) {
      // Verify schema is explicit in case of Entities.
      EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());
    } else {
      EXPECT_EQ(ds.GetSchemaImpl(), schema::kObject);
      ds.VisitImpl([&]<class ImplT>(const ImplT& impl) {
        if (impl.present_count() == 0) {
          return;
        }
        ASSERT_OK_AND_ASSIGN(auto schema_attr,
                             db.GetImpl().GetAttr(impl, schema::kSchemaAttr));
        // Verify __schema__ attribute contains implicit schemas in case of
        // Objects.
        if constexpr (std::is_same_v<ImplT, internal::DataItem>) {
          EXPECT_TRUE(
              schema_attr.template value<ObjectId>().IsImplicitSchema());
          EXPECT_TRUE(
              schema_attr.template value<ObjectId>().IsUuid());
        } else {
          schema_attr.template values<ObjectId>().ForEachPresent(
              [&](int64_t /*id*/, ObjectId schema_id) {
                EXPECT_TRUE(schema_id.IsImplicitSchema());
                EXPECT_TRUE(schema_id.IsUuid());
              });
        }
      });
    }
  }
};

using CreatorTestTypes = ::testing::Types<EntityCreator, ObjectCreator>;
TYPED_TEST_SUITE(CreatorTest, CreatorTestTypes);

TYPED_TEST(CreatorTest, NoInputs) {
  using CreatorT = typename TestFixture::CreatorT;
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(auto ds, CreatorT::FromAttrs(db, {}, {}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_EQ(ds.GetShape().rank(), 0);
  TestFixture::VerifyDataSliceSchema(*db, ds);
}

TYPED_TEST(CreatorTest, Shaped) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(auto ds, CreatorT::Shaped(db, shape, {}, {}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  TestFixture::VerifyDataSliceSchema(*db, ds);
}

TYPED_TEST(CreatorTest, AutoBroadcasting) {
  using CreatorT = typename TestFixture::CreatorT;
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreatorT::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(ds_a.GetShape()));
  EXPECT_TRUE(ds_b.GetShape().IsBroadcastableTo(ds.GetShape()));
  TestFixture::VerifyDataSliceSchema(*db, ds);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.slice(), "b"));
  auto obj_id = ds_b.item().value<ObjectId>();
  EXPECT_THAT(ds_b_get.template values<ObjectId>(),
              ElementsAre(obj_id, obj_id, obj_id));

  ds_b = test::AllocateDataSlice(2, schema::kObject);
  EXPECT_THAT(
      CreatorT::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr("Common shape belonging to attribute 'a': JaggedShape(3)\n"
                    "Incompatible shape belonging to attribute 'b': "
                    "JaggedShape(2)")));
}

TEST(EntityCreatorTest, AutoBroadcasting_WithSchema) {
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());
  auto int_s = test::Schema(schema::kObject);
  DataSlice entity_schema = *CreateEntitySchema(db, {"a"}, {int_s});

  ASSERT_OK_AND_ASSIGN(
      auto ds,
      EntityCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}, entity_schema));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(ds_a.GetShape()));
  EXPECT_TRUE(ds_b.GetShape().IsBroadcastableTo(ds.GetShape()));

  EXPECT_TRUE(ds.GetSchemaImpl().value<ObjectId>().IsExplicitSchema());

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.slice(), "b"));
  auto obj_id = ds_b.item().value<ObjectId>();
  EXPECT_THAT(ds_b_get.template values<ObjectId>(),
              ElementsAre(obj_id, obj_id, obj_id));

  ds_b = test::AllocateDataSlice(2, schema::kObject);
  EXPECT_THAT(
      EntityCreator::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}, entity_schema),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr("Common shape belonging to attribute 'a': JaggedShape(3)\n"
                    "Incompatible shape belonging to attribute 'b': "
                    "JaggedShape(2)")));
}

TYPED_TEST(CreatorTest, FromAttrs_ItemId) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);  // Both will be broadcasted to ItemId.
  auto ds_b = test::DataItem("abc");

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(3),
      shape, internal::DataItem(schema::kItemId), db);

  DataSlice ds;

  auto from_attrs_fn = [&](auto& ds_a, auto& ds_b,
                           auto& itemid) -> absl::StatusOr<DataSlice> {
    if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
      return CreatorT::FromAttrs(db, {"a", "b"}, {ds_a, ds_b},
                                 /*schema=*/std::nullopt,
                                 /*overwrite_schema=*/false, itemid);
    } else {
      return CreatorT::FromAttrs(db, {"a", "b"}, {ds_a, ds_b}, itemid);
    }
  };

  ASSERT_OK_AND_ASSIGN(ds, from_attrs_fn(ds_a, ds_b, itemid));

  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(ds.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(
                  BroadcastToShape(ds_a, ds.GetShape())->WithBag(db))));
  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(
                  BroadcastToShape(ds_b, ds.GetShape())->WithBag(db))));

  ds_a = test::AllocateDataSlice(3, schema::kObject);
  ds_b = test::AllocateDataSlice(2, schema::kObject);
  EXPECT_THAT(from_attrs_fn(ds_a, ds_b, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("cannot be expanded to shape")));
}

TYPED_TEST(CreatorTest, Shaped_WithAttrs) {
  using CreatorT = typename TestFixture::CreatorT;
  constexpr int64_t kSize = 3;
  auto shape = DataSlice::JaggedShape::FlatFromSize(kSize);
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(ds_a.GetShape()));
  EXPECT_TRUE(ds_b.GetShape().IsBroadcastableTo(ds.GetShape()));
  TestFixture::VerifyDataSliceSchema(*db, ds);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.slice(), "b"));
  auto obj_id = ds_b.item().value<ObjectId>();
  EXPECT_THAT(ds_b_get.template values<ObjectId>(),
              ElementsAre(obj_id, obj_id, obj_id));
}

TYPED_TEST(CreatorTest, Shaped_NoAutoPacking) {
  using CreatorT = typename TestFixture::CreatorT;
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);

  EXPECT_THAT(
      CreatorT::Shaped(db, DataSlice::JaggedShape::Empty(), {"a"}, {ds_a}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("must have the same or less number of dimensions as "
                         "foo, got foo.get_ndim(): 0 < values.get_ndim(): 1")));
}

TYPED_TEST(CreatorTest, Shaped_ItemId) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(shape.size(), schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(3),
      shape, internal::DataItem(schema::kItemId), db);

  DataSlice ds;
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    ASSERT_OK_AND_ASSIGN(ds,
                         CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b},
                                          /*schema=*/std::nullopt,
                                          /*overwrite_schema=*/false, itemid));
  } else {
    ASSERT_OK_AND_ASSIGN(
        ds, CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b}, itemid));
  }
  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(ds.GetAttr("a"), IsOkAndHolds(IsEquivalentTo(ds_a.WithBag(db))));
  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(IsEquivalentTo(
                  BroadcastToShape(ds_b, ds_a.GetShape())->WithBag(db))));
}

TYPED_TEST(CreatorTest, Shaped_ItemId_Overwrite) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(3),
      shape, internal::DataItem(schema::kItemId), db);

  // Initial values for attributes 'a' and 'b'.
  auto ds_a = test::AllocateDataSlice(shape.size(), schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());

  DataSlice ds;
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    ASSERT_OK_AND_ASSIGN(ds,
                         CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b},
                                          /*schema=*/std::nullopt,
                                          /*overwrite_schema=*/false, itemid));
  } else {
    ASSERT_OK_AND_ASSIGN(
        ds, CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b}, itemid));
  }

  // Overwriting is successful.
  ds_a = test::DataSlice<int>({1, 2, 3});
  ds_b = test::DataSlice<int64_t>({42, 43, 44});
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    ASSERT_OK_AND_ASSIGN(ds,
                         CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b},
                                          /*schema=*/std::nullopt,
                                          /*overwrite_schema=*/false, itemid));
  } else {
    ASSERT_OK_AND_ASSIGN(
        ds, CreatorT::Shaped(db, shape, {"a", "b"}, {ds_a, ds_b}, itemid));
  }
  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(ds.GetAttr("a"),
              IsOkAndHolds(Property(&DataSlice::slice, ElementsAre(1, 2, 3))));
  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(Property(&DataSlice::slice,
                                    ElementsAre(DataItemWith<int64_t>(42),
                                                DataItemWith<int64_t>(43),
                                                DataItemWith<int64_t>(44)))));
}

TYPED_TEST(CreatorTest, Shaped_ItemId_Error) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(2),
      DataSlice::JaggedShape::FlatFromSize(2),
      internal::DataItem(schema::kItemId), db);

  absl::StatusOr<DataSlice> res_or;
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    res_or = CreatorT::Shaped(db, shape, {"a"}, {test::DataItem(42)},
                              /*schema=*/std::nullopt,
                              /*overwrite_schema=*/false, itemid);
  } else {
    res_or = CreatorT::Shaped(db, shape, {"a"}, {test::DataItem(42)}, itemid);
  }
  EXPECT_THAT(res_or, StatusIs(absl::StatusCode::kInvalidArgument,
                               HasSubstr("different from the shape")));
}

TYPED_TEST(CreatorTest, Like_WithAttrs) {
  using CreatorT = typename TestFixture::CreatorT;
  constexpr int64_t kSize = 3;
  auto shape_and_mask_from = test::DataSlice<int>({1, std::nullopt, 2});
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());

  ASSERT_OK_AND_ASSIGN(auto ds, CreatorT::Like(db, shape_and_mask_from,
                                               {"a", "b"}, {ds_a, ds_b}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(ds_a.GetShape()));
  EXPECT_TRUE(ds_b.GetShape().IsBroadcastableTo(ds.GetShape()));
  TestFixture::VerifyDataSliceSchema(*db, ds);

  ASSERT_OK_AND_ASSIGN(auto ds_b_get, db->GetImpl().GetAttr(ds.slice(), "b"));
  auto obj_id = ds_b.item().value<ObjectId>();
  EXPECT_THAT(ds_b_get.template values<ObjectId>(),
              ElementsAre(obj_id, std::nullopt, obj_id));
}

TYPED_TEST(CreatorTest, Like_EmptyItem) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape_and_mask_from = test::DataItem(internal::DataItem());
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreatorT::Like(db, shape_and_mask_from, {"a"}, {ds_a}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds, Property(&DataSlice::item, internal::MissingValue()));
  TestFixture::VerifyDataSliceSchema(*db, ds);
}

TYPED_TEST(CreatorTest, Like_EmptySlice) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape_and_mask_from = test::EmptyDataSlice(
      DataSlice::JaggedShape::FlatFromSize(3), schema::kInt32);
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataItem(42);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreatorT::Like(db, shape_and_mask_from, {"a"}, {ds_a}));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds,
              Property(&DataSlice::slice,
                       ElementsAre(std::nullopt, std::nullopt, std::nullopt)));
  TestFixture::VerifyDataSliceSchema(*db, ds);
}

TYPED_TEST(CreatorTest, Like_NoAutoPacking) {
  using CreatorT = typename TestFixture::CreatorT;
  constexpr int64_t kSize = 3;
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::AllocateDataSlice(kSize, schema::kObject);

  EXPECT_THAT(CreatorT::Like(db, test::DataItem(42), {"a"}, {ds_a}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("must have the same or less number of "
                                 "dimensions as foo, got foo.get_ndim(): 0 < "
                                 "values.get_ndim(): 1")));
}

TYPED_TEST(CreatorTest, Like_ItemId) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();
  auto ds_a = test::DataSlice<int>({1, 2, 3});
  auto ds_b = test::DataSlice<int64_t>({42, 43, 44});

  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(3),
      shape, internal::DataItem(schema::kItemId), db);

  DataSlice ds;
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    ASSERT_OK_AND_ASSIGN(
        ds, CreatorT::Like(db, shape_and_mask_from, {"a", "b"}, {ds_a, ds_b},
                           /*schema=*/std::nullopt, /*overwrite_schema=*/false,
                           itemid));
  } else {
    ASSERT_OK_AND_ASSIGN(ds, CreatorT::Like(db, shape_and_mask_from, {"a", "b"},
                                            {ds_a, ds_b}, itemid));
  }
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
  EXPECT_THAT(ds.GetAttr("a"),
              IsOkAndHolds(Property(&DataSlice::slice,
                                    ElementsAre(1, 2, std::nullopt))));
  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(Property(&DataSlice::slice,
                                    ElementsAre(DataItemWith<int64_t>(42),
                                                DataItemWith<int64_t>(43),
                                                std::nullopt))));
}

TYPED_TEST(CreatorTest, Like_ItemId_Overwrite) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(3),
      shape, internal::DataItem(schema::kItemId), db);

  // Initial values for attributes 'a' and 'b'.
  auto ds_a = test::AllocateDataSlice(shape.size(), schema::kObject);
  auto ds_b = test::DataItem(internal::AllocateSingleObject());

  DataSlice ds;
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    ASSERT_OK_AND_ASSIGN(
        ds, CreatorT::Like(db, shape_and_mask_from, {"a", "b"}, {ds_a, ds_b},
                           /*schema=*/std::nullopt, /*overwrite_schema=*/false,
                           itemid));
  } else {
    ASSERT_OK_AND_ASSIGN(ds, CreatorT::Like(db, shape_and_mask_from, {"a", "b"},
                                            {ds_a, ds_b}, itemid));
  }

  // Overwriting is successful.
  ds_a = test::DataSlice<int>({1, 2, 3});
  ds_b = test::DataSlice<int64_t>({42, 43, 44});
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    ASSERT_OK_AND_ASSIGN(
        ds, CreatorT::Like(db, shape_and_mask_from, {"a", "b"}, {ds_a, ds_b},
                           /*schema=*/std::nullopt, /*overwrite_schema=*/false,
                           itemid));
  } else {
    ASSERT_OK_AND_ASSIGN(ds, CreatorT::Like(db, shape_and_mask_from, {"a", "b"},
                                            {ds_a, ds_b}, itemid));
  }
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
  EXPECT_THAT(ds.GetAttr("a"),
              IsOkAndHolds(Property(&DataSlice::slice,
                                    ElementsAre(1, 2, std::nullopt))));
  EXPECT_THAT(ds.GetAttr("b"),
              IsOkAndHolds(Property(&DataSlice::slice,
                                    ElementsAre(DataItemWith<int64_t>(42),
                                                DataItemWith<int64_t>(43),
                                                std::nullopt))));
}

TYPED_TEST(CreatorTest, Like_ItemId_Error) {
  using CreatorT = typename TestFixture::CreatorT;
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::AllocateEmptyObjects(2),
      DataSlice::JaggedShape::FlatFromSize(2),
      internal::DataItem(schema::kItemId), db);

  absl::StatusOr<DataSlice> res_or;
  if constexpr (std::is_same_v<CreatorT, EntityCreator>) {
    res_or = CreatorT::Like(
        db, shape_and_mask_from, {"a"}, {test::DataItem(42)},
        /*schema=*/std::nullopt, /*overwrite_schema=*/false, itemid);
  } else {
    res_or = CreatorT::Like(db, shape_and_mask_from, {"a"},
                            {test::DataItem(42)}, itemid);
  }
  EXPECT_THAT(res_or, StatusIs(absl::StatusCode::kInvalidArgument,
                               HasSubstr("different from the shape")));
}

TEST(ObjectFactoriesTest, CreateEmptyList) {
  auto db = DataBag::EmptyMutable();

  {
    // Scalar, no schema.
    ASSERT_OK_AND_ASSIGN(auto ds, CreateEmptyList(db));
    EXPECT_THAT(ds.item(),
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
    EXPECT_EQ(ds.GetBag(), db);
    EXPECT_EQ(ds.GetShape().rank(), 0);
    EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
                IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  }
  {
    // Scalar, int32 schema.
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateEmptyList(db, /*schema=*/std::nullopt,
                                         test::Schema(schema::kInt32)));
    EXPECT_THAT(ds.item(),
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
    EXPECT_EQ(ds.GetBag(), db);
    EXPECT_EQ(ds.GetShape().rank(), 0);
    EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
                IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  }
}

TEST(ObjectFactoriesTest, CreateEmptyList_ItemId) {
  auto db = DataBag::EmptyMutable();

  {
    // DataItem.
    auto itemid = *DataSlice::Create(
        internal::DataItem(internal::AllocateSingleList()),
        internal::DataItem(schema::kItemId));
    ASSERT_OK_AND_ASSIGN(auto ds, CreateEmptyList(db, /*schema=*/std::nullopt,
                                                  /*item_schema=*/std::nullopt,
                                                  itemid));
    EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
                IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
    EXPECT_THAT(ds.item(),
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
    EXPECT_EQ(ds.item(), itemid.item());
  }
  {
    // DataSlice.
    auto shape = DataSlice::JaggedShape::FlatFromSize(2);
    auto itemid = *DataSlice::Create(
        internal::DataSliceImpl::ObjectsFromAllocation(
            internal::AllocateLists(2), 2), shape,
        internal::DataItem(schema::kItemId));
    ASSERT_OK_AND_ASSIGN(auto ds, CreateEmptyList(db, /*schema=*/std::nullopt,
                                                  /*item_schema=*/std::nullopt,
                                                  itemid));

    EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
                IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
    EXPECT_THAT(ds.GetShape(), IsEquivalentTo(itemid.GetShape()));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
    EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
    EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
  }
}

TEST(ObjectFactoriesTest, CreateList_ClearsItemId) {
  auto parent_db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(1);
  ASSERT_OK_AND_ASSIGN(auto values_shape,
                       shape.AddDims({test::EdgeFromSplitPoints({0, 3})}));
  auto values = test::DataSlice<int>({1, 2, 3}, values_shape, parent_db);
  ASSERT_OK_AND_ASSIGN(auto l1, CreateListShaped(parent_db, shape, values));
  ASSERT_OK_AND_ASSIGN(auto itemid,
                       l1.WithSchema(test::Schema(schema::kItemId)));

  ASSERT_OK_AND_ASSIGN(auto child_db, parent_db->Fork());

  ASSERT_OK_AND_ASSIGN(auto l_new,
                       CreateEmptyList(child_db, /*schema=*/std::nullopt,
                                       /*item_schema=*/std::nullopt, itemid));
  ASSERT_OK_AND_ASSIGN(auto exploded_new, l_new.ExplodeList(0, std::nullopt));
  EXPECT_THAT(exploded_new.slice(), ElementsAre());
}

TEST(ObjectFactoriesTest, CreateEmptyList_ItemId_Error) {
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataItem(internal::AllocateSingleDict()),
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateEmptyList(db, /*schema=*/std::nullopt,
                              /*item_schema=*/std::nullopt, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("requires List ItemIds")));

  itemid = *DataSlice::Create(
      internal::DataItem(internal::AllocateSingleList()),
      internal::DataItem(schema::kObject), db);
  EXPECT_THAT(CreateEmptyList(db, /*schema=*/std::nullopt,
                              /*item_schema=*/std::nullopt, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected ITEMID schema, got OBJECT")));

  auto list_id = internal::AllocateSingleList();
  itemid = *DataSlice::Create(
      internal::DataSliceImpl::Create(
          CreateDenseArray<ObjectId>({list_id, list_id})),
      DataSlice::JaggedShape::FlatFromSize(2),
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateEmptyList(db, /*schema=*/std::nullopt,
                              /*item_schema=*/std::nullopt, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("`itemid` cannot have duplicate ItemIds")));
}

TEST(ObjectFactoriesTest, CreateListsFromLastDimension) {
  auto db = DataBag::EmptyMutable();

  {
    // Scalar, deduce schema from values.
    auto shape = DataSlice::JaggedShape::FlatFromSize(3);
    auto values = test::DataSlice<int>({1, 2, 3}, shape, db);
    ASSERT_OK_AND_ASSIGN(auto ds, CreateListsFromLastDimension(db, values));
    EXPECT_THAT(ds.item(),
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
    EXPECT_EQ(ds.GetBag(), db);
    EXPECT_EQ(ds.GetShape().rank(), 0);
    EXPECT_THAT(ds.ExplodeList(0, std::nullopt),
                IsOkAndHolds(Property(
                    &DataSlice::slice,
                    ElementsAre(DataItemWith<int>(1), DataItemWith<int>(2),
                                DataItemWith<int>(3)))));
    EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
                IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  }
  {
    // Scalar, int32 values, int64 schema.
    auto shape = DataSlice::JaggedShape::FlatFromSize(3);
    auto values = test::DataSlice<int>({1, 2, 3}, shape, db);
    EXPECT_EQ(values.GetSchemaImpl(), schema::kInt32);
    ASSERT_OK_AND_ASSIGN(auto ds, CreateListsFromLastDimension(
                                      db, values, /*schema=*/std::nullopt,
                                      test::Schema(schema::kInt64)));
    EXPECT_THAT(ds.item(),
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
    EXPECT_EQ(ds.GetBag(), db);
    EXPECT_EQ(ds.GetShape().rank(), 0);
    EXPECT_THAT(ds.ExplodeList(0, std::nullopt),
                IsOkAndHolds(Property(&DataSlice::slice,
                                      ElementsAre(DataItemWith<int64_t>(1),
                                                  DataItemWith<int64_t>(2),
                                                  DataItemWith<int64_t>(3)))));
    EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
                IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  }
  {
    // Scalar, text values, int32 schema.
    auto shape = DataSlice::JaggedShape::FlatFromSize(3);
    auto values =
        test::DataSlice<arolla::Text>({"foo", "bar", "baz"}, shape, db);
    EXPECT_EQ(values.GetSchemaImpl(), schema::kString);
    EXPECT_THAT(
        CreateListsFromLastDimension(db, values, /*schema=*/std::nullopt,
                                     test::Schema(schema::kInt32)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("the schema for list items is incompatible")));
  }
}

TEST(ObjectFactoriesTest, CreateListsFromLastDimension_FromDataSlice) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 3, 5})}));
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5}, shape, db);

  {
    // int32 values, int32 schema.
    ASSERT_OK_AND_ASSIGN(auto lists, CreateListsFromLastDimension(
                                         db, values, /*schema=*/std::nullopt,
                                         test::Schema(schema::kInt32)));

    EXPECT_EQ(lists.GetShape().rank(), 1);
    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists.GetSchemaImpl(), Eq(schema::kInt32));
    EXPECT_THAT(values.slice(), IsEquivalentTo(exploded_lists.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    // int32 values, int64 schema.
    ASSERT_OK_AND_ASSIGN(auto lists, CreateListsFromLastDimension(
                                         db, values, /*schema=*/std::nullopt,
                                         test::Schema(schema::kInt64)));

    EXPECT_EQ(lists.GetShape().rank(), 1);
    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists.slice(),
                ElementsAre(DataItemWith<int64_t>(1), DataItemWith<int64_t>(2),
                            DataItemWith<int64_t>(3), DataItemWith<int64_t>(4),
                            DataItemWith<int64_t>(5)));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    // int32 values, object schema.
    ASSERT_OK_AND_ASSIGN(auto lists, CreateListsFromLastDimension(
                                         db, values, /*schema=*/std::nullopt,
                                         test::Schema(schema::kObject)));

    EXPECT_EQ(lists.GetShape().rank(), 1);
    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    EXPECT_THAT(values.slice(), IsEquivalentTo(exploded_lists.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    // int32 values, no schema.
    ASSERT_OK_AND_ASSIGN(auto lists, CreateListsFromLastDimension(db, values));

    EXPECT_EQ(lists.GetShape().rank(), 1);
    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists.GetSchemaImpl(), Eq(schema::kInt32));
    EXPECT_THAT(exploded_lists.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    EXPECT_THAT(
        CreateListsFromLastDimension(db, values, /*schema=*/std::nullopt,
                                     test::Schema(schema::kString)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("the schema for list items is incompatible")));
  }
  {
    EXPECT_THAT(
        CreateListsFromLastDimension(db, test::DataItem(57),
                                     /*schema=*/std::nullopt,
                                     test::Schema(schema::kFloat32)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("creating a list from values requires at least one "
                           "dimension")));
  }
}

TEST(ObjectFactoriesTest, CreateListsFromLastDimension_ItemId) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 3, 5})}));
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5}, shape, db);

  ASSERT_OK_AND_ASSIGN(
      auto itemid,
      DataSlice::Create(
          internal::DataSliceImpl::ObjectsFromAllocation(
              internal::AllocateLists(2), 2),
          DataSlice::JaggedShape::FlatFromSize(2),
          internal::DataItem(schema::kItemId)));

  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateListsFromLastDimension(db, values,
                                            /*schema=*/std::nullopt,
                                            /*item_schema=*/std::nullopt,
                                            itemid));
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(itemid.GetShape()));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
}

TEST(ObjectFactoriesTest, Implode) {
  auto db = DataBag::EmptyMutable();

  // values: [[1, 2, 3], [4, 5]]
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 3, 5})}));
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5}, shape, db);

  {
    // ndim=-1, same db
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db, values, -1));
    EXPECT_EQ(lists.GetShape().rank(), 0);
    EXPECT_EQ(lists.GetBag(), db);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists1,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto exploded_lists2,
                         exploded_lists1.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists2.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists2.GetShape()));
  }
  {
    // ndim=-1, new db
    auto db2 = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db2, values, -1));
    EXPECT_EQ(lists.GetShape().rank(), 0);
    EXPECT_EQ(lists.GetBag(), db2);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists1,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto exploded_lists2,
                         exploded_lists1.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists2.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists2.GetShape()));
  }
  {
    // ndim=0, same db
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db, values, 0));
    EXPECT_EQ(lists.GetShape().rank(), 2);
    EXPECT_EQ(lists.GetBag(), db);

    EXPECT_EQ(lists.GetShape().rank(), 2);
    EXPECT_THAT(lists.GetSchemaImpl(), Eq(schema::kInt32));
    EXPECT_THAT(lists.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(lists.GetShape()));
  }
  {
    // ndim=0, new db
    auto db2 = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db2, values, 0));
    EXPECT_EQ(lists.GetShape().rank(), 2);
    EXPECT_EQ(lists.GetBag(), db2);

    EXPECT_THAT(lists.GetSchemaImpl(), Eq(schema::kInt32));
    EXPECT_THAT(lists.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(lists.GetShape()));
  }
  {
    // ndim=1, same db
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db, values, 1));
    EXPECT_EQ(lists.GetShape().rank(), 1);
    EXPECT_EQ(lists.GetBag(), db);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    // ndim=1, new db
    auto db2 = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db2, values, 1));
    EXPECT_EQ(lists.GetShape().rank(), 1);
    EXPECT_EQ(lists.GetBag(), db2);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    // ndim=2, same db
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db, values, 2));
    EXPECT_EQ(lists.GetShape().rank(), 0);
    EXPECT_EQ(lists.GetBag(), db);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists1,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto exploded_lists2,
                         exploded_lists1.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists2.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists2.GetShape()));
  }
  {
    // ndim=2, new db
    auto db2 = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto lists,
                         Implode(db2, values, 2));
    EXPECT_EQ(lists.GetShape().rank(), 0);
    EXPECT_EQ(lists.GetBag(), db2);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists1,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto exploded_lists2,
                         exploded_lists1.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists2.slice(), ElementsAreArray(values.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists2.GetShape()));
  }
  {
    // ndim=3, same db
    EXPECT_THAT(
        Implode(db, values, 3),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("cannot implode 'x' to fold the last 3 dimension(s) "
                           "because 'x' only has 2 dimensions")));
  }
  {
    // itemid, ndim=1
    auto itemid = *DataSlice::Create(
        internal::DataSliceImpl::ObjectsFromAllocation(
            internal::AllocateLists(2), 2),
        DataSlice::JaggedShape::FlatFromSize(2),
        internal::DataItem(schema::kItemId));
    ASSERT_OK_AND_ASSIGN(auto lists, Implode(db, values, /*ndim=*/1, itemid));
    EXPECT_EQ(lists.GetShape().rank(), 1);
    EXPECT_THAT(lists.slice(), ElementsAreArray(itemid.slice()));
    EXPECT_THAT(lists.ExplodeList(0, std::nullopt),
                IsOkAndHolds(IsEquivalentTo(values.WithBag(db))));
  }
  auto itemid = *DataSlice::Create(
      internal::DataItem(internal::AllocateSingleList()),
      internal::DataItem(schema::kItemId));
  {
    // itemid, ndim=2
    ASSERT_OK_AND_ASSIGN(auto lists, Implode(db, values, /*ndim=*/2, itemid));
    EXPECT_EQ(lists.GetShape().rank(), 0);

    // Root itemids match the input itemids.
    ASSERT_OK_AND_ASSIGN(
        auto root_itemids,
        lists.WithSchema(test::Schema(schema::kItemId)));
    EXPECT_THAT(root_itemids.WithBag(nullptr), IsEquivalentTo(itemid));

    // Spot-check values to ensure that itemids haven't collided.
    ASSERT_OK_AND_ASSIGN(auto exploded_lists_1,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto exploded_lists_2,
                         exploded_lists_1.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists_2.slice(), ElementsAreArray(values.slice()));

    // Structural uniqueness: items within nested level are distinct.
    EXPECT_EQ(exploded_lists_1.size(), 2);
    EXPECT_NE(exploded_lists_1.slice().values<ObjectId>()[0],
              exploded_lists_1.slice().values<ObjectId>()[1]);

    // Determinism: calling with the same itemid produces identical nested
    // lists.
    auto db_same = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto lists_same,
                         Implode(db_same, values, /*ndim=*/2, itemid));
    EXPECT_THAT(lists.WithBag(nullptr),
                IsEquivalentTo(lists_same.WithBag(nullptr)));

    ASSERT_OK_AND_ASSIGN(auto exploded_same_1,
                         lists_same.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists_1.WithBag(nullptr),
                IsEquivalentTo(exploded_same_1.WithBag(nullptr)));

    // Independence: calling with a different itemid constructs different
    // nested lists.
    ASSERT_OK_AND_ASSIGN(
        auto itemid_other,
        DataSlice::Create(internal::DataItem(internal::AllocateSingleList()),
                          internal::DataItem(schema::kItemId)));
    ASSERT_OK_AND_ASSIGN(auto lists_other,
                         Implode(db, values, /*ndim=*/2, itemid_other));
    ASSERT_OK_AND_ASSIGN(auto exploded_other_1,
                         lists_other.ExplodeList(0, std::nullopt));
    EXPECT_THAT(exploded_lists_1.WithBag(nullptr),
                Not(IsEquivalentTo(exploded_other_1.WithBag(nullptr))));
  }
    // itemid, ndim=0
    EXPECT_THAT(
        Implode(db, values, 0, itemid),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("does not accept 'itemid' argument when ndim==0")));
}

TEST(ObjectFactoriesTest, ConcatLists_NoInputs) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto result, ConcatLists(db, {}));
  EXPECT_EQ(result.GetShape().rank(), 0);
  EXPECT_EQ(result.GetBag(), db);
  EXPECT_THAT(result.item(),
              DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
  EXPECT_THAT(result.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, ConcatLists_InputsAreNotLists) {
  auto db = DataBag::EmptyMutable();

  // values: [1, 2, 3]
  auto values = test::DataSlice<int>(
      {1, 2, 3}, DataSlice::JaggedShape::FlatFromSize(3), db);

  EXPECT_THAT(
      ConcatLists(db, {values}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "concat_lists expects all input slices to contain lists"));
}

TEST(ObjectFactoriesTest, ConcatLists) {
  // values1: [[1, 2, 3], [4, 5]]
  auto db1 = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape1,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 3, 5})}));
  auto values1 = test::DataSlice<int>({1, 2, 3, 4, 5}, shape1);
  ASSERT_OK_AND_ASSIGN(values1, Implode(db1, values1, 1));

  // values2: [[6, 7], [8, 9]]
  auto db2 = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape2,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 2, 4})}));
  auto values2 = test::DataSlice<int>({6, 7, 8, 9}, shape2);
  ASSERT_OK_AND_ASSIGN(values2, Implode(db2, values2, 1));

  auto db3 = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto result, ConcatLists(db3, {values1, values2}));

  EXPECT_EQ(result.GetBag(), db3);
  EXPECT_THAT(result.slice(),
              ElementsAre(
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
                DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
  EXPECT_THAT(result.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));

  // values3: [[1, 2, 3, 6, 7], [4, 5, 8, 9]]
  ASSERT_OK_AND_ASSIGN(auto shape3,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 5, 9})}));
  auto values3 = test::DataSlice<int>({1, 2, 3, 6, 7, 4, 5, 8, 9}, shape3);

  EXPECT_THAT(result.ExplodeList(0, std::nullopt)->WithBag(nullptr),
              IsEquivalentTo(values3));
}

TEST(ObjectFactoriesTest, CreateListShaped) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateListShaped(db, shape, /*values=*/std::nullopt,
                       /*schema=*/std::nullopt, test::Schema(schema::kInt32)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
}

TEST(ObjectFactoriesTest, CreateListShaped_WithValues) {
  auto db = DataBag::EmptyMutable();

  auto shape = DataSlice::JaggedShape::FlatFromSize(2);
  ASSERT_OK_AND_ASSIGN(auto values_shape,
                       shape.AddDims({test::EdgeFromSplitPoints({0, 1, 3})}));
  auto values = test::DataSlice<int>({1, 2, 3}, values_shape, db);

  ASSERT_OK_AND_ASSIGN(auto ds, CreateListShaped(db, shape, values));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  // Deduced from values.
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.ExplodeList(0, std::nullopt),
              IsOkAndHolds(Property(&DataSlice::slice, ElementsAre(1, 2, 3))));
}

TEST(ObjectFactoriesTest, CreateListShaped_ListSchema) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto list_schema,
      CreateListSchema(schema_db, test::Schema(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateListShaped(db, shape,
                                        /*values=*/test::DataSlice<int>({1, 2}),
                                        /*schema=*/list_schema));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
}

TEST(ObjectFactoriesTest, CreateListShaped_ListSchema_Adopt) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity_schema,
      CreateEntitySchema(schema_db, {"a"}, {test::Schema(schema::kInt32)}));
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto list_schema,
                         CreateListSchema(schema_db, entity_schema));
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateListShaped(db, shape, /*values=*/std::nullopt,
                                          /*schema=*/list_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto list_items, ds.ExplodeList(0, std::nullopt));
    EXPECT_THAT(list_items.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, list_items.GetShape(), db))));
  }
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateListShaped(db, shape, /*values=*/std::nullopt,
                                          /*schema=*/std::nullopt,
                                          /*item_schema=*/entity_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto list_items, ds.ExplodeList(0, std::nullopt));
    EXPECT_THAT(list_items.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, list_items.GetShape(), db))));
  }
}

TEST(ObjectFactoriesTest, CreateListShaped_ListSchemaError) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::Empty();

  EXPECT_THAT(CreateListShaped(db, shape, /*values=*/std::nullopt,
                               /*schema=*/test::Schema(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected List schema, got INT32")));

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto list_schema,
      CreateListSchema(schema_db, test::Schema(schema::kInt32)));

  EXPECT_THAT(
      CreateListShaped(db, shape, test::DataSlice<arolla::Text>({"abc", "xyz"}),
                       list_schema),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("schema for list items is incompatible")));
}

TEST(ObjectFactoriesTest, CreateNestedList) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 2, 3}),
                            test::EdgeFromSplitPoints({0, 2, 3, 5})}));
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5}, shape, db);

  {
    ASSERT_OK_AND_ASSIGN(auto lists,
                         CreateNestedList(db, values, /*schema=*/std::nullopt,
                                          test::Schema(schema::kInt32)));

    EXPECT_EQ(lists.GetShape().rank(), 0);

    ASSERT_OK_AND_ASSIGN(auto item_schema,
                         lists.GetSchema().GetAttr("__items__"));
    ASSERT_OK_AND_ASSIGN(item_schema, item_schema.GetAttr("__items__"));
    ASSERT_OK_AND_ASSIGN(item_schema, item_schema.GetAttr("__items__"));
    EXPECT_EQ(item_schema.item(), schema::kInt32);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(exploded_lists,
                         exploded_lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(exploded_lists,
                         exploded_lists.ExplodeList(0, std::nullopt));
    EXPECT_EQ(exploded_lists.GetSchemaImpl(), schema::kInt32);
    EXPECT_THAT(values.slice(), IsEquivalentTo(exploded_lists.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    ASSERT_OK_AND_ASSIGN(auto list_schema_1,
                         CreateListSchema(db, test::Schema(schema::kInt32)));
    ASSERT_OK_AND_ASSIGN(auto list_schema_2,
                         CreateListSchema(db, list_schema_1));
    ASSERT_OK_AND_ASSIGN(auto list_schema_3,
                         CreateListSchema(db, list_schema_2));

    ASSERT_OK_AND_ASSIGN(auto lists,
                         CreateNestedList(db, values, list_schema_3,
                                          /*item_schema=*/std::nullopt));

    EXPECT_EQ(lists.GetShape().rank(), 0);
    EXPECT_THAT(lists.GetSchema(), IsEquivalentTo(list_schema_3));

    ASSERT_OK_AND_ASSIGN(auto item_schema,
                         lists.GetSchema().GetAttr("__items__"));
    ASSERT_OK_AND_ASSIGN(item_schema, item_schema.GetAttr("__items__"));
    ASSERT_OK_AND_ASSIGN(item_schema, item_schema.GetAttr("__items__"));
    EXPECT_EQ(item_schema.item(), schema::kInt32);

    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(exploded_lists,
                         exploded_lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(exploded_lists,
                         exploded_lists.ExplodeList(0, std::nullopt));
    EXPECT_EQ(exploded_lists.GetSchemaImpl(), schema::kInt32);
    EXPECT_THAT(values.slice(), IsEquivalentTo(exploded_lists.slice()));
    EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
  }
  {
    EXPECT_THAT(
        CreateNestedList(db, values, /*schema=*/std::nullopt,
                         test::Schema(schema::kString)),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("the schema for list items is incompatible")));
  }
}

TEST(ObjectFactoriesTest, CreateNestedList_Casting) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 2, 3}),
                            test::EdgeFromSplitPoints({0, 2, 3, 5})}));

  // Case 1: Casting succeeds (INT32 -> FLOAT32)
  {
    auto values = test::DataSlice<int>({1, 2, 3, 4, 5}, shape, db);
    ASSERT_OK_AND_ASSIGN(auto list_schema_1,
                         CreateListSchema(db, test::Schema(schema::kFloat32)));
    ASSERT_OK_AND_ASSIGN(auto list_schema_2,
                         CreateListSchema(db, list_schema_1));
    ASSERT_OK_AND_ASSIGN(auto list_schema_3,
                         CreateListSchema(db, list_schema_2));

    ASSERT_OK_AND_ASSIGN(auto lists,
                         CreateNestedList(db, values, list_schema_3,
                                          /*item_schema=*/std::nullopt));
    ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                         lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(exploded_lists,
                         exploded_lists.ExplodeList(0, std::nullopt));
    ASSERT_OK_AND_ASSIGN(exploded_lists,
                         exploded_lists.ExplodeList(0, std::nullopt));
    EXPECT_EQ(exploded_lists.GetSchemaImpl(), schema::kFloat32);
    EXPECT_THAT(exploded_lists,
                IsEquivalentTo(test::DataSlice<float>(
                    {1.0f, 2.0f, 3.0f, 4.0f, 5.0f}, shape, db)));
  }

  // Case 2: Casting fails (FLOAT64 -> INT32)
  {
    auto values = test::DataSlice<double>({1.5, 2.5, 3.5, 4.5, 5.5}, shape, db);
    ASSERT_OK_AND_ASSIGN(auto list_schema_1,
                         CreateListSchema(db, test::Schema(schema::kInt32)));
    ASSERT_OK_AND_ASSIGN(auto list_schema_2,
                         CreateListSchema(db, list_schema_1));
    ASSERT_OK_AND_ASSIGN(auto list_schema_3,
                         CreateListSchema(db, list_schema_2));

    EXPECT_THAT(
        CreateNestedList(db, values, list_schema_3,
                         /*item_schema=*/std::nullopt),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("the schema for list items is incompatible")));
  }
}

TEST(ObjectFactoriesTest, CreateNestedList_ItemSchema_Adopt) {
  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity_schema,
      CreateEntitySchema(schema_db, {"a"}, {test::Schema(schema::kInt32)}));
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(1).AddDims(
                           {test::EdgeFromSplitPoints({0, 1}),
                            test::EdgeFromSplitPoints({0, 1})}));
  ASSERT_OK_AND_ASSIGN(
      auto values, EntityCreator::Shaped(schema_db, shape, {"a"},
                                         {test::DataItem(42)}, entity_schema));

  auto target_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateNestedList(target_db, values, /*schema=*/std::nullopt,
                                /*item_schema=*/entity_schema));
  EXPECT_EQ(ds.GetBag(), target_db);
  ASSERT_OK_AND_ASSIGN(auto exploded_1, ds.ExplodeList(0, std::nullopt));
  ASSERT_OK_AND_ASSIGN(auto exploded_2,
                       exploded_1.ExplodeList(0, std::nullopt));
  ASSERT_OK_AND_ASSIGN(auto exploded_3,
                       exploded_2.ExplodeList(0, std::nullopt));
  EXPECT_THAT(exploded_3.GetAttr("a"),
              IsOkAndHolds(IsEquivalentTo(test::DataSlice<int>(
                  {42}, exploded_3.GetShape(), target_db))));
}

TEST(ObjectFactoriesTest, CreateNestedList_ItemId_Nested) {
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 2, 3}),
                            test::EdgeFromSplitPoints({0, 2, 3, 5})}));
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5}, shape, db);

  ASSERT_OK_AND_ASSIGN(
      auto itemid,
      DataSlice::Create(internal::DataItem(internal::AllocateSingleList()),
                        internal::DataItem(schema::kItemId)));

  ASSERT_OK_AND_ASSIGN(auto lists,
                       CreateNestedList(db, values, /*schema=*/std::nullopt,
                                        /*item_schema=*/std::nullopt, itemid));
  EXPECT_THAT(lists.item(),
              DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
  // Root itemids match the input itemids.
  ASSERT_OK_AND_ASSIGN(
      auto root_itemids_nested,
      lists.WithSchema(test::Schema(schema::kItemId)));
  EXPECT_THAT(root_itemids_nested.WithBag(nullptr), IsEquivalentTo(itemid));

  ASSERT_OK_AND_ASSIGN(auto item_schema,
                       lists.GetSchema().GetAttr("__items__"));
  ASSERT_OK_AND_ASSIGN(item_schema, item_schema.GetAttr("__items__"));
  ASSERT_OK_AND_ASSIGN(item_schema, item_schema.GetAttr("__items__"));
  EXPECT_EQ(item_schema.item(), schema::kInt32);

  // Spot-check leaf values.
  ASSERT_OK_AND_ASSIGN(auto exploded_lists_1,
                       lists.ExplodeList(0, std::nullopt));
  ASSERT_OK_AND_ASSIGN(auto exploded_lists_2,
                       exploded_lists_1.ExplodeList(0, std::nullopt));
  ASSERT_OK_AND_ASSIGN(auto exploded_lists_3,
                       exploded_lists_2.ExplodeList(0, std::nullopt));
  EXPECT_EQ(exploded_lists_3.GetSchemaImpl(), schema::kInt32);
  EXPECT_THAT(values.slice(), IsEquivalentTo(exploded_lists_3.slice()));
  EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists_3.GetShape()));

  // Structural uniqueness checks.
  EXPECT_EQ(exploded_lists_1.size(), 2);
  exploded_lists_1.slice().values<ObjectId>().ForEach(
      [&](int64_t id, bool present, ObjectId object_id) {
        if (present) {
          EXPECT_TRUE(object_id.IsList());
        }
      });
  EXPECT_NE(exploded_lists_1.slice().values<ObjectId>()[0],
            exploded_lists_1.slice().values<ObjectId>()[1]);

  EXPECT_EQ(exploded_lists_2.size(), 3);
  exploded_lists_2.slice().values<ObjectId>().ForEach(
      [&](int64_t id, bool present, ObjectId object_id) {
        if (present) {
          EXPECT_TRUE(object_id.IsList());
        }
      });
  EXPECT_NE(exploded_lists_2.slice().values<ObjectId>()[0],
            exploded_lists_2.slice().values<ObjectId>()[1]);

  // Determinism tests.
  auto db2 = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(auto lists2,
                       CreateNestedList(db2, values, /*schema=*/std::nullopt,
                                        /*item_schema=*/std::nullopt, itemid));
  EXPECT_THAT(lists.WithBag(nullptr),
              IsEquivalentTo(lists2.WithBag(nullptr)));

  ASSERT_OK_AND_ASSIGN(auto exploded_lists_1_same,
                       lists2.ExplodeList(0, std::nullopt));
  EXPECT_THAT(exploded_lists_1.WithBag(nullptr),
              IsEquivalentTo(exploded_lists_1_same.WithBag(nullptr)));

  ASSERT_OK_AND_ASSIGN(auto exploded_lists_2_same,
                       exploded_lists_1_same.ExplodeList(0, std::nullopt));
  EXPECT_THAT(exploded_lists_2.WithBag(nullptr),
              IsEquivalentTo(exploded_lists_2_same.WithBag(nullptr)));

  // Independence tests.
  ASSERT_OK_AND_ASSIGN(
      auto itemid_other,
      DataSlice::Create(internal::DataItem(internal::AllocateSingleList()),
                        internal::DataItem(schema::kItemId)));
  ASSERT_OK_AND_ASSIGN(
      auto lists_other,
      CreateNestedList(db, values, /*schema=*/std::nullopt,
                       /*item_schema=*/std::nullopt, itemid_other));
  ASSERT_OK_AND_ASSIGN(auto exploded_lists_1_other,
                       lists_other.ExplodeList(0, std::nullopt));
  ASSERT_OK_AND_ASSIGN(auto exploded_lists_2_other,
                       exploded_lists_1_other.ExplodeList(0, std::nullopt));

  EXPECT_THAT(exploded_lists_1.WithBag(nullptr),
              Not(IsEquivalentTo(exploded_lists_1_other.WithBag(nullptr))));
  EXPECT_THAT(exploded_lists_2.WithBag(nullptr),
              Not(IsEquivalentTo(exploded_lists_2_other.WithBag(nullptr))));
}


TEST(ObjectFactoriesTest, CreateNestedList_ItemId_Flat) {
  auto db = DataBag::EmptyMutable();
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5});

  ASSERT_OK_AND_ASSIGN(
      auto itemid,
      DataSlice::Create(internal::DataItem(internal::AllocateSingleList()),
                        internal::DataItem(schema::kItemId)));

  ASSERT_OK_AND_ASSIGN(auto lists,
                       CreateNestedList(db, values, /*schema=*/std::nullopt,
                                        /*item_schema=*/std::nullopt, itemid));
  EXPECT_THAT(lists.item(),
              DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
  ASSERT_OK_AND_ASSIGN(
      auto root_itemids_flat,
      lists.WithSchema(test::Schema(schema::kItemId)));
  EXPECT_THAT(root_itemids_flat.WithBag(nullptr), IsEquivalentTo(itemid));

  ASSERT_OK_AND_ASSIGN(auto item_schema,
                       lists.GetSchema().GetAttr("__items__"));
  EXPECT_EQ(item_schema.item(), schema::kInt32);

  ASSERT_OK_AND_ASSIGN(auto exploded_lists,
                       lists.ExplodeList(0, std::nullopt));
  EXPECT_EQ(exploded_lists.GetSchemaImpl(), schema::kInt32);
  EXPECT_THAT(values.slice(), IsEquivalentTo(exploded_lists.slice()));
  EXPECT_THAT(values.GetShape(), IsEquivalentTo(exploded_lists.GetShape()));
}

TEST(ObjectFactoriesTest, CreateNestedList_ItemId_ShapeError) {
  auto db = DataBag::EmptyMutable();
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5});

  ASSERT_OK_AND_ASSIGN(
      auto itemid,
      DataSlice::Create(internal::DataSliceImpl::ObjectsFromAllocation(
                            internal::AllocateLists(2), 2),
                        DataSlice::JaggedShape::FlatFromSize(2),
                        internal::DataItem(schema::kItemId)));

  EXPECT_THAT(CreateNestedList(db, values, /*schema=*/std::nullopt,
                               /*item_schema=*/std::nullopt, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("different from the shape")));

  ASSERT_OK_AND_ASSIGN(auto shape,
                       DataSlice::JaggedShape::FlatFromSize(2).AddDims(
                           {test::EdgeFromSplitPoints({0, 2, 3}),
                            test::EdgeFromSplitPoints({0, 2, 3, 5})}));
  ASSERT_OK_AND_ASSIGN(values, values.Reshape(shape));

  EXPECT_THAT(CreateNestedList(db, values, /*schema=*/std::nullopt,
                               /*item_schema=*/std::nullopt, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("different from the shape")));
}

TEST(ObjectFactoriesTest, CreateNestedList_ItemId_ItemIdTypeError) {
  auto db = DataBag::EmptyMutable();
  auto values = test::DataSlice<int>({1, 2, 3, 4, 5});

  ASSERT_OK_AND_ASSIGN(
      auto itemid,
      DataSlice::Create(internal::DataItem(internal::AllocateSingleDict()),
                        internal::DataItem(schema::kItemId)));
  EXPECT_THAT(CreateNestedList(db, values, /*schema=*/std::nullopt,
                               /*item_schema=*/std::nullopt, itemid),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("requires List ItemIds")));
}

TEST(ObjectFactoriesTest, CreateDictShaped) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                                        /*values=*/std::nullopt));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, CreateDictShaped_WithValues) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateDictShaped(db, shape, /*keys=*/test::DataSlice<int>({1, 2, 3}),
                       /*values=*/test::DataSlice<int64_t>({57, 58, 59})));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  ASSERT_OK_AND_ASSIGN(
      auto expected_keys_shape,
      shape.AddDims({DenseArrayEdge::FromUniformGroups(3, 1).value()}));
  EXPECT_THAT(
      ds.GetDictKeys(),
      IsOkAndHolds(AllOf(
          Property(&DataSlice::slice, ElementsAre(DataItemWith<int>(1), 2, 3)),
          Property(&DataSlice::GetShape,
                   IsEquivalentTo(expected_keys_shape)))));
}

TEST(ObjectFactoriesTest, CreateDictShaped_WithValues_WithSchema) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateDictShaped(db, shape, /*keys=*/test::DataSlice<int>({1, 2, 3}),
                       /*values=*/test::DataSlice<int>({57, 58, 59}),
                       /*schema=*/std::nullopt,
                       /*key_schema=*/test::Schema(schema::kInt64),
                       /*value_schema=*/test::Schema(schema::kInt64)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  ASSERT_OK_AND_ASSIGN(
      auto expected_keys_shape,
      shape.AddDims({DenseArrayEdge::FromUniformGroups(3, 1).value()}));
  EXPECT_THAT(
      ds.GetDictKeys(),
      IsOkAndHolds(AllOf(Property(&DataSlice::slice,
                                  ElementsAre(DataItemWith<int64_t>(1), 2, 3)),
                         Property(&DataSlice::GetShape,
                                  IsEquivalentTo(expected_keys_shape)))));
}

TEST(ObjectFactoriesTest, CreateDictShaped_DictSchema) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto dict_schema,
      CreateDictSchema(schema_db, test::Schema(schema::kString),
                       test::Schema(schema::kInt64)));
  auto keys = test::DataSlice<arolla::Text>({"a", "b", "c"});
  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateDictShaped(db, shape,
                                /*keys=*/keys,
                                /*values=*/test::DataSlice<int>({1, 2, 3}),
                                dict_schema));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kString)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  EXPECT_THAT(ds.GetFromDict(keys),
              // Casting applied.
              IsOkAndHolds(AllOf(
                  Property(&DataSlice::GetSchemaImpl, schema::kInt64),
                  Property(&DataSlice::dtype, arolla::GetQType<int64_t>()))));
}

TEST(ObjectFactoriesTest, CreateDictShaped_DictSchema_Adopt) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);

  auto key_schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto key_schema,
      CreateEntitySchema(key_schema_db, {"a"}, {test::Schema(schema::kInt32)}));
  auto value_schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto value_schema,
      CreateEntitySchema(value_schema_db,
                         {"b"}, {test::Schema(schema::kInt64)}));
  {
    auto db = DataBag::EmptyMutable();
    auto schema_db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto dict_schema,
                         CreateDictSchema(schema_db, key_schema, value_schema));
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                                          /*values=*/std::nullopt,
                                          /*schema=*/dict_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto dict_keys, ds.GetDictKeys());
    EXPECT_THAT(dict_keys.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, dict_keys.GetShape(), db))));
    ASSERT_OK_AND_ASSIGN(auto dict_values, ds.GetDictValues());
    EXPECT_THAT(dict_values.GetAttr("b"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int64_t>({}, dict_values.GetShape(), db))));
  }
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                                          /*values=*/std::nullopt,
                                          /*schema=*/std::nullopt,
                                          /*key_schema=*/key_schema,
                                          /*value_schema=*/value_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto dict_keys, ds.GetDictKeys());
    EXPECT_THAT(dict_keys.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, dict_keys.GetShape(), db))));
    ASSERT_OK_AND_ASSIGN(auto dict_values, ds.GetDictValues());
    EXPECT_THAT(dict_values.GetAttr("b"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int64_t>({}, dict_values.GetShape(), db))));
  }
}

TEST(ObjectFactoriesTest, CreateDictShaped_ItemId) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3),
      shape, internal::DataItem(schema::kItemId), db);  // same db is allowed.

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictShaped(db, shape,
                                        /*keys=*/std::nullopt,
                                        /*values=*/std::nullopt,
                                        /*schema=*/std::nullopt,
                                        /*key_schema=*/std::nullopt,
                                        /*value_schema=*/std::nullopt,
                                        itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
}

TEST(ObjectFactoriesTest, CreateDictShaped_ItemId_Empty) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(0);
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::CreateEmptyAndUnknownType(0),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictShaped(db, shape,
                                        /*keys=*/std::nullopt,
                                        /*values=*/std::nullopt,
                                        /*schema=*/std::nullopt,
                                        /*key_schema=*/std::nullopt,
                                        /*value_schema=*/std::nullopt,
                                        itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(ds.slice(), ElementsAre());
}

TEST(ObjectFactoriesTest, CreateDictShaped_ItemId_WithValues) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictShaped(db, shape,
                                        test::DataSlice<int>({1, 2, 3}),
                                        test::DataSlice<int64_t>({57, 58, 59}),
                                        /*schema=*/std::nullopt,
                                        /*key_schema=*/std::nullopt,
                                        /*value_schema=*/std::nullopt,
                                        itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_THAT(ds.GetFromDict(test::DataSlice<int>({1, 2, 3})),
              IsOkAndHolds(Property(&DataSlice::slice, ElementsAre(
                  DataItemWith<int64_t>(57), DataItemWith<int64_t>(58),
                  DataItemWith<int64_t>(59)))));
}

TEST(ObjectFactoriesTest, CreateDictShaped_ItemId_Overwrite) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictShaped(db, shape,
                                        test::DataSlice<int>({1, 2, 3}),
                                        test::DataSlice<int64_t>({57, 58, 59}),
                                        /*schema=*/std::nullopt,
                                        /*key_schema=*/std::nullopt,
                                        /*value_schema=*/std::nullopt,
                                        itemid));
  // Overwrite.
  ASSERT_OK_AND_ASSIGN(
      ds,
      CreateDictShaped(db, shape,
                       test::DataSlice<arolla::Text>({"a", "b", "c"}),
                       test::DataSlice<int>({1, 2, 3}),
                       /*schema=*/std::nullopt,
                       /*key_schema=*/std::nullopt,
                       /*value_schema=*/std::nullopt,
                       itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kString)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.slice(), IsEquivalentTo(itemid.slice()));
  EXPECT_THAT(ds.GetFromDict(test::DataSlice<int>({1, 2, 3})),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("the schema for keys is incompatible.\n\n"
                                 "Expected schema for keys: STRING\n"
                                 "Assigned schema for keys: INT32")));
  EXPECT_THAT(ds.GetFromDict(test::DataSlice<arolla::Text>({"a", "b", "c"})),
              IsOkAndHolds(Property(&DataSlice::slice, ElementsAre(1, 2, 3))));
}

TEST(ObjectFactoriesTest, CreateDictShaped_Errors) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);

  EXPECT_THAT(
      CreateDictShaped(db, shape,
                       /*keys=*/test::DataSlice<int>({1, 2}),
                       /*values=*/std::nullopt),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "creating a dict requires both keys and values, got only keys"));
  EXPECT_THAT(
      CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                       /*values=*/test::DataSlice<int>({1, 2})),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "creating a dict requires both keys and values, got only values"));
  EXPECT_THAT(CreateDictShaped(db, shape,
                               /*keys=*/std::nullopt,
                               /*values=*/std::nullopt,
                               /*schema=*/std::nullopt,
                               /*key_schema=*/test::Schema(schema::kFloat32),
                               /*value_schema=*/test::Schema(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "dict keys cannot be FLOAT32"));
}

TEST(ObjectFactoriesTest, CreateDictShaped_ItemId_Errors) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);

  auto itemid_wrong_shape = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(2), 2),
      DataSlice::JaggedShape::FlatFromSize(2),
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(
      CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                       /*values=*/std::nullopt, /*schema=*/std::nullopt,
                       /*key_schema=*/std::nullopt,
                       /*value_schema=*/std::nullopt, itemid_wrong_shape),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("different from the shape")));

  auto itemid_wrong_itemid_type = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(3), 3), shape,
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                               /*values=*/std::nullopt, /*schema=*/std::nullopt,
                               /*key_schema=*/std::nullopt,
                               /*value_schema=*/std::nullopt,
                               itemid_wrong_itemid_type),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("itemid argument to dict creation, requires "
                                 "Dict ItemIds")));

  auto itemid_wrong_schema = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3), shape,
      internal::DataItem(schema::kObject));
  EXPECT_THAT(CreateDictShaped(db, shape, /*keys=*/std::nullopt,
                               /*values=*/std::nullopt, /*schema=*/std::nullopt,
                               /*key_schema=*/std::nullopt,
                               /*value_schema=*/std::nullopt,
                               itemid_wrong_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected ITEMID schema, got OBJECT")));
}

TEST(ObjectFactoriesTest, CreateDictShaped_DictSchemaError) {
  auto db = DataBag::EmptyMutable();

  EXPECT_THAT(CreateDictShaped(db, DataSlice::JaggedShape::Empty(),
                               /*keys=*/std::nullopt, /*values=*/std::nullopt,
                               /*schema=*/test::Schema(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected Dict schema, got INT32")));

  EXPECT_THAT(CreateDictShaped(db, DataSlice::JaggedShape::Empty(),
                               /*keys=*/std::nullopt, /*values=*/std::nullopt,
                               /*schema=*/test::Schema(schema::kObject),
                               /*key_schema=*/test::Schema(schema::kInt32)),
              StatusIs(
                  absl::StatusCode::kInvalidArgument,
                  HasSubstr("dict schema or key/value schemas, but not both")));

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto dict_schema,
      CreateDictSchema(schema_db, test::Schema(schema::kInt32),
                       test::Schema(schema::kObject)));

  EXPECT_THAT(CreateDictShaped(db, DataSlice::JaggedShape::Empty(),
                               test::DataSlice<arolla::Text>({"abc", "xyz"}),
                               test::DataSlice<int>({1, 2}), dict_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("the schema for keys is incompatible.\n\n"
                                 "Expected schema for keys: INT32\n"
                                 "Assigned schema for keys: STRING")));
}

TEST(ObjectFactoriesTest, CreateDictLike) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictLike(db, shape_and_mask_from,
                                      /*keys=*/std::nullopt,
                                      /*values=*/std::nullopt));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          MissingDataItem(),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_THAT(
      ds.slice().allocation_ids(),
      ElementsAre(Property(&internal::AllocationId::IsDictsAlloc, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, CreateDictLike_WithValues) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateDictLike(db, shape_and_mask_from,
                              /*keys=*/test::DataSlice<int>({1, 2}),
                              /*values=*/test::DataSlice<int>({57, 58})));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          MissingDataItem(),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_THAT(
      ds.slice().allocation_ids(),
      ElementsAre(Property(&internal::AllocationId::IsDictsAlloc, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(
      auto expected_keys_shape,
      shape.AddDims({test::EdgeFromSplitPoints({0, 1, 2, 2, 3})}));
  EXPECT_THAT(
      ds.GetDictKeys(),
      IsOkAndHolds(AllOf(
          Property(&DataSlice::slice, ElementsAre(DataItemWith<int>(1), 1, 2)),
          Property(&DataSlice::GetShape,
                   IsEquivalentTo(expected_keys_shape)))));
}

TEST(ObjectFactoriesTest, CreateDictLike_WithValues_WithSchema) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateDictLike(db, shape_and_mask_from,
                              /*keys=*/test::DataSlice<int>({1, 2}),
                              /*values=*/test::DataSlice<int>({57, 58}),
                              /*schema=*/std::nullopt,
                              /*key_schema=*/test::Schema(schema::kInt64),
                              /*value_schema=*/test::Schema(schema::kInt64)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          MissingDataItem(),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));
  EXPECT_THAT(
      ds.slice().allocation_ids(),
      ElementsAre(Property(&internal::AllocationId::IsDictsAlloc, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  ASSERT_OK_AND_ASSIGN(
      auto expected_keys_shape,
      shape.AddDims({test::EdgeFromSplitPoints({0, 1, 2, 2, 3})}));
  EXPECT_THAT(
      ds.GetDictKeys(),
      IsOkAndHolds(AllOf(Property(&DataSlice::slice,
                                  ElementsAre(DataItemWith<int64_t>(1), 1, 2)),
                         Property(&DataSlice::GetShape,
                                  IsEquivalentTo(expected_keys_shape)))));
}

TEST(ObjectFactoriesTest, CreateDictLike_DictSchema_Adopt) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  auto key_schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto key_schema,
      CreateEntitySchema(key_schema_db, {"a"}, {test::Schema(schema::kInt32)}));
  auto value_schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto value_schema,
      CreateEntitySchema(value_schema_db,
                         {"b"}, {test::Schema(schema::kInt64)}));
  {
    auto db = DataBag::EmptyMutable();
    auto schema_db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto dict_schema,
                         CreateDictSchema(schema_db, key_schema, value_schema));
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateDictLike(db, shape_and_mask_from,
                                        /*keys=*/std::nullopt,
                                        /*values=*/std::nullopt,
                                        /*schema=*/dict_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            MissingDataItem(),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto dict_keys, ds.GetDictKeys());
    EXPECT_THAT(dict_keys.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, dict_keys.GetShape(), db))));
    ASSERT_OK_AND_ASSIGN(auto dict_values, ds.GetDictValues());
    EXPECT_THAT(dict_values.GetAttr("b"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int64_t>({}, dict_values.GetShape(), db))));
  }
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateDictLike(db, shape_and_mask_from,
                                        /*keys=*/std::nullopt,
                                        /*values=*/std::nullopt,
                                        /*schema=*/std::nullopt,
                                        /*key_schema=*/key_schema,
                                        /*value_schema=*/value_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
            MissingDataItem(),
            DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto dict_keys, ds.GetDictKeys());
    EXPECT_THAT(dict_keys.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, dict_keys.GetShape(), db))));
    ASSERT_OK_AND_ASSIGN(auto dict_values, ds.GetDictValues());
    EXPECT_THAT(dict_values.GetAttr("b"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int64_t>({}, dict_values.GetShape(), db))));
  }
}

TEST(ObjectFactoriesTest, CreateDictLike_DataItem) {
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::DataItem(57, schema::kObject, db);

  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateDictLike(db, shape_and_mask_from, /*keys=*/std::nullopt,
                              /*values=*/std::nullopt));
  EXPECT_THAT(ds.item(),
              DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(DataSlice::JaggedShape::Empty()));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, CreateDictLike_MissingDataItem) {
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::DataItem(
      internal::DataItem(), schema::kObject, db);

  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateDictLike(db, shape_and_mask_from, /*keys=*/std::nullopt,
                              /*values=*/std::nullopt));
  EXPECT_THAT(ds.item(), MissingDataItem());
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape_and_mask_from.GetShape()));
  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, CreateDictLike_ItemId) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictLike(db, shape_and_mask_from,
                                      /*keys=*/std::nullopt,
                                      /*values=*/std::nullopt,
                                      /*schema=*/std::nullopt,
                                      /*key_schema=*/std::nullopt,
                                      /*value_schema=*/std::nullopt,
                                      itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          MissingDataItem()));
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
}

TEST(ObjectFactoriesTest, CreateDictLike_ItemId_WithValues) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateDictLike(db, shape_and_mask_from,
                                      test::DataSlice<int>({1, 2, 3}),
                                      test::DataSlice<int64_t>({57, 58, 59}),
                                      /*schema=*/std::nullopt,
                                      /*key_schema=*/std::nullopt,
                                      /*value_schema=*/std::nullopt,
                                      itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt64)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsDict, IsTrue())),
          MissingDataItem()));
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
}

TEST(ObjectFactoriesTest, CreateDictLike_ItemId_Overwrite) {
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto db = DataBag::EmptyMutable();

  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);
  auto itemid =
      *DataSlice::Create(internal::DataSliceImpl::ObjectsFromAllocation(
                             internal::AllocateDicts(3), 3),
                         shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(
      auto ds, CreateDictShaped(db, shape, test::DataSlice<int>({1, 2, 3}),
                                test::DataSlice<int64_t>({57, 58, 59}),
                                /*schema=*/std::nullopt,
                                /*key_schema=*/std::nullopt,
                                /*value_schema=*/std::nullopt, itemid));
  // Overwrite.
  ASSERT_OK_AND_ASSIGN(
      auto ds_like,
      CreateDictLike(db, shape_and_mask_from,
                     test::DataSlice<arolla::Text>({"a", "b", "c"}),
                     test::DataSlice<int>({1, 2, 3}),
                     /*schema=*/std::nullopt,
                     /*key_schema=*/std::nullopt,
                     /*value_schema=*/std::nullopt, itemid));

  EXPECT_THAT(ds_like.GetSchema().GetAttr("__keys__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kString)));
  EXPECT_THAT(ds_like.GetSchema().GetAttr("__values__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_EQ(ds_like.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds_like.slice()[1], itemid.slice()[1]);
  EXPECT_FALSE(ds_like.slice()[2].has_value());
  // We overwrote 2 out of 3 dicts.
  EXPECT_THAT(ds.GetFromDict(test::DataSlice<int>({1, 2, 3})),
              IsOkAndHolds(Property(
                  &DataSlice::slice,
                  ElementsAre(MissingDataItem(), MissingDataItem(), 59))));
  EXPECT_THAT(
      ds_like.GetFromDict(test::DataSlice<arolla::Text>({"a", "b", "c"})),
      IsOkAndHolds(
          Property(&DataSlice::slice, ElementsAre(1, 2, MissingDataItem()))));
}

TEST(ObjectFactoriesTest, CreateDictLike_Errors) {
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::DataItem(
      internal::DataItem(), schema::kObject, db);

  EXPECT_THAT(
      CreateDictLike(db, shape_and_mask_from,
                     /*keys=*/test::DataSlice<int>({1, 2}),
                     /*values=*/std::nullopt),
      StatusIs(absl::StatusCode::kInvalidArgument,
               "creating a dict requires both keys and values, got only keys"));
  EXPECT_THAT(
      CreateDictLike(db, shape_and_mask_from, /*keys=*/std::nullopt,
                     /*values=*/test::DataSlice<int>({1, 2})),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          "creating a dict requires both keys and values, got only values"));
  EXPECT_THAT(CreateDictLike(db, shape_and_mask_from,
                             /*keys=*/std::nullopt,
                             /*values=*/std::nullopt,
                             /*schema=*/std::nullopt,
                             /*key_schema=*/test::Schema(schema::kFloat32),
                             /*value_schema=*/test::Schema(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "dict keys cannot be FLOAT32"));
}

TEST(ObjectFactoriesTest, CreateDictLike_ItemId_Errors) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid_wrong_shape = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(2), 2),
      DataSlice::JaggedShape::FlatFromSize(2),
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateDictLike(db, shape_and_mask_from, /*keys=*/std::nullopt,
                             /*values=*/std::nullopt, /*schema=*/std::nullopt,
                             /*key_schema=*/std::nullopt,
                             /*value_schema=*/std::nullopt, itemid_wrong_shape),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("different from the shape")));

  auto itemid_wrong_itemid_type = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(3), 3), shape,
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateDictLike(db, shape_and_mask_from, /*keys=*/std::nullopt,
                             /*values=*/std::nullopt, /*schema=*/std::nullopt,
                             /*key_schema=*/std::nullopt,
                             /*value_schema=*/std::nullopt,
                             itemid_wrong_itemid_type),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("itemid argument to dict creation, requires "
                                 "Dict ItemIds")));

  auto itemid_wrong_schema =
      *DataSlice::Create(internal::DataSliceImpl::ObjectsFromAllocation(
                             internal::AllocateDicts(3), 3),
                         shape, internal::DataItem(schema::kObject));
  EXPECT_THAT(CreateDictLike(db, shape_and_mask_from, /*keys=*/std::nullopt,
                             /*values=*/std::nullopt, /*schema=*/std::nullopt,
                             /*key_schema=*/std::nullopt,
                             /*value_schema=*/std::nullopt,
                             itemid_wrong_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected ITEMID schema, got OBJECT")));
}

TEST(ObjectFactoriesTest, CreateListLike) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  ASSERT_OK_AND_ASSIGN(auto ds, CreateListLike(db, shape_and_mask_from,
                                               /*values=*/std::nullopt,
                                               /*schema=*/std::nullopt,
                                               test::Schema(schema::kInt32)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          MissingDataItem(),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
  EXPECT_THAT(
      ds.slice().allocation_ids(),
      ElementsAre(Property(&internal::AllocationId::IsListsAlloc, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
}

TEST(ObjectFactoriesTest, CreateListLike_WithValues) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateListLike(db, shape_and_mask_from,
                                      /*values=*/test::DataSlice<int>({1, 2})));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          MissingDataItem(),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
  EXPECT_THAT(
      ds.slice().allocation_ids(),
      ElementsAre(Property(&internal::AllocationId::IsListsAlloc, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              // Deduced from values.
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(ds.ExplodeList(0, std::nullopt),
              IsOkAndHolds(Property(&DataSlice::slice, ElementsAre(1, 1, 2))));
}

TEST(ObjectFactoriesTest, CreateListLike_DataItem) {
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::DataItem(57);

  ASSERT_OK_AND_ASSIGN(
      auto ds,
      CreateListLike(db, shape_and_mask_from, /*values=*/std::nullopt,
                     /*schema=*/std::nullopt, test::Schema(schema::kInt32)));
  EXPECT_THAT(ds.item(),
              DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())));
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(DataSlice::JaggedShape::Empty()));
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
}

TEST(ObjectFactoriesTest, CreateListLike_MissingDataItem) {
  ASSERT_OK_AND_ASSIGN(auto shape, DataSlice::JaggedShape::FromEdges({}));
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::DataItem(internal::DataItem());

  ASSERT_OK_AND_ASSIGN(auto ds, CreateListLike(db, shape_and_mask_from,
                                               /*values=*/std::nullopt,
                                               /*schema=*/std::nullopt,
                                               test::Schema(schema::kInt32)));
  EXPECT_THAT(ds.item(), MissingDataItem());
  EXPECT_EQ(ds.GetBag(), db);
  EXPECT_THAT(ds.GetShape(), IsEquivalentTo(shape));
  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
}

TEST(ObjectFactoriesTest, CreateListLike_ListSchema) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto list_schema,
      CreateListSchema(schema_db, test::Schema(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateListLike(db, shape_and_mask_from,
                                      /*values=*/test::DataSlice<int>({1, 2}),
                                      /*schema=*/list_schema));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          MissingDataItem(),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));
}

TEST(ObjectFactoriesTest, CreateListLike_ListSchema_Adopt) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}, {0, 2, 4}});
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt, 3},
      {std::nullopt, "foo", std::nullopt, std::nullopt}, shape);

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto entity_schema,
      CreateEntitySchema(schema_db, {"a"}, {test::Schema(schema::kInt32)}));
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto list_schema,
                         CreateListSchema(schema_db, entity_schema));
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateListLike(db, shape_and_mask_from,
                                        /*values=*/std::nullopt,
                                        /*schema=*/list_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            MissingDataItem(),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto list_items, ds.ExplodeList(0, std::nullopt));
    EXPECT_THAT(list_items.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, list_items.GetShape(), db))));
  }
  {
    auto db = DataBag::EmptyMutable();
    ASSERT_OK_AND_ASSIGN(auto ds,
                         CreateListLike(db, shape_and_mask_from,
                                        /*values=*/std::nullopt,
                                        /*schema=*/std::nullopt,
                                        /*item_schema=*/entity_schema));
    EXPECT_THAT(
        ds.slice(),
        ElementsAre(
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
            MissingDataItem(),
            DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue()))));

    ASSERT_OK_AND_ASSIGN(auto list_items, ds.ExplodeList(0, std::nullopt));
    EXPECT_THAT(list_items.GetAttr("a"),
                IsOkAndHolds(IsEquivalentTo(
                    test::DataSlice<int>({}, list_items.GetShape(), db))));
  }
}

TEST(ObjectFactoriesTest, CreateListLike_ItemId) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateListLike(db, shape_and_mask_from,
                                      /*values=*/std::nullopt,
                                      /*schema=*/std::nullopt,
                                      /*item_schema=*/std::nullopt,
                                      itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          MissingDataItem()));
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
}

TEST(ObjectFactoriesTest, CreateListLike_ItemId_WithValues) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateListLike(db, shape_and_mask_from,
                                      test::DataItem(42),
                                      /*schema=*/std::nullopt,
                                      /*item_schema=*/std::nullopt,
                                      itemid));

  EXPECT_THAT(ds.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kInt32)));
  EXPECT_THAT(
      ds.slice(),
      ElementsAre(
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          DataItemWith<ObjectId>(Property(&ObjectId::IsList, IsTrue())),
          MissingDataItem()));
  EXPECT_EQ(ds.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds.slice()[1], itemid.slice()[1]);
  EXPECT_THAT(ds.ExplodeList(0, std::nullopt),
              IsOkAndHolds(Property(&DataSlice::slice, ElementsAre(42, 42))));
}

TEST(ObjectFactoriesTest, CreateListLike_ItemId_Overwrite) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(3), 3),
      shape, internal::DataItem(schema::kItemId));

  ASSERT_OK_AND_ASSIGN(auto ds,
                       CreateListShaped(db, shape, test::DataItem(42),
                                        /*schema=*/std::nullopt,
                                        /*item_schema=*/std::nullopt, itemid));
  // Overwrite 2 out of 3.
  ASSERT_OK_AND_ASSIGN(
      auto ds_like,
      CreateListLike(db, shape_and_mask_from, test::DataItem("abc"),
                     /*schema=*/std::nullopt,
                     /*item_schema=*/std::nullopt, itemid));

  EXPECT_THAT(ds_like.GetSchema().GetAttr("__items__"),
              IsOkAndHolds(Property(&DataSlice::item, schema::kString)));
  EXPECT_EQ(ds_like.slice()[0], itemid.slice()[0]);
  EXPECT_EQ(ds_like.slice()[1], itemid.slice()[1]);
  // For the list that was not overwritten, we still expect the original values.
  ASSERT_OK_AND_ASSIGN(auto list_schema,
                       CreateListSchema(db, test::Schema(schema::kObject)));
  ASSERT_OK_AND_ASSIGN(auto ds_obj, ds.WithSchema(list_schema));
  EXPECT_THAT(ds_obj.ExplodeList(0, std::nullopt),
              IsOkAndHolds(Property(
                  &DataSlice::slice,
                  ElementsAre(arolla::Text("abc"), arolla::Text("abc"), 42))));
}

TEST(ObjectFactoriesTest, CreateListLike_ListSchemaError) {
  auto db = DataBag::EmptyMutable();
  auto shape_and_mask_from = test::DataItem(57);

  EXPECT_THAT(CreateListLike(db, shape_and_mask_from, /*values=*/std::nullopt,
                             /*schema=*/test::Schema(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected List schema, got INT32")));

  EXPECT_THAT(CreateListLike(db, shape_and_mask_from, /*values=*/std::nullopt,
                             /*schema=*/test::Schema(schema::kObject),
                             /*item_schema=*/test::Schema(schema::kInt32)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("list schema or item schema, but not both")));

  auto schema_db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(
      auto list_schema,
      CreateListSchema(schema_db, test::Schema(schema::kInt32)));

  EXPECT_THAT(CreateListLike(db, shape_and_mask_from,
                             test::DataSlice<arolla::Text>({"abc", "xyz"}),
                             list_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("schema for list items is incompatible")));
}

TEST(ObjectFactoriesTest, CreateListLike_ItemId_Errors) {
  auto db = DataBag::EmptyMutable();
  auto shape = DataSlice::JaggedShape::FlatFromSize(3);
  auto shape_and_mask_from = test::MixedDataSlice<int, Text>(
      {1, std::nullopt, std::nullopt}, {std::nullopt, "foo", std::nullopt},
      shape);

  auto itemid_wrong_shape = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(2), 2),
      DataSlice::JaggedShape::FlatFromSize(2),
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateListLike(db, shape_and_mask_from, /*values=*/std::nullopt,
                             /*schema=*/std::nullopt,
                             /*item_schema=*/std::nullopt, itemid_wrong_shape),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("different from the shape")));

  auto itemid_wrong_itemid_type = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateDicts(3), 3), shape,
      internal::DataItem(schema::kItemId));
  EXPECT_THAT(CreateListLike(db, shape_and_mask_from, /*values=*/std::nullopt,
                             /*schema=*/std::nullopt,
                             /*item_schema=*/std::nullopt,
                             itemid_wrong_itemid_type),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("itemid argument to list creation, requires "
                                 "List ItemIds")));

  auto itemid_wrong_schema = *DataSlice::Create(
      internal::DataSliceImpl::ObjectsFromAllocation(
          internal::AllocateLists(3), 3), shape,
      internal::DataItem(schema::kObject));
  EXPECT_THAT(CreateListLike(db, shape_and_mask_from, /*values=*/std::nullopt,
                             /*schema=*/std::nullopt,
                             /*item_schema=*/std::nullopt,
                             itemid_wrong_schema),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("expected ITEMID schema, got OBJECT")));
}

TEST(ObjectFactoriesTest, CreateNoFollowSchema_EntitySchema) {
  auto db = DataBag::EmptyMutable();
  auto ds_primitives = test::DataSlice<int>({1, 2, 3});
  ASSERT_OK_AND_ASSIGN(auto ds,
                       EntityCreator::FromAttrs(db, {"a"}, {ds_primitives}));
  ASSERT_OK_AND_ASSIGN(auto nofollow_schema,
                       CreateNoFollowSchema(ds.GetSchema()));
  ASSERT_TRUE(nofollow_schema.item().holds_value<internal::ObjectId>());
  EXPECT_TRUE(
      nofollow_schema.item().value<internal::ObjectId>().IsNoFollowSchema());
  EXPECT_THAT(nofollow_schema.GetNoFollowedSchema(),
              IsOkAndHolds(Property(&DataSlice::item, ds.GetSchemaImpl())));
}

TEST(ObjectFactoriesTest, CreateNoFollowSchema_ObjectSchema) {
  auto db = DataBag::EmptyMutable();
  auto ds_primitives = test::DataSlice<int>({1, 2, 3});
  ASSERT_OK_AND_ASSIGN(auto ds,
                       ObjectCreator::FromAttrs(db, {"a"}, {ds_primitives}));
  ASSERT_OK_AND_ASSIGN(auto nofollow_schema,
                       CreateNoFollowSchema(ds.GetSchema()));
  ASSERT_TRUE(nofollow_schema.item().holds_value<internal::ObjectId>());
  EXPECT_TRUE(
      nofollow_schema.item().value<internal::ObjectId>().IsNoFollowSchema());
  EXPECT_THAT(nofollow_schema.GetNoFollowedSchema(),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, CreateNoFollowSchema_PrimitiveSchema) {
  auto db = DataBag::EmptyMutable();
  EXPECT_THAT(
      CreateNoFollowSchema(test::Schema(schema::kInt32)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("calling nofollow on INT32 slice is not allowed")));
}

TEST(ObjectFactoriesTest, CreateNoFollowSchema_ItemIdSchema) {
  auto db = DataBag::EmptyMutable();
  EXPECT_THAT(
      CreateNoFollowSchema(test::Schema(schema::kItemId)),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("calling nofollow on ITEMID slice is not allowed")));
}

TEST(ObjectFactoriesTest, CreateNoFollowSchema_NonSchema) {
  auto db = DataBag::EmptyMutable();
  EXPECT_THAT(CreateNoFollowSchema(test::DataItem(42)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("schema's schema must be SCHEMA")));
}

TEST(ObjectFactoriesTest, NoFollow_Entity) {
  auto db = DataBag::EmptyMutable();
  auto ds_primitives = test::DataSlice<int>({1, 2, 3});
  ASSERT_OK_AND_ASSIGN(auto ds,
                       EntityCreator::FromAttrs(db, {"a"}, {ds_primitives}));
  ASSERT_OK_AND_ASSIGN(auto nofollow, NoFollow(ds));
  EXPECT_THAT(nofollow.slice(), IsEquivalentTo(ds.slice()));
  EXPECT_TRUE(
      nofollow.GetSchemaImpl().value<internal::ObjectId>().IsNoFollowSchema());
  EXPECT_THAT(nofollow.GetSchema().GetNoFollowedSchema(),
              IsOkAndHolds(Property(&DataSlice::item, ds.GetSchemaImpl())));
}

TEST(ObjectFactoriesTest, NoFollow_Objects) {
  auto db = DataBag::EmptyMutable();
  auto ds_primitives = test::DataSlice<int>({1, 2, 3});
  ASSERT_OK_AND_ASSIGN(auto ds,
                       ObjectCreator::FromAttrs(db, {"a"}, {ds_primitives}));
  ASSERT_OK_AND_ASSIGN(auto nofollow, NoFollow(ds));
  EXPECT_THAT(nofollow.slice(), IsEquivalentTo(ds.slice()));
  EXPECT_TRUE(
      nofollow.GetSchemaImpl().value<internal::ObjectId>().IsNoFollowSchema());
  EXPECT_THAT(nofollow.GetSchema().GetNoFollowedSchema(),
              IsOkAndHolds(Property(&DataSlice::item, schema::kObject)));
}

TEST(ObjectFactoriesTest, NoFollow_On_NoFollow) {
  auto db = DataBag::EmptyMutable();
  auto ds_primitives = test::DataSlice<int>({1, 2, 3});
  ASSERT_OK_AND_ASSIGN(auto ds,
                       EntityCreator::FromAttrs(db, {"a"}, {ds_primitives}));
  ASSERT_OK_AND_ASSIGN(auto nofollow, NoFollow(ds));
  EXPECT_THAT(
      NoFollow(nofollow),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("nofollow on a nofollow slice is not allowed")));
}

TEST(ObjectFactoriesTest, NoFollow_Primitives) {
  auto db = DataBag::EmptyMutable();
  auto ds = test::DataSlice<int>({1, 2, 3});
  EXPECT_THAT(
      NoFollow(ds),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("calling nofollow on INT32 slice is not allowed")));
}

}  // namespace
}  // namespace koladata
