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
#include "koladata/internal/dense_source.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/strings/str_cat.h"
#include "absl/types/span.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/expr_operator.h"
#include "arolla/expr/expr_operator_signature.h"
#include "arolla/expr/quote.h"
#include "arolla/expr/testing/test_operators.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"
#include "arolla/util/view_types.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/slice_builder.h"
#include "koladata/internal/types_buffer.h"

namespace koladata::internal {
namespace {

using ::absl_testing::StatusIs;
using ::arolla::DenseArray;
using ::arolla::Unit;
using ::arolla::bitmap::Word;
using ::testing::ElementsAre;
using ::testing::HasSubstr;

TEST(DenseSourceTest, ObjectAttrSimple) {
  AllocationId alloc = Allocate(3);
  AllocationId attr_alloc = Allocate(3);
  DataSliceImpl attr = DataSliceImpl::ObjectsFromAllocation(attr_alloc, 3);
  ASSERT_OK_AND_ASSIGN(std::shared_ptr<const DenseSource> ds,
                       DenseSource::CreateReadonly(alloc, attr));

  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)), attr[i]);
  }

  auto objs = arolla::CreateDenseArray<ObjectId>(
      std::vector<arolla::OptionalValue<ObjectId>>{
          alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
          alloc.ObjectByOffset(0)});

  EXPECT_THAT(
      ds->Get(objs, /*check_alloc_id`*/false).values<ObjectId>(),
      ElementsAre(attr_alloc.ObjectByOffset(0), std::nullopt,
                  attr_alloc.ObjectByOffset(2), attr_alloc.ObjectByOffset(0)));
}

TEST(DenseSourceTest, MutableObjectAttrSimple) {
  AllocationId alloc = Allocate(3);
  AllocationId attr_alloc = Allocate(3);
  ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateMutable(
                                    alloc, 3, arolla::GetQType<ObjectId>()));
  ASSERT_OK(ds->Set(
      arolla::CreateFullDenseArray<ObjectId>({alloc.ObjectByOffset(0),
                                              alloc.ObjectByOffset(1),
                                              alloc.ObjectByOffset(2)}),
      DataSliceImpl::CreateWithAllocIds(
          AllocationIdSet(attr_alloc),
          arolla::CreateFullDenseArray<ObjectId>(
              {attr_alloc.ObjectByOffset(0), attr_alloc.ObjectByOffset(1),
               attr_alloc.ObjectByOffset(2)}))));

  {
    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)),
                DataItem(attr_alloc.ObjectByOffset(i)));
    }

    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{
            alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
            alloc.ObjectByOffset(0)});

    EXPECT_THAT(ds->Get(objs, /*check_alloc_id`*/false).values<ObjectId>(),
                ElementsAre(attr_alloc.ObjectByOffset(0), std::nullopt,
                            attr_alloc.ObjectByOffset(2),
                            attr_alloc.ObjectByOffset(0)));
  }

  AllocationId attr_alloc2 = Allocate(3);

  // Reassign 0 and remove 1.
  ASSERT_OK(ds->Set(arolla::CreateFullDenseArray<ObjectId>(
                        {alloc.ObjectByOffset(0), alloc.ObjectByOffset(1)}),
                    DataSliceImpl::CreateWithAllocIds(
                        AllocationIdSet(attr_alloc2),
                        arolla::CreateDenseArray<ObjectId>(
                            {attr_alloc2.ObjectByOffset(1), std::nullopt}))));
  // Reassign 0 again, 1 should remain removed.
  ASSERT_OK(ds->Set(
      arolla::CreateFullDenseArray<ObjectId>({alloc.ObjectByOffset(0)}),
      DataSliceImpl::CreateWithAllocIds(AllocationIdSet(attr_alloc2),
                                        arolla::CreateFullDenseArray<ObjectId>(
                                            {attr_alloc2.ObjectByOffset(0)}))));

  {
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)),
              DataItem(attr_alloc2.ObjectByOffset(0)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem());
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)),
              DataItem(attr_alloc.ObjectByOffset(2)));

    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{
            alloc.ObjectByOffset(0), std::nullopt, attr_alloc.ObjectByOffset(2),
            alloc.ObjectByOffset(1)});

    SliceBuilder slice_bldr(objs.size());
    slice_bldr.ApplyMask(objs.ToMask());
    ds->Get(objs.values.span(), slice_bldr);
    EXPECT_THAT(std::move(slice_bldr).Build().values<ObjectId>(),
                ElementsAre(attr_alloc2.ObjectByOffset(0), std::nullopt,
                            std::nullopt, std::nullopt));
  }

  // Reassign previously removed 1.
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(1),
                    DataItem(attr_alloc2.ObjectByOffset(1))));
  // Remove 2.
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(2), DataItem()));

  {
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)),
              DataItem(attr_alloc2.ObjectByOffset(0)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)),
              DataItem(attr_alloc2.ObjectByOffset(1)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem());

    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{
            alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
            alloc.ObjectByOffset(1)});

    EXPECT_THAT(ds->Get(objs).values<ObjectId>(),
                ElementsAre(attr_alloc2.ObjectByOffset(0), std::nullopt,
                            std::nullopt, attr_alloc2.ObjectByOffset(1)));
  }
}

TEST(DenseSourceTest, AllRemoved) {
  AllocationId alloc = Allocate(300);
  ASSERT_OK_AND_ASSIGN(std::shared_ptr<const DenseSource> ds,
                       DenseSource::CreateAllRemoved(alloc));

  for (int i = 0; i < alloc.Capacity(); ++i) {
    ASSERT_EQ(ds->Get(alloc.ObjectByOffset(i)), DataItem());
  }

  auto objs =
      std::vector<ObjectId>{alloc.ObjectByOffset(0), alloc.ObjectByOffset(299),
                            Allocate(1).ObjectByOffset(0)};
  SliceBuilder slice_bldr(objs.size());
  ds->Get(objs, slice_bldr);
  EXPECT_TRUE(slice_bldr.IsSet(0));
  EXPECT_TRUE(slice_bldr.IsSet(1));
  EXPECT_FALSE(slice_bldr.IsSet(2));
}

TEST(DenseSourceTest, PrimitiveAttrSimple) {
  AllocationId alloc = Allocate(3);
  arolla::DenseArray<int32_t> attr_value =
      arolla::CreateFullDenseArray<int32_t>({3, 7, 9});
  ASSERT_OK_AND_ASSIGN(
      std::shared_ptr<const DenseSource> ds,
      DenseSource::CreateReadonly(alloc, DataSliceImpl::Create(attr_value)));

  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)), DataItem(attr_value[i]));
  }

  auto objs = arolla::CreateDenseArray<ObjectId>(
      std::vector<arolla::OptionalValue<ObjectId>>{
          alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
          alloc.ObjectByOffset(0)});

  EXPECT_THAT(ds->Get(objs, /*check_alloc_id`*/false).values<int32_t>(),
              ElementsAre(3, std::nullopt, 9, 3));
}

TEST(DenseSourceTest, ImmutableUnitAttr) {
  AllocationId alloc = Allocate(300);
  arolla::DenseArray<Unit> attr_value = arolla::CreateDenseArray<Unit>(
      {Unit(), std::nullopt, Unit(), std::nullopt});
  ASSERT_OK_AND_ASSIGN(
      std::shared_ptr<const DenseSource> ds,
      DenseSource::CreateReadonly(alloc, DataSliceImpl::Create(attr_value)));

  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)), DataItem(attr_value[i]));
  }

  auto objs = arolla::CreateDenseArray<ObjectId>(
      std::vector<arolla::OptionalValue<ObjectId>>{
          alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(1),
          alloc.ObjectByOffset(0), Allocate(1).ObjectByOffset(0)});

  EXPECT_THAT(
      ds->Get(objs).values<Unit>(),
      ElementsAre(Unit(), std::nullopt, std::nullopt, Unit(), std::nullopt));
}

TEST(DenseSourceTest, ImmutableBytesAttr) {
  using Bytes = arolla::Bytes;
  using OB = arolla::OptionalValue<Bytes>;
  AllocationId alloc = Allocate(3);
  arolla::DenseArray<Bytes> attr_value =
      arolla::CreateDenseArray<Bytes>({OB("3"), OB("7"), OB("9")});
  ASSERT_OK_AND_ASSIGN(
      std::shared_ptr<const DenseSource> ds,
      DenseSource::CreateReadonly(alloc, DataSliceImpl::Create(attr_value)));

  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(Bytes("3")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem(Bytes("7")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem(Bytes("9")));

  auto objs = arolla::CreateDenseArray<ObjectId>(
      std::vector<arolla::OptionalValue<ObjectId>>{
          alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
          alloc.ObjectByOffset(0)});

  EXPECT_THAT(ds->Get(objs, /*check_alloc_id`*/false).values<Bytes>(),
              ElementsAre("3", std::nullopt, "9", "3"));
}

TEST(DenseSourceTest, MutableTextAttr) {
  using Text = arolla::Text;
  using OT = arolla::OptionalValue<Text>;
  AllocationId alloc = Allocate(3);
  ASSERT_OK_AND_ASSIGN(
      auto ds, DenseSource::CreateMutable(alloc, 3, arolla::GetQType<Text>()));

  ASSERT_OK(ds->Set(arolla::CreateFullDenseArray<ObjectId>(
                        {alloc.ObjectByOffset(0), alloc.ObjectByOffset(1),
                         alloc.ObjectByOffset(2)}),
                    DataSliceImpl::Create(arolla::CreateDenseArray<Text>(
                        {OT("abaca"), OT("acaba"), OT("bacaba")}))));

  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(Text("abaca")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem(Text("acaba")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem(Text("bacaba")));

  auto objs = arolla::CreateDenseArray<ObjectId>(
      std::vector<arolla::OptionalValue<ObjectId>>{
          alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
          alloc.ObjectByOffset(0)});

  EXPECT_THAT(ds->Get(objs).values<Text>(),
              ElementsAre("abaca", std::nullopt, "bacaba", "abaca"));

  // Reassign 0 and remove 1.
  ASSERT_OK(ds->Set(arolla::CreateFullDenseArray<ObjectId>(
                        {alloc.ObjectByOffset(0), alloc.ObjectByOffset(1)}),
                    DataSliceImpl::Create(arolla::CreateDenseArray<Text>(
                        {OT("bbb"), std::nullopt}))));

  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(Text("bbb")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem());
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem(Text("bacaba")));

  // Reassign previously removed 1.
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(Text("aaa"))));
  // Remove 2.
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(2), DataItem()));

  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(Text("bbb")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem(Text("aaa")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem());
}

TEST(DenseSourceTest, SimpleValueArrayWithComplexAllocDealloc) {
  using ExprQuote = arolla::expr::ExprQuote;
  arolla::expr::ExprOperatorPtr op = arolla::expr::testing::DummyOp::Make(
      "op", arolla::expr::ExprOperatorSignature::MakeVariadicArgs());
  ASSERT_OK_AND_ASSIGN(auto expr_1,
                       arolla::expr::CallOp(op, {arolla::expr::Leaf("x")}));
  ASSERT_OK_AND_ASSIGN(auto expr_2,
                       arolla::expr::CallOp(op, {arolla::expr::Leaf("y")}));
  ASSERT_OK_AND_ASSIGN(auto expr_3,
                       arolla::expr::CallOp(op, {arolla::expr::Leaf("z")}));
  ASSERT_OK_AND_ASSIGN(auto expr_4,
                       arolla::expr::CallOp(op, {arolla::expr::Leaf("w")}));

  {
    // Immutable DenseSource of ExprQuote.
    AllocationId alloc = Allocate(300);
    auto attr_value = arolla::CreateDenseArray<ExprQuote>(
        {ExprQuote(expr_1), std::nullopt, ExprQuote(expr_2), std::nullopt});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<const DenseSource> ds,
        DenseSource::CreateReadonly(alloc, DataSliceImpl::Create(attr_value)));

    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)), DataItem(attr_value[i]));
    }

    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{
            alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(1),
            alloc.ObjectByOffset(2), Allocate(1).ObjectByOffset(0)});

    EXPECT_THAT(ds->Get(objs).values<ExprQuote>(),
                ElementsAre(ExprQuote(expr_1), std::nullopt, std::nullopt,
                            ExprQuote(expr_2), std::nullopt));

    EXPECT_THAT(
        const_cast<DenseSource&>(*ds).Set(alloc.ObjectByOffset(1),
                                          DataItem(ExprQuote(expr_4))),
        StatusIs(
            absl::StatusCode::kFailedPrecondition,
            HasSubstr("SetAttr is not allowed for an immutable DenseSource.")));
  }
  {
    // Mutable DenseSource of ExprQuote.
    AllocationId alloc = Allocate(3);
    ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateMutable(
                                      alloc, 3, arolla::GetQType<ExprQuote>()));

    ASSERT_OK(ds->Set(
        arolla::CreateFullDenseArray<ObjectId>({alloc.ObjectByOffset(0),
                                                alloc.ObjectByOffset(1),
                                                alloc.ObjectByOffset(2)}),
        DataSliceImpl::Create(arolla::CreateDenseArray<ExprQuote>(
            {ExprQuote(expr_1), ExprQuote(expr_2), ExprQuote(expr_3)}))));

    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(ExprQuote(expr_1)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem(ExprQuote(expr_2)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem(ExprQuote(expr_3)));

    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{
            alloc.ObjectByOffset(0), std::nullopt, alloc.ObjectByOffset(2),
            alloc.ObjectByOffset(0)});

    EXPECT_THAT(ds->Get(objs).values<ExprQuote>(),
                ElementsAre(ExprQuote(expr_1), std::nullopt, ExprQuote(expr_3),
                            ExprQuote(expr_1)));

    // Reassign 0 and remove 1.
    ASSERT_OK(ds->Set(arolla::CreateFullDenseArray<ObjectId>(
                          {alloc.ObjectByOffset(0), alloc.ObjectByOffset(1)}),
                      DataSliceImpl::Create(arolla::CreateDenseArray<ExprQuote>(
                          {ExprQuote(expr_4), std::nullopt}))));

    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(ExprQuote(expr_4)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem());
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem(ExprQuote(expr_3)));

    // Reassign previously removed 1.
    ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(ExprQuote(expr_4))));
    // Remove 2.
    ASSERT_OK(ds->Set(alloc.ObjectByOffset(2), DataItem()));

    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(ExprQuote(expr_4)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem(ExprQuote(expr_4)));
    EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), DataItem());
  }
}

TEST(DenseSourceTest, ImmutableWithMixedTypes) {
  AllocationId alloc = Allocate(8);
  SliceBuilder bldr(alloc.Capacity());
  bldr.InsertIfNotSet(0, 5);
  bldr.InsertIfNotSetAndUpdateAllocIds(1, DataItem(alloc.ObjectByOffset(2)));
  bldr.InsertIfNotSet(3, arolla::Bytes("abc"));
  bldr.InsertIfNotSet(4, 7);
  bldr.InsertIfNotSet(5, Unit());
  bldr.InsertIfNotSet(6, schema::kFloat32);
  bldr.InsertIfNotSet(7, DataItem());
  DataSliceImpl attr = std::move(bldr).Build();
  ASSERT_OK_AND_ASSIGN(std::shared_ptr<const DenseSource> ds,
                       DenseSource::CreateReadonly(alloc, attr));

  for (int i = 0; i < alloc.Capacity(); ++i) {
    if (attr.types_buffer().id_to_typeidx[i] == TypesBuffer::kUnset) {
      EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)), std::nullopt);
    } else {
      EXPECT_EQ(ds->Get(alloc.ObjectByOffset(i)), attr[i]);
    }
  }

  {
    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{alloc.ObjectByOffset(0),
                                                     alloc.ObjectByOffset(4)});
    DataSliceImpl attr_slice = ds->Get(objs);
    EXPECT_EQ(attr.allocation_ids(), attr_slice.allocation_ids());
    EXPECT_THAT(attr_slice, ElementsAre(5, 7));
  }
  {
    auto objs = arolla::CreateDenseArray<ObjectId>(
        std::vector<arolla::OptionalValue<ObjectId>>{
            alloc.ObjectByOffset(3), std::nullopt, alloc.ObjectByOffset(2),
            alloc.ObjectByOffset(2), alloc.ObjectByOffset(1),
            alloc.ObjectByOffset(0), alloc.ObjectByOffset(5),
            alloc.ObjectByOffset(6)});
    DataSliceImpl attr_slice = ds->Get(objs);
    EXPECT_EQ(attr.allocation_ids(), attr_slice.allocation_ids());
    EXPECT_THAT(attr_slice,
                ElementsAre(arolla::Bytes("abc"), std::nullopt, std::nullopt,
                            std::nullopt, alloc.ObjectByOffset(2), 5, Unit(),
                            schema::kFloat32));
  }
}

TEST(DenseSourceTest, MutableCopyOfImmutableWithoutBitmap) {
  DenseArray<int> arr = arolla::CreateDenseArray<int>({1, 2, 3});
  EXPECT_TRUE(arr.bitmap.empty());

  AllocationId alloc = Allocate(3);
  ASSERT_OK_AND_ASSIGN(
      auto source,
      DenseSource::CreateReadonly(alloc, DataSliceImpl::Create(arr)));

  auto source_copy = source->CreateMutableCopy();
  ASSERT_OK(source_copy->Set(alloc.ObjectByOffset(2), DataItem(7)));

  EXPECT_EQ(source->Get(alloc.ObjectByOffset(0)), DataItem(1));
  EXPECT_EQ(source->Get(alloc.ObjectByOffset(1)), DataItem(2));
  EXPECT_EQ(source->Get(alloc.ObjectByOffset(2)), DataItem(3));

  EXPECT_EQ(source_copy->Get(alloc.ObjectByOffset(0)), DataItem(1));
  EXPECT_EQ(source_copy->Get(alloc.ObjectByOffset(1)), DataItem(2));
  EXPECT_EQ(source_copy->Get(alloc.ObjectByOffset(2)), DataItem(7));
}

TEST(DenseSourceTest, MutableCopyOfImmutableWithoutBitmapUnit) {
  DenseArray<Unit> arr = arolla::CreateDenseArray<Unit>(
      {Unit(), Unit(), Unit()});
  EXPECT_TRUE(arr.bitmap.empty());

  AllocationId alloc = Allocate(3);
  ASSERT_OK_AND_ASSIGN(
      auto source,
      DenseSource::CreateReadonly(alloc, DataSliceImpl::Create(arr)));

  auto source_copy = source->CreateMutableCopy();
  ASSERT_OK(source_copy->Set(alloc.ObjectByOffset(2), DataItem()));

  EXPECT_EQ(source->Get(alloc.ObjectByOffset(0)), DataItem(Unit()));
  EXPECT_EQ(source->Get(alloc.ObjectByOffset(1)), DataItem(Unit()));
  EXPECT_EQ(source->Get(alloc.ObjectByOffset(2)), DataItem(Unit()));

  EXPECT_EQ(source_copy->Get(alloc.ObjectByOffset(0)), DataItem(Unit()));
  EXPECT_EQ(source_copy->Get(alloc.ObjectByOffset(1)), DataItem(Unit()));
  EXPECT_EQ(source_copy->Get(alloc.ObjectByOffset(2)), DataItem());
}

TEST(DenseSourceTest, MutableCopyOfImmutableWithMixedTypes) {
  AllocationId alloc = Allocate(7);
  SliceBuilder bldr(alloc.Capacity());
  bldr.InsertIfNotSet(0, 5);
  bldr.InsertIfNotSetAndUpdateAllocIds(1, DataItem(alloc.ObjectByOffset(2)));
  bldr.InsertIfNotSet(3, arolla::Bytes("abc"));
  bldr.InsertIfNotSet(4, 7);
  bldr.InsertIfNotSet(5, Unit());
  arolla::expr::ExprOperatorPtr op = arolla::expr::testing::DummyOp::Make(
      "op", arolla::expr::ExprOperatorSignature::MakeVariadicArgs());
  ASSERT_OK_AND_ASSIGN(auto expr_1,
                       arolla::expr::CallOp(op, {arolla::expr::Leaf("x")}));
  bldr.InsertIfNotSet(6, DataItem(arolla::expr::ExprQuote(expr_1)));
  DataSliceImpl attr = std::move(bldr).Build();
  ASSERT_OK_AND_ASSIGN(std::shared_ptr<const DenseSource> immutable_ds,
                       DenseSource::CreateReadonly(alloc, attr));

  std::shared_ptr<DenseSource> ds = immutable_ds->CreateMutableCopy();

  ASSERT_OK(ds->Set(alloc.ObjectByOffset(0), DataItem(arolla::Bytes("def"))));
  ASSERT_OK_AND_ASSIGN(auto expr_2,
                       arolla::expr::CallOp(op, {arolla::expr::Leaf("y")}));
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(4),
                    DataItem(arolla::expr::ExprQuote(expr_2))));
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(5), DataItem()));

  // Original is not changed.
  EXPECT_EQ(immutable_ds->Get(alloc.ObjectByOffset(0)), DataItem(5));
  EXPECT_EQ(immutable_ds->Get(alloc.ObjectByOffset(3)),
            DataItem(arolla::Bytes("abc")));
  EXPECT_EQ(immutable_ds->Get(alloc.ObjectByOffset(4)), DataItem(7));
  EXPECT_EQ(immutable_ds->Get(alloc.ObjectByOffset(5)), DataItem(Unit()));
  EXPECT_EQ(immutable_ds->Get(alloc.ObjectByOffset(6)),
            DataItem(arolla::expr::ExprQuote(expr_1)));

  // Unmodified value is copied from original.
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(3)), DataItem(arolla::Bytes("abc")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(5)), DataItem());

  // Copy is changed.
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), DataItem(arolla::Bytes("def")));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(4)),
            DataItem(arolla::expr::ExprQuote(expr_2)));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(5)), DataItem());
}

TEST(DenseSourceTest, MutableWithMixedTypes) {
  AllocationId alloc = Allocate(5);
  ASSERT_OK_AND_ASSIGN(auto source_with_main_type,
                       DenseSource::CreateMutable(
                           alloc, 5, /*main_type=*/arolla::GetQType<int>()));
  ASSERT_OK_AND_ASSIGN(
      auto source_without_main_type,
      DenseSource::CreateMutable(alloc, 5, /*main_type=*/nullptr));

  for (auto& source : {source_with_main_type, source_without_main_type}) {
    // set ints
    ASSERT_OK(source->Set(
        arolla::CreateFullDenseArray<ObjectId>({alloc.ObjectByOffset(0),
                                                alloc.ObjectByOffset(1),
                                                alloc.ObjectByOffset(3)}),
        DataSliceImpl::Create(
            arolla::CreateFullDenseArray<int>({10, 11, 12}))));
    // set floats
    ASSERT_OK(source->Set(
        arolla::CreateFullDenseArray<ObjectId>({alloc.ObjectByOffset(1),
                                                alloc.ObjectByOffset(2),
                                                alloc.ObjectByOffset(4)}),
        DataSliceImpl::Create(
            arolla::CreateFullDenseArray<float>({1.0f, 1.1f, 1.2f}))));
    // set several types at once
    {
      SliceBuilder bldr(3);
      bldr.InsertIfNotSet(0, arolla::Bytes("bytes"));
      bldr.InsertIfNotSet(1, arolla::Text("text"));
      bldr.InsertIfNotSet(2, Unit());
      ASSERT_OK(
          source->Set(arolla::CreateFullDenseArray<ObjectId>(
                          {alloc.ObjectByOffset(0), alloc.ObjectByOffset(2),
                           alloc.ObjectByOffset(3)}),
                      std::move(bldr).Build()));
    }
    // set single DataItem
    ASSERT_OK(source->Set(alloc.ObjectByOffset(1), DataItem(true)));

    // get all
    ASSERT_EQ(source->size(), 5);
    EXPECT_EQ(source->Get(alloc.ObjectByOffset(0)),
              DataItem(arolla::Bytes("bytes")));
    EXPECT_EQ(source->Get(alloc.ObjectByOffset(1)), DataItem(true));
    EXPECT_EQ(source->Get(alloc.ObjectByOffset(2)),
              DataItem(arolla::Text("text")));
    EXPECT_EQ(source->Get(alloc.ObjectByOffset(3)), DataItem(Unit()));
    EXPECT_EQ(source->Get(alloc.ObjectByOffset(4)), DataItem(1.2f));
  }
}

TEST(DenseSourceTest, ReadonlyFromEmptyAndUnknownSlice) {
  AllocationId alloc = Allocate(3);
  DataSliceImpl attr = DataSliceImpl::CreateEmptyAndUnknownType(3);
  EXPECT_THAT(DenseSource::CreateReadonly(alloc, attr),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("Empty and unknown slices")));
}

TEST(DenseSourceTest, SetUnitAttrAndReturnMissingObjectsInternal) {
  auto oth0 = AllocateSingleObject();
  auto oth1 = AllocateSingleObject();
  auto oth2 = Allocate(1027).ObjectByOffset(77);

  AllocationId alloc = Allocate(4);
  ASSERT_OK_AND_ASSIGN(
      auto ds, DenseSource::CreateMutable(alloc, 4, arolla::GetQType<Unit>()));

  auto a0 = alloc.ObjectByOffset(0);
  auto a1 = alloc.ObjectByOffset(1);
  auto a2 = alloc.ObjectByOffset(2);
  auto a3 = alloc.ObjectByOffset(3);

  std::vector<ObjectId> missing_objects;
  EXPECT_OK(ds->SetUnitAndUpdateMissingObjects(
      arolla::CreateDenseArray<ObjectId>({}), missing_objects));
  EXPECT_TRUE(missing_objects.empty());

  EXPECT_OK(ds->SetUnitAndUpdateMissingObjects(
      arolla::CreateDenseArray<ObjectId>(
          {a0, a2, a2, std::nullopt, std::nullopt, a0, oth0}),
      missing_objects));
  EXPECT_THAT(missing_objects, ElementsAre(a0, a2));

  missing_objects.clear();
  EXPECT_OK(ds->SetUnitAndUpdateMissingObjects(
      arolla::CreateDenseArray<ObjectId>({oth0, oth1, oth2, a3, a2, a1, a0}),
      missing_objects));
  EXPECT_THAT(missing_objects, ElementsAre(a3, a1));
}

TEST(DenseSourceTest, AddIntAndReturnObjectsWithTargetValue) {
  auto oth0 = AllocateSingleObject();

  AllocationId alloc = Allocate(4);
  ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateMutable(
                                    alloc, 4, arolla::GetQType<int64_t>()));

  auto a0 = alloc.ObjectByOffset(0);
  auto a1 = alloc.ObjectByOffset(1);
  auto a2 = alloc.ObjectByOffset(2);
  auto a3 = alloc.ObjectByOffset(3);

  std::vector<ObjectId> target_objects;
  EXPECT_OK(ds->AddIntAndReturnObjectsWithTargetValue(
      arolla::CreateDenseArray<ObjectId>({}), /*delta=*/1, /*target=*/2,
      target_objects));
  EXPECT_TRUE(target_objects.empty());

  // a0 appears twice, a2 appears twice. Missing values are treated as 0.
  // Both reach target 2. a2 reaches target first, then a0.
  EXPECT_OK(ds->AddIntAndReturnObjectsWithTargetValue(
      arolla::CreateDenseArray<ObjectId>(
          {a0, a2, a2, std::nullopt, std::nullopt, a0, oth0}),
      /*delta=*/1, /*target=*/2, target_objects));
  EXPECT_THAT(target_objects, ElementsAre(a2, a0));

  EXPECT_EQ(ds->Get(a0), DataItem(int64_t{2}));
  EXPECT_EQ(ds->Get(a1), std::nullopt);
  EXPECT_EQ(ds->Get(a2), DataItem(int64_t{2}));
  EXPECT_EQ(ds->Get(a3), std::nullopt);

  // Counter countdown: a0 (value 2) - 1 - 1 = 0, reaches target 0.
  // a2 (value 2) - 1 = 1, does not reach target 0.
  // a3 (missing -> 0) - 1 = -1, does not reach target 0.
  target_objects.clear();
  EXPECT_OK(ds->AddIntAndReturnObjectsWithTargetValue(
      arolla::CreateDenseArray<ObjectId>({a0, a2, a0, a3}),
      /*delta=*/-1, /*target=*/0, target_objects));
  EXPECT_THAT(target_objects, ElementsAre(a0));

  EXPECT_EQ(ds->Get(a0), DataItem(int64_t{0}));
  EXPECT_EQ(ds->Get(a2), DataItem(int64_t{1}));
  EXPECT_EQ(ds->Get(a3), DataItem(int64_t{-1}));
}

TEST(DenseSourceTest, AddIntAndReturnObjectsWithTargetValueErrors) {
  AllocationId alloc = Allocate(4);
  ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateMutable(
                                    alloc, 4, arolla::GetQType<int64_t>()));
  auto a0 = alloc.ObjectByOffset(0);
  std::vector<ObjectId> target_objects;

  // delta must be 1 or -1; delta == 0 or |delta| > 1 is rejected.
  for (int64_t invalid_delta : {0, 2, -2}) {
    EXPECT_THAT(ds->AddIntAndReturnObjectsWithTargetValue(
                    arolla::CreateDenseArray<ObjectId>({a0}),
                    /*delta=*/invalid_delta, /*target=*/0, target_objects),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         HasSubstr("delta must be either 1 or -1")));
  }

  // Non-int64_t DenseSource.
  ASSERT_OK_AND_ASSIGN(auto ds_float, DenseSource::CreateMutable(
                                          alloc, 4, arolla::GetQType<float>()));
  EXPECT_THAT(ds_float->AddIntAndReturnObjectsWithTargetValue(
                  arolla::CreateDenseArray<ObjectId>({a0}), /*delta=*/1,
                  /*target=*/1, target_objects),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("only allowed for int64_t DenseSource")));

  // Immutable DenseSource.
  ASSERT_OK_AND_ASSIGN(
      auto readonly_ds,
      DenseSource::CreateReadonly(
          alloc, DataSliceImpl::Create(
                     arolla::CreateDenseArray<int64_t>({1, 2, 3, 4}))));
  EXPECT_THAT(readonly_ds->AddIntAndReturnObjectsWithTargetValue(
                  arolla::CreateDenseArray<ObjectId>({a0}), /*delta=*/1,
                  /*target=*/1, target_objects),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("not allowed for an immutable DenseSource")));
}

DataSliceImpl RemovedToMissing(const DataSliceImpl slice) {
  SliceBuilder bldr(slice.size());
  for (int64_t i = 0; i < slice.size(); ++i) {
     DataItem item = slice[i];
    if (item.has_value()) {
      bldr.InsertIfNotSetAndUpdateAllocIds(i, item);
    }
  }
  return std::move(bldr).Build();
}

TEST(DenseSourceTest, Merge) {
  auto gen_data = [&]<typename T>(T value, int size, int step, int offset) {
    arolla::DenseArrayBuilder<T> bldr(size);
    for (int i = offset; i < size; i += step) {
      bldr.Set(i, value);
    }
    return std::move(bldr).Build();
  };
  int size = 25;
  AllocationId alloc = Allocate(size);
  DataSliceImpl data1 = DataSliceImpl::Create(gen_data(int{1}, size, 2, 0));
  DataSliceImpl data2 =
      DataSliceImpl::Create(gen_data(int{2}, /*size=*/23, 4, 2));
  ASSERT_OK_AND_ASSIGN(auto src1_with_removed,
                       DenseSource::CreateReadonly(alloc, data1));
  ASSERT_OK_AND_ASSIGN(
      auto src1_with_missing,
      DenseSource::CreateReadonly(alloc, RemovedToMissing(data1)));
  ASSERT_OK_AND_ASSIGN(auto src2_with_removed,
                       DenseSource::CreateReadonly(alloc, data2));
  ASSERT_OK_AND_ASSIGN(
      auto src2_with_missing,
      DenseSource::CreateReadonly(alloc, RemovedToMissing(data2)));
  ASSERT_OK_AND_ASSIGN(auto src3,
                       DenseSource::CreateReadonly(
                           alloc, RemovedToMissing(DataSliceImpl::Create(
                                      gen_data(float{.5f}, size, 3, 0)))));
  ASSERT_OK_AND_ASSIGN(auto src4,
                       DenseSource::CreateReadonly(
                           alloc, RemovedToMissing(DataSliceImpl::Create(
                                      gen_data(arolla::Text("a"), size, 7, 1),
                                      gen_data(int64_t{42}, size, 7, 2)))));

  DataItem i1(int{1});
  DataItem i2(int{2});
  DataItem f(float{.5f});
  DataItem t(arolla::Text("a"));
  DataItem i42(int64_t{42});
  DataItem None;
  auto ids =
      DataSliceImpl::ObjectsFromAllocation(alloc, size).values<ObjectId>();

  {  // with_removed
    auto dst = src1_with_removed->CreateMutableCopy();
    ASSERT_OK(dst->Merge(
        *src2_with_removed,
        {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    EXPECT_THAT(dst->Get(ids), ::testing::ElementsAreArray(data1));
    ASSERT_OK(
        dst->Merge(*src2_with_removed,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(ids),
                ElementsAre(None, None, i2, None, None, None, i2, None, None,
                            None, i2, None, None, None, i2, None, None, None,
                            i2, None, None, None, i2, None, i1));
  }
  {  // with_removed + kOverwrite with_missing
    auto dst = src1_with_removed->CreateMutableCopy();
    ASSERT_OK(
        dst->Merge(*src2_with_missing,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(ids),
                ElementsAre(i1, None, i2, None, i1, None, i2, None, i1, None,
                            i2, None, i1, None, i2, None, i1, None, i2, None,
                            i1, None, i2, None, i1));
  }
  {  // kOverwrite
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, size, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(
        dst->Merge(*src1_with_missing,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    ASSERT_OK(
        dst->Merge(*src2_with_missing,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    ASSERT_OK(dst->Merge(
        *src3, {DenseSource::ConflictHandlingOption::kOverwrite}));
    ASSERT_OK(dst->Merge(
        *src4, {DenseSource::ConflictHandlingOption::kOverwrite}));

    EXPECT_THAT(dst->Get(ids), ElementsAre(f, t, i42, f, i1, None, f, None, t,
                                           i42, i2, None, f, None, i2, t, i42,
                                           None, f, None, i1, f, t, i42, f));
  }
  {  // kKeepOriginal
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, size, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(dst->Merge(
        *src1_with_missing,
        {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    ASSERT_OK(dst->Merge(
        *src2_with_missing,
        {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    ASSERT_OK(dst->Merge(
        *src3, {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    ASSERT_OK(dst->Merge(
        *src4, {DenseSource::ConflictHandlingOption::kKeepOriginal}));

    EXPECT_THAT(dst->Get(ids), ElementsAre(i1, t, i1, f, i1, None, i1, None, i1,
                                           f, i1, None, i1, None, i1, f, i1,
                                           None, i1, None, i1, f, i1, i42, i1));
  }
  {  // kRaiseOnConflict, single type
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, size, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(dst->Merge(
        *src1_with_missing,
        {DenseSource::ConflictHandlingOption::kRaiseOnConflict}));
    EXPECT_THAT(
        dst->Merge(
            *src2_with_missing,
            {DenseSource::ConflictHandlingOption::kRaiseOnConflict}),
        StatusIs(absl::StatusCode::kFailedPrecondition,
                 HasSubstr("merge conflict: 1 != 2")));
  }
  {  // kRaiseOnConflict, multitype
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, size, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(
        dst->Merge(*src1_with_missing,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    ASSERT_OK(dst->Merge(
        *src2_with_missing,
        {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    ASSERT_OK(dst->Merge(
        *src3, {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(
        dst->Merge(
            *src4,
            {DenseSource::ConflictHandlingOption::kRaiseOnConflict}),
        StatusIs(absl::StatusCode::kFailedPrecondition,
                 HasSubstr("merge conflict")));
  }
}

TEST(DenseSourceTest, MergeDifferentSizes) {
  AllocationId alloc = Allocate(4);
  {  // same type source readonly
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, 4, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(dst->Set(alloc.ObjectByOffset(0), DataItem(int{1})));
    ASSERT_OK_AND_ASSIGN(
        auto src, DenseSource::CreateReadonly(
                      alloc, DataSliceImpl::Create(
                          arolla::CreateDenseArray<int>({0, 1, 2}))));
    ASSERT_OK(
        dst->Merge(*src,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(0)), DataItem(int{0}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(1)), DataItem(int{1}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(2)), DataItem(int{2}));
  }
  {  // same type both mutable
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, 3, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(dst->Set(alloc.ObjectByOffset(0), DataItem(int{1})));
    ASSERT_OK_AND_ASSIGN(
        auto src, DenseSource::CreateMutable(
                      alloc, 4, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(0), DataItem(int{0})));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(1), DataItem(int{1})));
    ASSERT_OK(
        dst->Merge(*src,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(0)), DataItem(int{0}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(1)), DataItem(int{1}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(2)), std::nullopt);
  }
  {  // multitype
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, 3, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(dst->Set(alloc.ObjectByOffset(0), DataItem(int{1})));
    ASSERT_OK_AND_ASSIGN(
        auto src, DenseSource::CreateMutable(
                      alloc, 4, /*main_type=*/arolla::GetQType<float>()));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(0), DataItem(float{0})));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(1), DataItem(float{1})));
    ASSERT_OK(
        dst->Merge(*src,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(0)), DataItem(float{0}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(1)), DataItem(float{1}));
    EXPECT_THAT(dst->Get(alloc.ObjectByOffset(2)), std::nullopt);
  }
}

TEST(DenseSourceTest, MergeUnit) {
  int size = 7;
  AllocationId alloc = Allocate(size);
  ASSERT_OK_AND_ASSIGN(
      auto src1,
      DenseSource::CreateReadonly(
          alloc,
          RemovedToMissing(DataSliceImpl::Create(arolla::CreateDenseArray<Unit>(
              {Unit(), std::nullopt, Unit(), Unit(), std::nullopt, Unit(),
               Unit()})))));
  ASSERT_OK_AND_ASSIGN(
      auto src2,
      DenseSource::CreateReadonly(
          alloc,
          RemovedToMissing(DataSliceImpl::Create(arolla::CreateDenseArray<Unit>(
              {Unit(), Unit(), std::nullopt, Unit(), std::nullopt, Unit(),
               std::nullopt})))));

  auto ids =
      DataSliceImpl::ObjectsFromAllocation(alloc, size).values<ObjectId>();

  std::vector<DenseSource::ConflictHandlingOption::Option> options = {
      DenseSource::ConflictHandlingOption::kOverwrite,
      DenseSource::ConflictHandlingOption::kKeepOriginal,
      DenseSource::ConflictHandlingOption::kRaiseOnConflict};

  for (auto option1 : options) {
    for (auto option2 : options) {
      SCOPED_TRACE(absl::StrCat("option1: ", option1, " option2: ", option2));
      ASSERT_OK_AND_ASSIGN(
          auto dst, DenseSource::CreateMutable(
                        alloc, size, /*main_type=*/arolla::GetQType<Unit>()));
      ASSERT_OK(dst->Merge(*src1, {option1}));
      EXPECT_THAT(dst->Get(ids),
                  ElementsAre(Unit(), std::nullopt, Unit(), Unit(),
                              std::nullopt, Unit(), Unit()));
      ASSERT_OK(dst->Merge(*src2, {option2}));
      EXPECT_THAT(dst->Get(ids), ElementsAre(Unit(), Unit(), Unit(), Unit(),
                                             std::nullopt, Unit(), Unit()));
    }
  }
}

TEST(DenseSourceTest, MergeFullReadOnly) {
  int size = 7;
  AllocationId alloc = Allocate(size);
  ASSERT_OK_AND_ASSIGN(
      auto src,
      DenseSource::CreateReadonly(
          alloc, DataSliceImpl::Create(arolla::CreateFullDenseArray<int>(
                     {1, 2, 3, 4, 5, 6, 7}))));
  ASSERT_OK_AND_ASSIGN(
      auto src_inverse,
      DenseSource::CreateReadonly(
          alloc, DataSliceImpl::Create(arolla::CreateFullDenseArray<int>(
                     {7, 6, 5, 4, 3, 2, 1}))));

  auto ids =
      DataSliceImpl::ObjectsFromAllocation(alloc, size).values<ObjectId>();

  auto options = {
      DenseSource::ConflictHandlingOption::kOverwrite,
      DenseSource::ConflictHandlingOption::kKeepOriginal,
      DenseSource::ConflictHandlingOption::kRaiseOnConflict};

  for (auto option : options) {
    SCOPED_TRACE(absl::StrCat("to typed source; option: ", option));
    ASSERT_OK_AND_ASSIGN(
        auto dst, DenseSource::CreateMutable(
                      alloc, size, /*main_type=*/arolla::GetQType<int>()));
    ASSERT_OK(dst->Merge(*src, {option}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(1, 2, 3, 4, 5, 6, 7));
    ASSERT_OK(dst->Merge(
        *src_inverse,
        {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(1, 2, 3, 4, 5, 6, 7));
    ASSERT_OK(
        dst->Merge(*src_inverse,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(7, 6, 5, 4, 3, 2, 1));
  }

  for (auto option : options) {
    SCOPED_TRACE(absl::StrCat("to multitype source; option: ", option));
    ASSERT_OK_AND_ASSIGN(auto dst, DenseSource::CreateMutable(alloc, size));
    ASSERT_OK(dst->Merge(*src, {option}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(1, 2, 3, 4, 5, 6, 7));
    ASSERT_OK(dst->Merge(
        *src_inverse,
        {DenseSource::ConflictHandlingOption::kKeepOriginal}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(1, 2, 3, 4, 5, 6, 7));
    ASSERT_OK(
        dst->Merge(*src_inverse,
                   {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(7, 6, 5, 4, 3, 2, 1));
  }
}

TEST(DenseSourceTest, MergeConflictRemovedValue) {
  AllocationId alloc = Allocate(3);
  auto ids = DataSliceImpl::ObjectsFromAllocation(alloc, 3).values<ObjectId>();
  {
    SCOPED_TRACE("REMOVED vs PRESENT");
    ASSERT_OK_AND_ASSIGN(auto dst, DenseSource::CreateMutable(alloc, 3));
    ASSERT_OK(dst->Set(alloc.ObjectByOffset(1), DataItem()));

    ASSERT_OK_AND_ASSIGN(auto src, DenseSource::CreateMutable(
                                       alloc, 3, arolla::GetQType<int>()));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(0), DataItem(1)));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(1), DataItem(2)));

    EXPECT_THAT(
        dst->Merge(*src,
                   {DenseSource::ConflictHandlingOption::kRaiseOnConflict}),
        StatusIs(absl::StatusCode::kFailedPrecondition,
                 HasSubstr("merge conflict: 2 != None")));
    EXPECT_OK(
        dst->Merge(*src, {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(1, 2, std::nullopt));
  }
  {
    SCOPED_TRACE("PRESENT vs REMOVED");
    ASSERT_OK_AND_ASSIGN(auto dst, DenseSource::CreateMutable(alloc, 3));
    ASSERT_OK(dst->Set(alloc.ObjectByOffset(1), DataItem(5.f)));
    ASSERT_OK(dst->Set(alloc.ObjectByOffset(2), DataItem(3.f)));

    ASSERT_OK_AND_ASSIGN(auto src, DenseSource::CreateMutable(
                                       alloc, 3, arolla::GetQType<int>()));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(0), DataItem(1)));
    ASSERT_OK(src->Set(alloc.ObjectByOffset(1), DataItem()));

    EXPECT_THAT(
        dst->Merge(*src,
                   {DenseSource::ConflictHandlingOption::kRaiseOnConflict}),
        StatusIs(absl::StatusCode::kFailedPrecondition,
                 HasSubstr("merge conflict: None != 5.0")));
    EXPECT_OK(
        dst->Merge(*src, {DenseSource::ConflictHandlingOption::kOverwrite}));
    EXPECT_THAT(dst->Get(ids), ElementsAre(1, std::nullopt, 3.f));
  }
}

TEST(DenseSourceTest, TypedAfterEmptySet) {
  int size = 100;
  AllocationId alloc = Allocate(size);
  auto objs =
      DataSliceImpl::ObjectsFromAllocation(alloc, size).values<ObjectId>();
  ASSERT_OK_AND_ASSIGN(
      auto source, DenseSource::CreateMutable(
                       alloc, size, /*main_type=*/arolla::GetQType<Unit>()));
  ASSERT_OK(source->Set(objs, DataSliceImpl::CreateEmptyAndUnknownType(size)));
  auto missing = std::vector<ObjectId>();
  // Call a method that would fail on a multitype dense source.
  ASSERT_OK(source->SetUnitAndUpdateMissingObjects(objs, missing));
}

TEST(DenseSourceTest, GetMultitype) {
  int size = 100;
  AllocationId alloc = Allocate(size);

  // Prepare multitype dense source
  auto value_fn = [](int i) -> DataItem {
    if (i % 3 == 0) {
      return DataItem(static_cast<float>(0.5 - i));
    } else if (i % 2 == 0) {
      return DataItem(i);
    } else {
      return DataItem();
    }
  };
  ASSERT_OK_AND_ASSIGN(auto source, DenseSource::CreateMutable(alloc, size));
  for (int i = 0; i < size; ++i) {
    ASSERT_OK(source->Set(alloc.ObjectByOffset(i), value_fn(i)));
  }

  // Prepare a non-trivial list of object ids to request.
  int request_size = size / 2;
  arolla::DenseArrayBuilder<ObjectId> objs_bldr(request_size);
  for (int i = 0; i < request_size; ++i) {
    if (i % 11 == 0) {
      continue;
    }
    objs_bldr.Set(i, alloc.ObjectByOffset((i * 7) % size));
  }
  DenseArray<ObjectId> objs = std::move(objs_bldr).Build();

  // Get operation
  SliceBuilder bldr(request_size);
  bldr.ApplyMask(objs.ToMask());
  source->Get(objs.values.span(), bldr);
  DataSliceImpl slice = std::move(bldr).Build();

  // Validate result
  for (int i = 0; i < request_size; ++i) {
    arolla::OptionalValue<ObjectId> obj = objs[i];
    if (obj.present) {
      EXPECT_EQ(slice[i], value_fn(obj.value.Offset())) << "at i = " << i;
    } else {
      EXPECT_EQ(slice[i], DataItem()) << "at i = " << i;
    }
  }
}

// Test that boolean values are initialized and we do not have undefined
// behavior in ForEachPresent.
TEST(DenseSourceTest, MergeSelfBoolInitialized) {
  AllocationId alloc = Allocate(3);
  ASSERT_OK_AND_ASSIGN(
      auto ds, DenseSource::CreateMutable(alloc, 3, arolla::GetQType<bool>()));
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(true)));
  ASSERT_OK(ds->Merge(
      *ds, {DenseSource::ConflictHandlingOption::kRaiseOnConflict}));

  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(0)), std::nullopt);
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(1)), DataItem(true));
  EXPECT_EQ(ds->Get(alloc.ObjectByOffset(2)), std::nullopt);
}

TEST(DenseSourceTest, GetMemoryStats) {
  AllocationId alloc = Allocate(32);  // TODO
  {
    // MultitypeDenseSource
    ASSERT_OK_AND_ASSIGN(auto ds,
                         DenseSource::CreateMutable(alloc, 32, nullptr));
    ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(int64_t{42})));
    ASSERT_OK(  // inplace string (strings_size = 0)
        ds->Set(alloc.ObjectByOffset(2), DataItem(arolla::Text("abcde"))));
    ASSERT_OK(  // string with separate allocation (strings_size = 25 + \0)
        ds->Set(alloc.ObjectByOffset(3),
                DataItem(arolla::Text("abcd abcd abcd abcd abcd "))));
    auto stats = ds->GetMemoryStats();
    EXPECT_THAT(stats.container_description, HasSubstr("MultitypeDenseSource"));
    const int expected_shallow_size =
        32                            // TypesBuffer
        + 32 * sizeof(int64_t)        // int64_t ValueBuffer
        + 32 * sizeof(arolla::Text);  // Text ValueBuffer
    EXPECT_EQ(stats.shallow_size, expected_shallow_size);
    EXPECT_EQ(stats.strings_size, 26);
  }
  {
    // TypedDenseSource
    ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateMutable(
                                      alloc, 10, arolla::GetQType<int>()));
    auto stats = ds->GetMemoryStats();
    EXPECT_THAT(stats.container_description, HasSubstr("TypedDenseSource"));
    EXPECT_EQ(stats.shallow_size,
              1 * sizeof(uint32_t)        // presence bitmap
                  + 1 * sizeof(uint32_t)  // removed values bitmap
                  + 10 * sizeof(int)      // values
    );
    EXPECT_EQ(stats.strings_size, 0);
  }
  {
    // TypedReadOnlyDenseSource, arolla::Bytes
    auto array = arolla::CreateFullDenseArray<arolla::Bytes>({"abc", "cd", ""});
    ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateReadonly(
                                      alloc, DataSliceImpl::Create(array)));
    auto stats = ds->GetMemoryStats();
    EXPECT_THAT(stats.container_description,
                HasSubstr("TypedReadOnlyDenseSource"));
    EXPECT_EQ(stats.shallow_size, 3 * 16);
    EXPECT_EQ(stats.strings_size, 5);
  }
  {
    // TypedReadOnlyDenseSource, int
    auto array = arolla::CreateFullDenseArray<int>({1, 2, 3});
    ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateReadonly(
                                      alloc, DataSliceImpl::Create(array)));
    auto stats = ds->GetMemoryStats();
    EXPECT_THAT(stats.container_description,
                HasSubstr("TypedReadOnlyDenseSource"));
    EXPECT_EQ(stats.shallow_size, 3 * sizeof(int));
    EXPECT_EQ(stats.strings_size, 0);
  }
  {
    // ReadOnlyDenseSource (mixed)
    SliceBuilder bldr(128);
    int str_count = 0;
    for (int i = 0; i < 128; i += 3) {
      str_count++;
      bldr.InsertIfNotSet(i, arolla::Bytes{"abc"});
    }
    for (int i = 1; i < 128; i += 3) {
      bldr.InsertIfNotSet(i, i);
    }
    DataSliceImpl slice = std::move(bldr).Build();
    ASSERT_OK_AND_ASSIGN(auto source,
                         DenseSource::CreateReadonly(Allocate(128), slice));
    auto stats = source->GetMemoryStats();
    EXPECT_THAT(stats.container_description, HasSubstr("ReadOnlyDenseSource"));
    EXPECT_EQ(stats.shallow_size, 128            // types buffer
                                      + 128 / 8  // bytes presence bitmap
                                      + 128 / 8  // int presence bitmap
                                      + 128 * sizeof(int)  // int values
                                      + 128 * 16           // bytes shallow size
    );
    EXPECT_EQ(stats.strings_size, 3 * str_count);
  }
}

TEST(DenseSourceTest, GetAll) {
  AllocationId alloc = Allocate(10);
  ASSERT_OK_AND_ASSIGN(auto ds, DenseSource::CreateMutable(alloc, 5));
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(0), DataItem(1)));
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(Unit())));
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(2), DataItem()));  // Removed
  // offset 3 is unset
  ASSERT_OK(ds->Set(alloc.ObjectByOffset(4), DataItem(2.0)));

  auto check_slice = [&](const DataSliceImpl& slice) {
    EXPECT_EQ(slice.size(), 5);
    EXPECT_EQ(slice[0], DataItem(1));
    EXPECT_EQ(slice[1], DataItem(Unit()));
    EXPECT_EQ(slice[2], DataItem());
    EXPECT_EQ(slice[3], std::nullopt);
    EXPECT_EQ(slice[4], DataItem(2.0));
  };

  {
    SCOPED_TRACE("Mutable GetAll(false)");
    check_slice(ds->GetAll(false));
  }
  {
    SCOPED_TRACE("Mutable GetAll(true)");
    check_slice(ds->GetAll(true));
  }

  ASSERT_OK_AND_ASSIGN(auto readonly_ds,
                       DenseSource::CreateReadonly(alloc, ds->GetAll(true)));
  {
    SCOPED_TRACE("Readonly GetAll(false)");
    check_slice(readonly_ds->GetAll(false));
  }
  {
    SCOPED_TRACE("Readonly GetAll(true)");
    check_slice(readonly_ds->GetAll(true));
  }
}

TEST(DenseSourceTest, MultitypeGetAllLifetime) {
  AllocationId alloc = Allocate(4);
  AllocationId attr_alloc1 = Allocate(2);
  AllocationId attr_alloc2 = Allocate(2);

  for (const arolla::QType* main_type :
       {static_cast<const arolla::QType*>(nullptr),
        arolla::GetQType<ObjectId>()}) {
    // copy=true: survives mutation and destruction of the source.
    {
      ASSERT_OK_AND_ASSIGN(auto ds,
                           DenseSource::CreateMutable(alloc, 2, main_type));
      ASSERT_OK(ds->Set(alloc.ObjectByOffset(0),
                        DataItem(attr_alloc1.ObjectByOffset(0))));
      ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(1)));

      DataSliceImpl slice_copy = ds->GetAll(/*copy=*/true);
      ASSERT_OK(ds->Set(alloc.ObjectByOffset(0),
                        DataItem(attr_alloc2.ObjectByOffset(0))));
      ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(2)));
      ds.reset();

      EXPECT_EQ(slice_copy[0], DataItem(attr_alloc1.ObjectByOffset(0)));
      EXPECT_EQ(slice_copy[1], DataItem(1));
    }

    // copy=false: keeps the source alive after the caller drops its reference.
    {
      ASSERT_OK_AND_ASSIGN(auto ds,
                           DenseSource::CreateMutable(alloc, 2, main_type));
      ASSERT_OK(ds->Set(alloc.ObjectByOffset(0),
                        DataItem(attr_alloc1.ObjectByOffset(0))));
      ASSERT_OK(ds->Set(alloc.ObjectByOffset(1), DataItem(1)));

      DataSliceImpl slice_nocopy = ds->GetAll(/*copy=*/false);
      ds.reset();

      EXPECT_EQ(slice_nocopy[0], DataItem(attr_alloc1.ObjectByOffset(0)));
      EXPECT_EQ(slice_nocopy[1], DataItem(1));
    }
  }
}

}  // namespace
}  // namespace koladata::internal
