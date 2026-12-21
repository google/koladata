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
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/quote.h"
#include "arolla/jagged_shape/dense_array/jagged_shape.h"
#include "arolla/memory/buffer.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/sequence/mutable_sequence.h"
#include "arolla/sequence/sequence.h"
#include "arolla/serialization/decode.h"
#include "arolla/serialization/encode.h"
#include "arolla/util/bytes.h"
#include "arolla/util/meta.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/testing/matchers.h"
#include "koladata/iterables/iterable_qtype.h"
#include "koladata/jagged_shape_qtype.h"
#include "koladata/test_utils.h"

namespace koladata {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::arolla::GetQType;
using ::arolla::TypedValue;
using internal::DataBagImpl;
using internal::DataBagImplPtr;
using internal::DataItem;
using internal::DataSliceImpl;
using internal::testing::IsEquivalentTo;
using ::testing::ElementsAreArray;

TEST(SerializationTest, DataItem) {
  std::vector<DataItem> items{
      DataItem(1),
      DataItem(2.f),
      DataItem(3l),
      DataItem(3.5),
      DataItem(),
      DataItem(internal::AllocateSingleObject()),
      DataItem(arolla::kUnit),
      DataItem(arolla::Text("abc")),
      DataItem(arolla::Bytes("cba")),
      DataItem(schema::kBytes),
      DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("x")))};
  std::vector<TypedValue> typed_values;
  typed_values.reserve(items.size());
  for (const DataItem& item : items) {
    typed_values.push_back(TypedValue::FromValue(item));
  }
  ASSERT_OK_AND_ASSIGN(auto proto,
                       arolla::serialization::Encode(typed_values, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    ASSERT_OK_AND_ASSIGN(DataItem res_item,
                         decode_result.values[i].As<DataItem>());
    EXPECT_EQ(res_item, items[i]);
  }
}

TEST(SerializationTest, DTypes_DataItem) {
  // Ensures that all DTypes are supported during DataItem serialization.
  arolla::meta::foreach_type(schema::supported_dtype_values(), [&](auto tpe) {
    using T = typename decltype(tpe)::type;
    schema::DType schema = schema::GetDType<T>();
    internal::DataItem schema_item(schema);
    ASSERT_OK_AND_ASSIGN(auto proto,
                         arolla::serialization::Encode(
                             {TypedValue::FromValue(schema_item)}, {}));
    ASSERT_OK_AND_ASSIGN(auto decode_result,
                         arolla::serialization::Decode(proto));
    ASSERT_EQ(decode_result.exprs.size(), 0);
    ASSERT_EQ(decode_result.values.size(), 1);
    ASSERT_OK_AND_ASSIGN(DataItem res_item,
                         decode_result.values[0].As<DataItem>());
    EXPECT_THAT(res_item, IsEquivalentTo(schema_item));
  });
}

TEST(SerializationTest, DTypes_DataSliceImpl) {
  // Ensures that all DTypes are supported during DataSliceImpl serialization.
  arolla::meta::foreach_type(schema::supported_dtype_values(), [&](auto tpe) {
    using T = typename decltype(tpe)::type;
    schema::DType schema = schema::GetDType<T>();
    auto slice = DataSliceImpl::Create({DataItem(schema)});
    ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                         {TypedValue::FromValue(slice)}, {}));
    ASSERT_OK_AND_ASSIGN(auto decode_result,
                         arolla::serialization::Decode(proto));
    ASSERT_EQ(decode_result.exprs.size(), 0);
    ASSERT_EQ(decode_result.values.size(), 1);
    ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                         decode_result.values[0].As<DataSliceImpl>());
    EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
  });
}

TEST(SerializationTest, DTypes_Validation) {
  {
    // DataItem.
    internal::DataItem invalid_schema(schema::DType::UnsafeFromId(-1));
    ASSERT_OK_AND_ASSIGN(auto proto,
                         arolla::serialization::Encode(
                             {TypedValue::FromValue(invalid_schema)}, {}));
    EXPECT_THAT(arolla::serialization::Decode(proto),
                StatusIs(absl::StatusCode::kInvalidArgument));
  }
  {
    // DataSliceImpl.
    auto invalid_schemas =
        DataSliceImpl::Create({DataItem(schema::DType::UnsafeFromId(-1))});
    ASSERT_OK_AND_ASSIGN(auto proto,
                         arolla::serialization::Encode(
                             {TypedValue::FromValue(invalid_schemas)}, {}));
    EXPECT_THAT(arolla::serialization::Decode(proto),
                StatusIs(absl::StatusCode::kInvalidArgument));
  }
}

TEST(SerializationTest, JaggedShapeQType) {
  ASSERT_OK_AND_ASSIGN(auto proto,
                       arolla::serialization::Encode(
                           {TypedValue::FromValue(GetJaggedShapeQType())}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_OK_AND_ASSIGN(arolla::QTypePtr res,
                       decode_result.values[0].As<arolla::QTypePtr>());
  EXPECT_EQ(res, GetJaggedShapeQType());
}

// TODO: Add tests with harcoded protos.
TEST(SerializationTest, IterableQType) {
  auto iterable_qtype = iterables::GetIterableQType(GetQType<int64_t>());
  ASSERT_OK_AND_ASSIGN(auto proto,
                       arolla::serialization::Encode(
                           {TypedValue::FromValue(iterable_qtype)}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_OK_AND_ASSIGN(arolla::QTypePtr res,
                       decode_result.values[0].As<arolla::QTypePtr>());
  EXPECT_EQ(res, iterable_qtype);
}

absl::StatusOr<arolla::Sequence> SequenceFromVector(
    const std::vector<int64_t>& values) {
  ASSIGN_OR_RETURN(auto res, arolla::MutableSequence::Make(
                                 arolla::GetQType<int64_t>(), values.size()));
  auto span = res.UnsafeSpan<int64_t>();
  for (size_t i = 0; i < span.size(); ++i) {
    span[i] = values[i];
  }
  return std::move(res).Finish();
}

TEST(SerializationTest, IterableValue) {
  auto iterable_qtype = iterables::GetIterableQType(GetQType<int64_t>());
  ASSERT_OK_AND_ASSIGN(auto seq, SequenceFromVector({1, 2, 3}));
  ASSERT_OK_AND_ASSIGN(auto iterable,
                       TypedValue::FromValueWithQType(seq, iterable_qtype));
  ASSERT_OK_AND_ASSIGN(auto proto,
                       arolla::serialization::Encode({iterable}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  auto iterable_value = decode_result.values[0];
  ASSERT_EQ(iterable_value.GetType(), iterable_qtype);
  ASSERT_OK_AND_ASSIGN(arolla::Sequence res,
                       iterable_value.As<arolla::Sequence>());
  ASSERT_EQ(res.value_qtype(), GetQType<int64_t>());
  EXPECT_THAT(res.UnsafeSpan<int64_t>(), ElementsAreArray({1, 2, 3}));
}

TEST(SerializationTest, JaggedShapeQValue) {
  auto shape = test::ShapeFromSplitPoints({{0, 2}});
  ASSERT_OK_AND_ASSIGN(
      auto tv, TypedValue::FromValueWithQType(shape, GetJaggedShapeQType()));
  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode({tv}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  EXPECT_EQ(decode_result.values[0].GetType(), GetJaggedShapeQType());
  ASSERT_OK_AND_ASSIGN(
      arolla::JaggedDenseArrayShape res,
      decode_result.values[0].As<arolla::JaggedDenseArrayShape>());
  EXPECT_TRUE(res.IsEquivalentTo(shape));
}

TEST(SerializationTest, DataSliceImpl) {
  auto slice = DataSliceImpl::Create(
      {DataItem(1), DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("x"))),
       DataItem(2), DataItem(), DataItem(arolla::Text("abc")), DataItem(2.0),
       DataItem(1.5f), DataItem(arolla::Bytes("cba")),
       DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("y"))),
       DataItem(3)});
  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(slice)}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 1);
  ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                       decode_result.values[0].As<DataSliceImpl>());
  EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
}

TEST(SerializationTest, BigDataSliceImplInt64) {
  for (const int64_t mega_size : {1, 10}) {
    std::vector<int64_t> values(mega_size * 1000 * 1000);
    std::iota(values.begin(), values.end(), 0);
    auto slice = DataSliceImpl::Create(arolla::CreateFullDenseArray(values));
    std::vector<TypedValue> typed_values;
    ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                         {TypedValue::FromValue(slice)}, {}));
    // Size is 4MB for 1M values and 48MB for 10M values.
    EXPECT_LT(proto.ByteSizeLong(), mega_size * 5 * 1000 * 1000);

    if (mega_size == 1) {
      EXPECT_EQ(proto.decoding_steps_size(), 3);
    } else if (mega_size == 10) {
      // Big slice is split into parts, so we have more decoding steps.
      EXPECT_EQ(proto.decoding_steps_size(), 13);
      for (const auto& step : proto.decoding_steps()) {
        EXPECT_LT(step.ByteSizeLong(), 20000000);
      }
    } else {
      ASSERT_TRUE(false);
    }

    ASSERT_OK_AND_ASSIGN(auto decode_result,
                         arolla::serialization::Decode(proto));
    ASSERT_EQ(decode_result.exprs.size(), 0);
    ASSERT_EQ(decode_result.values.size(), 1);
    ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                         decode_result.values[0].As<DataSliceImpl>());
    EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
  }
}

TEST(SerializationTest, BigDataSliceImplBytes) {
  for (const int64_t string_size : {10, 4000000}) {
    std::string s;
    s.resize(string_size);
    for (char& c : s) c = 'A';
    arolla::StringsBuffer::Builder bldr(10);
    for (int i = 0; i < 10; ++i) {
      s[0] = 'A' + i;
      bldr.Set(i, s);
    }
    auto slice = DataSliceImpl::Create(
        arolla::DenseArray<arolla::Bytes>{std::move(bldr).Build()});
    std::vector<TypedValue> typed_values;
    ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                         {TypedValue::FromValue(slice)}, {}));
    // 182 bytes for 10 10B strings and 40MB for 10 4MB strings.
    EXPECT_LT(proto.ByteSizeLong(), 100 + 1.05 * string_size * 10);

    if (string_size == 10) {
      EXPECT_EQ(proto.decoding_steps_size(), 3);
    } else if (string_size == 4000000) {
      // Big slice is split into parts, so we have more decoding steps.
      EXPECT_EQ(proto.decoding_steps_size(), 7);
      for (const auto& step : proto.decoding_steps()) {
        EXPECT_LT(step.ByteSizeLong(), 15000000);
      }
    } else {
      ASSERT_TRUE(false);
    }

    ASSERT_OK_AND_ASSIGN(auto decode_result,
                         arolla::serialization::Decode(proto));
    ASSERT_EQ(decode_result.exprs.size(), 0);
    ASSERT_EQ(decode_result.values.size(), 1);
    ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                         decode_result.values[0].As<DataSliceImpl>());
    EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
  }
}

TEST(SerializationTest, ZeroStringInExtraProto) {
  std::string big_string;
  big_string.resize(1 << 24);  // should exceed kSoftSizeLimitPerBlock
  for (char& c : big_string) c = 'A';

  DataSliceImpl slice = DataSliceImpl::Create(
      {DataItem(arolla::Text(big_string)),  // goes to the main proto
       DataItem(arolla::Text())});  // zero-size string goes to an extra proto
  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(slice)}, {}));
  EXPECT_EQ(proto.decoding_steps_size(), 5);

  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 1);
  ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                       decode_result.values[0].As<DataSliceImpl>());

  EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
}

// Text/bytes values of at least this size are stored out-of-line in chunks.
constexpr size_t kMaxInlineStringSize = 1 << 23;

TEST(SerializationTest, BigStringDataItem) {
  std::vector<DataItem> items{
      DataItem(arolla::Text(std::string(kMaxInlineStringSize * 2 + 1, 'A'))),
      DataItem(arolla::Bytes(std::string(kMaxInlineStringSize, 'B'))),
      // Small values are stored inline.
      DataItem(arolla::Text(std::string(kMaxInlineStringSize - 1, 'C'))),
  };
  std::vector<TypedValue> typed_values;
  typed_values.reserve(items.size());
  for (const DataItem& item : items) {
    typed_values.push_back(TypedValue::FromValue(item));
  }
  ASSERT_OK_AND_ASSIGN(auto proto,
                       arolla::serialization::Encode(typed_values, {}));
  // 2 codecs + 3 chunks (the first text value is split into 3 chunks, but the
  // first two chunks are identical and deduplicated) + 1 chunk + 3 items
  // + 3 outputs.
  EXPECT_EQ(proto.decoding_steps_size(), 11);
  for (const auto& step : proto.decoding_steps()) {
    // A part of a slice can slightly exceed the soft limit.
    EXPECT_LT(step.ByteSizeLong(), kMaxInlineStringSize * 1.1);
  }

  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    SCOPED_TRACE(absl::StrCat("item ", i));
    EXPECT_THAT(decode_result.values[i].As<DataItem>(),
                IsOkAndHolds(items[i]));
  }
}

TEST(SerializationTest, BigStringsInDataSliceImpl) {
  DataItem big_text(arolla::Text(std::string(kMaxInlineStringSize * 2, 'A')));
  DataItem big_bytes(arolla::Bytes(std::string(kMaxInlineStringSize + 1, 'B')));
  DataSliceImpl slice = DataSliceImpl::Create({
      DataItem(arolla::Text("small")),
      // ExprQuotes and chunks share input_value_indices; the order matters.
      DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("x"))),
      big_text,
      DataItem(),
      DataItem(arolla::Bytes("small")),
      big_bytes,
      big_text,  // The same value again; chunks are deduplicated.
      DataItem(5),
      DataItem(arolla::expr::ExprQuote(arolla::expr::Leaf("y"))),
      DataItem(arolla::Text(std::string(kMaxInlineStringSize - 1, 'C'))),
      DataItem(arolla::Text()),  // Goes to an extra part.
      DataItem(arolla::Bytes(std::string(kMaxInlineStringSize - 1, 'D'))),
      // Chunked value with the placeholder in an extra part.
      DataItem(arolla::Text(std::string(kMaxInlineStringSize + 5, 'E'))),
  });
  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(slice)}, {}));
  for (const auto& step : proto.decoding_steps()) {
    // A part of a slice can slightly exceed the soft limit.
    EXPECT_LT(step.ByteSizeLong(), kMaxInlineStringSize * 1.1);
  }

  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 1);
  ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                       decode_result.values[0].As<DataSliceImpl>());
  EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
}

TEST(SerializationTest, BigStringsInDataBag) {
  DataItem big_text(arolla::Text(std::string(kMaxInlineStringSize * 2, 'A')));
  DataItem big_bytes(arolla::Bytes(std::string(kMaxInlineStringSize, 'B')));
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(DataBagImpl & db_impl, db->GetMutableImpl());
  // Single item attribute (serialized as DataItem).
  DataItem obj(internal::AllocateSingleObject());
  ASSERT_OK(db_impl.SetAttr(obj, "a", big_text));
  // Attribute of a big allocation (serialized as DataSliceImpl).
  auto objs = DataSliceImpl::AllocateEmptyObjects(3);
  DataSliceImpl values = DataSliceImpl::Create(
      {big_bytes, DataItem(arolla::Text("small")), DataItem()});
  ASSERT_OK(db_impl.SetAttr(objs, "b", values));

  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(db)}, {}));
  for (const auto& step : proto.decoding_steps()) {
    // A part of a slice can slightly exceed the soft limit.
    EXPECT_LT(step.ByteSizeLong(), kMaxInlineStringSize * 1.1);
  }
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 1);
  ASSERT_OK_AND_ASSIGN(DataBagPtr res,
                       decode_result.values[0].As<DataBagPtr>());
  EXPECT_THAT(res->GetImpl().GetAttr(obj, "a"), IsOkAndHolds(big_text));
  EXPECT_THAT(res->GetImpl().GetAttr(objs, "b"),
              IsOkAndHolds(ElementsAreArray(values)));
}

TEST(SerializationTest, DataSliceImplObjectLinkToParentIdBytesSize) {
  constexpr int64_t kSize = 1000000;
  constexpr int64_t kPerParent = 100;
  auto slice = DataSliceImpl::AllocateEmptyObjects(kSize / kPerParent);
  std::vector<DataItem> items;
  items.reserve(kSize);
  for (const auto& item : slice) {
    for (int i = 0; i < kPerParent; ++i) {
      items.push_back(DataItem(item));
    }
  }
  slice = DataSliceImpl::Create(items);

  std::vector<TypedValue> typed_values;
  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(slice)}, {}));
  // Real number is 3MB. We set a limit a bit higher.
  EXPECT_LT(proto.ByteSizeLong(), 3.5 * 1000 * 1000);
}

// Quite common case that may be useful to optimize in the future.
TEST(SerializationTest, BigDataSliceImplObjectIdFullAlloc) {
  for (const int64_t mega_size : {1, 10}) {
    auto slice = DataSliceImpl::AllocateEmptyObjects(mega_size * 1000 * 1000);
    std::vector<TypedValue> typed_values;
    ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                         {TypedValue::FromValue(slice)}, {}));
    // Size is 3MB for 1M values and 12.2MB for 10M values.
    EXPECT_LT(proto.ByteSizeLong(), 3.1 * mega_size * 1000 * 1000);

    if (mega_size == 1) {
      EXPECT_EQ(proto.decoding_steps_size(), 5);
    } else if (mega_size == 10) {
      // Big slice is split into parts, so we have more decoding steps.
      EXPECT_EQ(proto.decoding_steps_size(), 6);
    } else {
      ASSERT_TRUE(false);
    }

    ASSERT_OK_AND_ASSIGN(auto decode_result,
                         arolla::serialization::Decode(proto));
    ASSERT_EQ(decode_result.exprs.size(), 0);
    ASSERT_EQ(decode_result.values.size(), 1);
    ASSERT_OK_AND_ASSIGN(DataSliceImpl res,
                         decode_result.values[0].As<DataSliceImpl>());
    EXPECT_THAT(res, ::testing::ElementsAreArray(slice));
  }
}

TEST(SerializationTest, SchemaAttributesForBigAllocs) {
  static constexpr int64_t kSize = 57;
  auto schema_slice = DataSliceImpl::ObjectsFromAllocation(
      internal::AllocateExplicitSchemas(kSize), kSize);
  auto db = DataBag::EmptyMutable();
  ASSERT_OK_AND_ASSIGN(DataBagImpl & db_impl, db->GetMutableImpl());
  ASSERT_OK(db_impl.SetSchemaAttr(schema_slice, "a", schema_slice));

  ASSERT_OK_AND_ASSIGN(auto before, db_impl.GetSchemaAttrs(schema_slice[0]));

  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(db)}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 1);
  ASSERT_OK_AND_ASSIGN(DataBagPtr res,
                       decode_result.values[0].As<DataBagPtr>());
  EXPECT_EQ(db->IsMutable(), res->IsMutable());
  EXPECT_THAT(res->GetImpl().GetSchemaAttr(schema_slice, "a"),
              IsOkAndHolds(ElementsAreArray(schema_slice)));
  EXPECT_THAT(res->GetImpl().GetSchemaAttrs(schema_slice[0]),
              IsOkAndHolds(ElementsAreArray(before)));
}

TEST(SerializationTest, ImmutableBag) {
  auto db = DataBag::EmptyMutable();
  db->UnsafeMakeImmutable();
  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(db)}, {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 1);
  ASSERT_OK_AND_ASSIGN(DataBagPtr res,
                       decode_result.values[0].As<DataBagPtr>());
  EXPECT_FALSE(res->IsMutable());
  EXPECT_EQ(db->fingerprint().AsString(), res->fingerprint().AsString());
}

TEST(SerializationTest, Wholeness) {
  auto db1 = DataBag::Empty();
  auto db2 = DataBag::Empty();
  DataSlice whole_slice =
      DataSlice::Create(internal::DataItem(1.0f),
                        internal::DataItem(schema::kFloat32), db1,
                        DataSlice::Wholeness::kWhole)
          .value();
  DataSlice not_whole_slice =
      DataSlice::Create(internal::DataItem(1.0f),
                        internal::DataItem(schema::kFloat32), db2,
                        DataSlice::Wholeness::kNotWhole)
          .value();
  EXPECT_TRUE(whole_slice.IsWhole());
  EXPECT_FALSE(not_whole_slice.IsWhole());

  // Note: It is important that `db1` and `db2` are different bags because
  // otherwise `whole_slice` and `not_whole_slice` have same fingerprint and
  // only one of them gets actually serialized.

  ASSERT_OK_AND_ASSIGN(auto proto, arolla::serialization::Encode(
                                       {TypedValue::FromValue(whole_slice),
                                        TypedValue::FromValue(not_whole_slice)},
                                       {}));
  ASSERT_OK_AND_ASSIGN(auto decode_result,
                       arolla::serialization::Decode(proto));
  ASSERT_EQ(decode_result.exprs.size(), 0);
  ASSERT_EQ(decode_result.values.size(), 2);

  ASSERT_OK_AND_ASSIGN(DataSlice res1, decode_result.values[0].As<DataSlice>());
  ASSERT_OK_AND_ASSIGN(DataSlice res2, decode_result.values[1].As<DataSlice>());

  EXPECT_TRUE(res1.IsWhole());
  EXPECT_FALSE(res2.IsWhole());
}

}  // namespace
}  // namespace koladata
